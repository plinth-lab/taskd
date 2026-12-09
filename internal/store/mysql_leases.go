// MySQL execution claims use database time and row locks to fence expired workers across nodes.
package store

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"time"
)

// ClaimNext serializes dispatch decisions per queue, including partition checks, on MySQL 5.7.
func (s *MySQLStore) ClaimNext(queue string, now time.Time, activePartitions map[string]bool) (*Job, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var paused bool
	err = tx.QueryRow("SELECT `paused` FROM `"+s.tbl("queue")+"` WHERE `name`=? FOR UPDATE", queue).Scan(&paused)
	if errors.Is(err, sql.ErrNoRows) || paused {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// A queue row lock replaces SKIP LOCKED, which is unavailable on MySQL 5.7.
	rows, err := tx.Query("SELECT `partition_key` FROM `"+s.tbl("job")+"` WHERE `queue`=? AND `status`='running' AND `partition_key`<>'' AND (`lease_until` IS NULL OR `lease_until`>NOW(6)) FOR UPDATE", queue)
	if err != nil {
		return nil, err
	}
	blocked := make(map[string]bool, len(activePartitions))
	for key, active := range activePartitions {
		if active {
			blocked[key] = true
		}
	}
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			rows.Close()
			return nil, err
		}
		blocked[key] = true
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	query := "SELECT " + mysqlJobColumns + " FROM `" + s.tbl("job") + "` WHERE `queue`=? AND `status`='pending' AND `run_at`<=?"
	args := []any{queue, now}
	for key := range blocked {
		query += " AND `partition_key`<>?"
		args = append(args, key)
	}
	filter, affinityArgs := mysqlAffinityFilter(s.NodeIdentity())
	query += filter
	args = append(args, affinityArgs...)
	query += " ORDER BY `seq_id` LIMIT 1 FOR UPDATE"
	job, err := scanJobResult(tx.QueryRow(query, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	job.Status, job.StartedAt, job.Error = StatusRunning, now, ""
	job.Attempts++
	job.leaseToken = rand.Text()
	_, err = tx.Exec("UPDATE `"+s.tbl("job")+"` SET `status`='running', `attempts`=?, `started_at`=?, `error`='', `lease_owner`=?, `lease_token`=?, `lease_until`=DATE_ADD(NOW(6), INTERVAL ? MICROSECOND) WHERE `id`=?", job.Attempts, now, s.nodeID, job.leaseToken, defaultJobLeaseTTL.Microseconds(), job.ID)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	s.claims.Store(job.ID, job.leaseToken)
	return job, nil
}

func (s *MySQLStore) localLeaseToken(id string) string {
	token, _ := s.claims.Load(id)
	value, _ := token.(string)
	return value
}

// RenewJobLease preserves the old ID-only entry point for local callers.
func (s *MySQLStore) RenewJobLease(id string, ttl time.Duration) error {
	return s.RenewClaimLease(&Job{ID: id, leaseToken: s.localLeaseToken(id)}, ttl)
}

// RenewClaimLease cannot resurrect an expired lease, even when the owner ID is reused.
func (s *MySQLStore) RenewClaimLease(job *Job, ttl time.Duration) error {
	if job.leaseToken == "" {
		return ErrLeaseLost
	}
	if ttl <= 0 {
		ttl = defaultJobLeaseTTL
	}
	result, err := s.db.Exec("UPDATE `"+s.tbl("job")+"` SET `lease_until`=DATE_ADD(NOW(6), INTERVAL ? MICROSECOND) WHERE `id`=? AND `status`='running' AND `lease_owner`=? AND `lease_token`=? AND `lease_until`>NOW(6)", ttl.Microseconds(), job.ID, s.nodeID, job.leaseToken)
	err = leaseWriteResult(result, err)
	if errors.Is(err, ErrLeaseLost) {
		s.claims.CompareAndDelete(job.ID, job.leaseToken)
	}
	return err
}

func leaseWriteResult(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrLeaseLost
	}
	return nil
}

// RecoverStaleRunningJobs leaves every unexpired peer lease intact.
func (s *MySQLStore) RecoverStaleRunningJobs() int {
	count, _ := s.recoverExpired()
	return count
}

func (s *MySQLStore) recoverExpired() (int, error) {
	result, err := s.db.Exec("UPDATE `" + s.tbl("job") + "` SET `status`='pending', `lease_owner`=NULL, `lease_token`=NULL, `lease_until`=NULL WHERE `status`='running' AND (`lease_until` IS NULL OR `lease_until`<=NOW(6))")
	if err != nil {
		return 0, err
	}
	count, err := result.RowsAffected()
	return int(count), err
}

// Complete preserves the ID-only compatibility path; the engine uses CompleteClaim.
func (s *MySQLStore) Complete(id string, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error {
	return s.CompleteClaim(&Job{ID: id, leaseToken: s.localLeaseToken(id)}, status, stdout, stderr, errMsg, nextRunAt)
}

// Interrupt preserves the ID-only compatibility path for shutdown callers.
func (s *MySQLStore) Interrupt(id string) error {
	return s.InterruptClaim(&Job{ID: id, leaseToken: s.localLeaseToken(id)})
}

// CompleteClaim commits the result and releases uniqueness in the same fenced transaction.
func (s *MySQLStore) CompleteClaim(job *Job, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error {
	return s.finishClaim(job, status, stdout, stderr, errMsg, nextRunAt, false)
}

// InterruptClaim returns a valid claim to pending without consuming an attempt.
func (s *MySQLStore) InterruptClaim(job *Job) error {
	return s.finishClaim(job, StatusPending, "", "", "", time.Time{}, true)
}

func (s *MySQLStore) finishClaim(claim *Job, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time, interrupt bool) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var queue, unique string
	if err := tx.QueryRow("SELECT `queue`,`unique_key` FROM `"+s.tbl("job")+"` WHERE `id`=?", claim.ID).Scan(&queue, &unique); err != nil {
		return err
	}
	// Follow the producer lock order (reservation, then job) to avoid enqueue/complete deadlocks.
	if unique != "" {
		var holder string
		err := tx.QueryRow("SELECT `job_id` FROM `"+s.tbl("active_unique")+"` WHERE `queue_name`=? AND `unique_key`=? FOR UPDATE", queue, unique).Scan(&holder)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	var owner, token sql.NullString
	var started sql.NullTime
	var current string
	var valid bool
	err = tx.QueryRow("SELECT `lease_owner`,`lease_token`,COALESCE(`lease_until`>NOW(6),0),`started_at`,`status` FROM `"+s.tbl("job")+"` WHERE `id`=? FOR UPDATE", claim.ID).Scan(&owner, &token, &valid, &started, &current)
	if err != nil {
		return err
	}
	// Tokenless old rows remain operable, but a fenced execution never falls back to legacy mode.
	if current != string(StatusRunning) || token.String != claim.leaseToken || (token.String != "" && (owner.String != s.nodeID || !valid)) {
		return ErrLeaseLost
	}
	now := time.Now()
	var duration int64
	if started.Valid {
		duration = now.Sub(started.Time).Milliseconds()
	}
	query := "UPDATE `" + s.tbl("job") + "` SET `status`=?, `stdout`=?, `stderr`=?, `error`=?, `finished_at`=?, `duration_ms`=?, `lease_owner`=NULL, `lease_token`=NULL, `lease_until`=NULL"
	args := []any{string(status), truncateStr(stdout, 32768), truncateStr(stderr, 32768), errMsg, now, duration}
	if status == StatusPending && !nextRunAt.IsZero() {
		query += ", `run_at`=?"
		args = append(args, nextRunAt)
	}
	if interrupt {
		query += ", `attempts`=GREATEST(`attempts`-1,0), `started_at`=NULL, `finished_at`=NULL, `duration_ms`=0"
	}
	query += " WHERE `id`=? AND `lease_token` <=> ? AND (`lease_token` IS NULL OR `lease_token`='' OR `lease_until`>NOW(6))"
	args = append(args, claim.ID, token)
	result, err := tx.Exec(query, args...)
	if err := leaseWriteResult(result, err); err != nil {
		return err
	}
	if status != StatusPending && status != StatusRunning && unique != "" {
		if _, err := tx.Exec("DELETE FROM `"+s.tbl("active_unique")+"` WHERE `queue_name`=? AND `unique_key`=? AND `job_id`=?", queue, unique, claim.ID); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.claims.CompareAndDelete(claim.ID, claim.leaseToken)
	return nil
}

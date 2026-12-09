// Active uniqueness is a transaction-owned reservation, independent of historical job rows.
package store

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const mysqlJobColumns = "`id`,`queue`,`executor`,`handler`,`args_json`,`unique_key`,`partition_key`,`status`,`attempts`,`max_retries`,`retry_delays_json`,`timeout_sec`,`run_at`,`created_at`,`started_at`,`finished_at`,`duration_ms`,`stdout`,`stderr`,`error`,`target_regions`,`target_nodes`,`target_tags`"

// reserveUnique serializes producers through the primary key, including when no job
// existed before the transaction. The reservation and job commit or roll back together.
func (s *MySQLStore) reserveUnique(tx *sql.Tx, job *Job) (*Job, error) {
	if job.UniqueKey == "" {
		return nil, nil
	}
	_, err := tx.Exec("INSERT INTO `"+s.tbl("active_unique")+"` (`queue_name`,`unique_key`,`job_id`) VALUES (?,?,?) ON DUPLICATE KEY UPDATE `job_id`=`job_id`", job.Queue, job.UniqueKey, job.ID)
	if err != nil {
		return nil, err
	}
	var holder string
	if err := tx.QueryRow("SELECT `job_id` FROM `"+s.tbl("active_unique")+"` WHERE `queue_name`=? AND `unique_key`=? FOR UPDATE", job.Queue, job.UniqueKey).Scan(&holder); err != nil {
		return nil, err
	}
	if holder != job.ID {
		existing, err := scanJobResult(tx.QueryRow("SELECT "+mysqlJobColumns+" FROM `"+s.tbl("job")+"` WHERE `id`=? FOR UPDATE", holder))
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if existing != nil && (existing.Status == StatusPending || existing.Status == StatusRunning) {
			return existing, nil
		}
	}
	// Also honor pre-migration duplicates and terminal jobs retried by older callers.
	existing, err := scanJobResult(tx.QueryRow("SELECT "+mysqlJobColumns+" FROM `"+s.tbl("job")+"` WHERE `queue`=? AND `unique_key`=? AND `status` IN ('pending','running') ORDER BY `seq_id` LIMIT 1", job.Queue, job.UniqueKey))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	target := job.ID
	if existing != nil {
		target = existing.ID
	}
	_, err = tx.Exec("UPDATE `"+s.tbl("active_unique")+"` SET `job_id`=? WHERE `queue_name`=? AND `unique_key`=?", target, job.Queue, job.UniqueKey)
	return existing, err
}

// RetryNow acquires the same reservation as Enqueue before reviving a terminal job.
func (s *MySQLStore) RetryNow(id string) (*Job, error) {
	j, ok := s.GetJob(id)
	if !ok {
		return nil, fmt.Errorf("job %q not found", id)
	}
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if existing, err := s.reserveUnique(tx, j); err != nil {
		return nil, err
	} else if existing != nil && existing.ID != id {
		return nil, fmt.Errorf("unique key already active for job %q", existing.ID)
	}
	j, err = scanJobResult(tx.QueryRow("SELECT "+mysqlJobColumns+" FROM `"+s.tbl("job")+"` WHERE `id`=? FOR UPDATE", id))
	if err != nil {
		return nil, err
	}
	if j.Status == StatusRunning {
		return nil, fmt.Errorf("job %q is currently running", id)
	}
	now := time.Now()
	if _, err := tx.Exec("UPDATE `"+s.tbl("job")+"` SET `status`='pending', `run_at`=?, `error`='', `lease_owner`=NULL, `lease_token`=NULL, `lease_until`=NULL WHERE `id`=?", now, id); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	j.Status, j.RunAt, j.Error = StatusPending, now, ""
	return j, nil
}

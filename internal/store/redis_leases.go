// Redis lease transitions use atomic scripts so expired workers cannot mutate a newer claim.
package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
)

// RenewJobLease extends the execution lease for a running job owned by this node.
// Returns ErrLeaseLost if the lease has expired or been claimed by another node,
// or the underlying Redis error on transient failures.
func (s *RedisStore) RenewJobLease(jobID string, ttl time.Duration) error {
	if jobID == "" {
		return ErrLeaseLost
	}
	return s.RenewClaimLease(&Job{ID: jobID, leaseToken: s.localLeaseToken(jobID)}, ttl)
}

// RenewClaimLease renews only the execution represented by this immutable claim.
func (s *RedisStore) RenewClaimLease(job *Job, ttl time.Duration) error {
	if job.leaseToken == "" {
		return ErrLeaseLost
	}
	if ttl <= 0 {
		ttl = defaultJobLeaseTTL
	}
	res, err := luaRenewLease.Run(context.Background(), s.rdb, []string{s.leaseKey(job.ID)}, s.leaseValue(job.leaseToken), ttl.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if res != 1 {
		s.claims.CompareAndDelete(job.ID, job.leaseToken)
		return ErrLeaseLost
	}
	return nil
}

// RecoverStaleRunningJobs scans only the small running Set (O(running)) and resets orphaned jobs
// whose Redis lease has expired, without ever touching live jobs on healthy peer nodes.
func (s *RedisStore) RecoverStaleRunningJobs() int {
	ctx := context.Background()
	recovered := 0
	ids, err := s.rdb.SMembers(ctx, s.runningKey()).Result()
	if err != nil || len(ids) == 0 {
		return 0
	}
	s.withDistributedLock(ctx, "global", func() {
		for _, id := range ids {
			exists, err := s.rdb.Exists(ctx, s.leaseKey(id)).Result()
			if err != nil || exists > 0 {
				continue
			}
			raw, err := s.rdb.HGet(ctx, s.k("jobs"), id).Result()
			if err != nil {
				if err != redis.Nil {
					continue
				}
				_ = s.rdb.SRem(ctx, s.runningKey(), id).Err()
				continue
			}
			var j Job
			if json.Unmarshal([]byte(raw), &j) != nil {
				_ = s.rdb.SRem(ctx, s.runningKey(), id).Err()
				continue
			}
			if j.Status != StatusRunning {
				_ = s.rdb.SRem(ctx, s.runningKey(), id).Err()
				_ = s.rdb.SRem(ctx, s.queueRunningKey(j.Queue), id).Err()
				continue
			}
			j.Status = StatusPending
			if b, err := json.Marshal(&j); err == nil {
				result, err := luaRecoverJob.Run(ctx, s.rdb, s.transitionKeys(&j),
					id, raw, b, j.PartitionKey, j.RunAt.UnixMilli()).Int()
				if err == nil && result == 1 {
					recovered++
				}
			}
		}
	})
	return recovered
}

func (s *RedisStore) Complete(id string, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error {
	return s.CompleteClaim(&Job{ID: id, leaseToken: s.localLeaseToken(id)}, status, stdout, stderr, errMsg, nextRunAt)
}

// Interrupt releases a shutdown claim while preserving its retry budget.
func (s *RedisStore) Interrupt(id string) error {
	return s.InterruptClaim(&Job{ID: id, leaseToken: s.localLeaseToken(id)})
}

// CompleteClaim atomically commits a result only while this claim still owns its lease.
func (s *RedisStore) CompleteClaim(job *Job, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error {
	return s.finishClaim(job, status, stdout, stderr, errMsg, nextRunAt, false)
}

// InterruptClaim releases this execution without consuming its retry budget.
func (s *RedisStore) InterruptClaim(job *Job) error {
	return s.finishClaim(job, StatusPending, "", "", "", time.Time{}, true)
}

func (s *RedisStore) localLeaseToken(id string) string {
	token, _ := s.claims.Load(id)
	value, _ := token.(string)
	return value
}

func (s *RedisStore) leaseValue(token string) string { return s.nodeID + ":" + token }

func (s *RedisStore) finishClaim(claim *Job, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time, interrupt bool) error {
	ctx := context.Background()
	id := claim.ID
	raw, err := s.rdb.HGet(ctx, s.k("jobs"), id).Result()
	if err != nil {
		return err
	}
	var peek Job
	if err := json.Unmarshal([]byte(raw), &peek); err != nil {
		return err
	}
	var retErr error
	lockErr := s.withDistributedLock(ctx, "q:"+peek.Queue, func() {
		raw, err := s.rdb.HGet(ctx, s.k("jobs"), id).Result()
		if err != nil {
			retErr = err
			return
		}
		var j Job
		if err := json.Unmarshal([]byte(raw), &j); err != nil {
			retErr = err
			return
		}
		if j.Status != StatusRunning || claim.leaseToken == "" {
			retErr = ErrLeaseLost
			return
		}
		now := time.Now()
		j.Status = status
		j.Stdout = truncateStr(stdout, 32768)
		j.Stderr = truncateStr(stderr, 32768)
		j.Error = errMsg
		j.FinishedAt = now
		if !j.StartedAt.IsZero() {
			j.DurationMs = now.Sub(j.StartedAt).Milliseconds()
		}
		if status == StatusPending && !nextRunAt.IsZero() {
			j.RunAt = nextRunAt
		}
		if interrupt {
			if j.Attempts > 0 {
				j.Attempts--
			}
			j.StartedAt = time.Time{}
			j.FinishedAt = time.Time{}
			j.DurationMs = 0
		}
		b, _ := json.Marshal(&j)
		keys := append(s.transitionKeys(&j), s.uniqKey(j.Queue, j.UniqueKey), s.queueTerminalKey(j.Queue))
		pipe := s.rdb.TxPipeline()
		result := pipe.Eval(ctx, luaFinishJob, keys, id, raw, b,
			s.leaseValue(claim.leaseToken), j.PartitionKey, string(status), j.RunAt.UnixMilli(), j.UniqueKey)
		if _, retErr = pipe.Exec(ctx); retErr != nil {
			return
		}
		if result.Val() != int64(1) {
			s.claims.CompareAndDelete(id, claim.leaseToken)
			retErr = ErrLeaseLost
		} else {
			s.claims.CompareAndDelete(id, claim.leaseToken)
		}
	})
	if lockErr != nil {
		return lockErr
	}
	return retErr
}

package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	defaultJobLeaseTTL = 90 * time.Second
	distLockTTL        = 5 * time.Second
	distLockWaitMax    = 3 * time.Second
)

var (
	luaUnlock = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
`)
	luaAcquireLeader = redis.NewScript(`
local cur = redis.call("GET", KEYS[1])
if (not cur) or (cur == ARGV[1]) then
  redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2])
  return 1
end
return 0
`)
	luaRenewLease = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)
)

// RedisStore persists queues, crons, and jobs in Redis with multi-node distributed locking,
// cron leader election, and job execution leases.
type RedisStore struct {
	rdb     *redis.Client
	prefix  string
	maxJobs int
	nodeID  string
	mu      sync.Mutex
}

func generateNodeID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "node"
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s:%d:%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}

func NewRedisStore(addr, password string, db int, prefix string, maxJobs int) (*RedisStore, error) {
	return NewRedisStoreWithNodeID(addr, password, db, prefix, maxJobs, "")
}

func NewRedisStoreWithNodeID(addr, password string, db int, prefix string, maxJobs int, nodeID string) (*RedisStore, error) {
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	if prefix == "" {
		prefix = "taskd"
	}
	if maxJobs <= 0 {
		maxJobs = 5000
	}
	if nodeID == "" {
		nodeID = generateNodeID()
	}
	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("redis ping %s failed: %w", addr, err)
	}
	s := &RedisStore{rdb: rdb, prefix: prefix, maxJobs: maxJobs, nodeID: nodeID}
	s.syncLegacyIndexes()
	s.RecoverStaleRunningJobs()
	return s, nil
}

func (s *RedisStore) k(part string) string                { return s.prefix + ":" + part }
func (s *RedisStore) readyKey(queue string) string        { return s.k("ready:" + queue) }
func (s *RedisStore) partKey(queue string) string         { return s.k("part:" + queue) }
func (s *RedisStore) uniqKey(queue, uKey string) string   { return s.k("uniq:" + queue + ":" + uKey) }
func (s *RedisStore) runningKey() string                  { return s.k("running") }
func (s *RedisStore) queueRunningKey(queue string) string { return s.k("qrunning:" + queue) }
func (s *RedisStore) leaseKey(jobID string) string        { return s.k("lease:" + jobID) }
func (s *RedisStore) NodeID() string                      { return s.nodeID }
func (s *RedisStore) Close() error                        { return s.rdb.Close() }

// syncLegacyIndexes ensures any pre-existing pending/running jobs from older taskd versions
// are indexed in the O(log N) ready ZSET and running Set on startup.
func (s *RedisStore) syncLegacyIndexes() {
	ctx := context.Background()
	s.withDistributedLock(ctx, "global", func() {
		all, err := s.rdb.HGetAll(ctx, s.k("jobs")).Result()
		if err != nil || len(all) == 0 {
			return
		}
		pipe := s.rdb.Pipeline()
		for id, raw := range all {
			var j Job
			if json.Unmarshal([]byte(raw), &j) != nil {
				continue
			}
			if j.Status == StatusPending {
				pipe.ZAdd(ctx, s.readyKey(j.Queue), redis.Z{Score: float64(j.RunAt.UnixMilli()), Member: id})
			} else if j.Status == StatusRunning {
				pipe.SAdd(ctx, s.runningKey(), id)
				pipe.SAdd(ctx, s.queueRunningKey(j.Queue), id)
				if j.PartitionKey != "" {
					pipe.HSet(ctx, s.partKey(j.Queue), j.PartitionKey, id)
				}
			}
		}
		_, _ = pipe.Exec(ctx)
	})
}

// withDistributedLock acquires a short-lived scoped Redis lock across all taskd nodes before running fn.
func (s *RedisStore) withDistributedLock(ctx context.Context, scope string, fn func()) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var tokBytes [8]byte
	_, _ = rand.Read(tokBytes[:])
	token := s.nodeID + ":" + hex.EncodeToString(tokBytes[:])
	lockKey := s.k("lock:" + scope)
	deadline := time.Now().Add(distLockWaitMax)
	acquired := false

	for time.Now().Before(deadline) {
		ok, err := s.rdb.SetNX(ctx, lockKey, token, distLockTTL).Result()
		if err != nil {
			return err
		}
		if ok {
			acquired = true
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	if !acquired {
		return fmt.Errorf("redis lock %s acquisition timed out", scope)
	}
	if acquired {
		defer func() {
			_, _ = luaUnlock.Run(context.Background(), s.rdb, []string{lockKey}, token).Result()
		}()
	}
	fn()
	return nil
}

// AcquireCronLeader tries to acquire or renew the cluster-wide cron leader lock for ttl.
func (s *RedisStore) AcquireCronLeader(ctx context.Context, ttl time.Duration) bool {
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	res, err := luaAcquireLeader.Run(ctx, s.rdb, []string{s.k("cron_leader")}, s.nodeID, ttl.Milliseconds()).Int()
	return err == nil && res == 1
}

// RenewJobLease extends the execution lease for a running job owned by this node.
// Returns ErrLeaseLost if the lease has expired or been claimed by another node,
// or the underlying Redis error on transient failures.
func (s *RedisStore) RenewJobLease(jobID string, ttl time.Duration) error {
	if jobID == "" {
		return nil
	}
	if ttl <= 0 {
		ttl = defaultJobLeaseTTL
	}
	res, err := luaRenewLease.Run(context.Background(), s.rdb, []string{s.leaseKey(jobID)}, s.nodeID, ttl.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if res != 1 {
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
				pipe := s.rdb.Pipeline()
				pipe.HSet(ctx, s.k("jobs"), id, b)
				pipe.SRem(ctx, s.runningKey(), id)
				pipe.SRem(ctx, s.queueRunningKey(j.Queue), id)
				if j.PartitionKey != "" {
					pipe.HDel(ctx, s.partKey(j.Queue), j.PartitionKey)
				}
				pipe.ZAdd(ctx, s.readyKey(j.Queue), redis.Z{Score: float64(j.RunAt.UnixMilli()), Member: id})
				if _, err := pipe.Exec(ctx); err == nil {
					recovered++
				}
			}
		}
	})
	return recovered
}

func (s *RedisStore) EnsureQueue(cfg QueueConfig) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.TimeoutSec <= 0 {
		cfg.TimeoutSec = 300
	}
	ctx := context.Background()
	if raw, err := s.rdb.HGet(ctx, s.k("queues"), cfg.Name).Result(); err == nil {
		var existing QueueConfig
		if json.Unmarshal([]byte(raw), &existing) == nil {
			cfg.Paused = existing.Paused
		}
	} else if err != redis.Nil {
		return err
	}
	b, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	return s.rdb.HSet(ctx, s.k("queues"), cfg.Name, b).Err()
}

func (s *RedisStore) SetQueuePaused(name string, paused bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx := context.Background()
	raw, err := s.rdb.HGet(ctx, s.k("queues"), name).Result()
	if err != nil {
		return fmt.Errorf("queue %q not found", name)
	}
	var cfg QueueConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return err
	}
	cfg.Paused = paused
	b, _ := json.Marshal(cfg)
	return s.rdb.HSet(ctx, s.k("queues"), name, b).Err()
}

func (s *RedisStore) GetQueue(name string) (QueueConfig, bool) {
	ctx := context.Background()
	raw, err := s.rdb.HGet(ctx, s.k("queues"), name).Result()
	if err != nil {
		return QueueConfig{}, false
	}
	var cfg QueueConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return QueueConfig{}, false
	}
	return cfg, true
}

func (s *RedisStore) ListQueues() []QueueStats {
	ctx := context.Background()
	qMap, err := s.rdb.HGetAll(ctx, s.k("queues")).Result()
	if err != nil {
		return nil
	}
	stats := make(map[string]*QueueStats, len(qMap))
	for _, raw := range qMap {
		var cfg QueueConfig
		if json.Unmarshal([]byte(raw), &cfg) == nil {
			stats[cfg.Name] = &QueueStats{QueueConfig: cfg}
		}
	}
	jMap, err := s.rdb.HGetAll(ctx, s.k("jobs")).Result()
	if err == nil {
		for _, raw := range jMap {
			var j Job
			if json.Unmarshal([]byte(raw), &j) != nil {
				continue
			}
			st, ok := stats[j.Queue]
			if !ok {
				continue
			}
			switch j.Status {
			case StatusPending:
				st.Pending++
			case StatusRunning:
				st.Running++
			case StatusSucceeded:
				st.Succeeded++
			case StatusDead, StatusFailed:
				st.Dead++
			}
		}
	}
	out := make([]QueueStats, 0, len(stats))
	for _, st := range stats {
		out = append(out, *st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *RedisStore) UpsertCron(spec CronSpec) error {
	b, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	return s.rdb.HSet(context.Background(), s.k("crons"), spec.ID, b).Err()
}

func (s *RedisStore) DeleteCron(id string) error {
	return s.rdb.HDel(context.Background(), s.k("crons"), id).Err()
}

func (s *RedisStore) ListCrons() []CronSpec {
	m, err := s.rdb.HGetAll(context.Background(), s.k("crons")).Result()
	if err != nil {
		return nil
	}
	out := make([]CronSpec, 0, len(m))
	for _, raw := range m {
		var c CronSpec
		if json.Unmarshal([]byte(raw), &c) == nil {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *RedisStore) GetCron(id string) (CronSpec, bool) {
	raw, err := s.rdb.HGet(context.Background(), s.k("crons"), id).Result()
	if err != nil {
		return CronSpec{}, false
	}
	var c CronSpec
	if json.Unmarshal([]byte(raw), &c) != nil {
		return CronSpec{}, false
	}
	return c, true
}

func (s *RedisStore) Enqueue(job *Job) (*Job, error) {
	ctx := context.Background()
	if job.Queue == "" {
		job.Queue = "serial_default"
	}
	var (
		out    *Job
		retErr error
	)
	lockErr := s.withDistributedLock(ctx, "q:"+job.Queue, func() {
		if raw, err := s.rdb.HGet(ctx, s.k("queues"), job.Queue).Result(); err == redis.Nil {
			b, _ := json.Marshal(QueueConfig{Name: job.Queue, Concurrency: 1, TimeoutSec: 300})
			if retErr = s.rdb.HSet(ctx, s.k("queues"), job.Queue, b).Err(); retErr != nil {
				return
			}
		} else if err != nil {
			retErr = err
			return
		} else {
			_ = raw
		}
		if job.UniqueKey != "" {
			existingID, err := s.rdb.Get(ctx, s.uniqKey(job.Queue, job.UniqueKey)).Result()
			if err != nil && err != redis.Nil {
				retErr = err
				return
			}
			if err == nil {
				raw, err := s.rdb.HGet(ctx, s.k("jobs"), existingID).Result()
				if err != nil && err != redis.Nil {
					retErr = err
					return
				}
				var existing Job
				if err == nil && json.Unmarshal([]byte(raw), &existing) == nil &&
					(existing.Status == StatusPending || existing.Status == StatusRunning) {
					existing.Duplicate = true
					out = &existing
					return
				}
			}
		}
		seq, err := s.rdb.Incr(ctx, s.k("seq")).Result()
		if err != nil {
			retErr = err
			return
		}
		now := time.Now()
		if job.ID == "" {
			job.ID = fmt.Sprintf("job_%d_%d", now.UnixMilli(), seq)
		}
		if job.Executor == "" {
			job.Executor = "php-cli"
		}
		if job.RunAt.IsZero() {
			job.RunAt = now
		}
		job.CreatedAt = now
		job.Status = StatusPending
		if len(job.RetryDelays) > 0 && job.MaxRetries == 0 {
			job.MaxRetries = len(job.RetryDelays)
		}
		b, err := json.Marshal(job)
		if err != nil {
			retErr = err
			return
		}
		pipe := s.rdb.TxPipeline()
		pipe.HSet(ctx, s.k("jobs"), job.ID, b)
		pipe.RPush(ctx, s.k("order"), job.ID)
		pipe.ZAdd(ctx, s.readyKey(job.Queue), redis.Z{Score: float64(job.RunAt.UnixMilli()), Member: job.ID})
		if job.UniqueKey != "" {
			ttl := time.Duration(0)
			if strings.HasPrefix(job.UniqueKey, "cron:") {
				ttl = 120 * time.Second
			}
			pipe.Set(ctx, s.uniqKey(job.Queue, job.UniqueKey), job.ID, ttl)
		}
		if _, retErr = pipe.Exec(ctx); retErr != nil {
			return
		}
		s.pruneLocked(ctx)
		cp := *job
		out = &cp
	})
	if lockErr != nil {
		return nil, lockErr
	}
	return out, retErr
}

func (s *RedisStore) pruneLocked(ctx context.Context) {
	n, err := s.rdb.LLen(ctx, s.k("order")).Result()
	if err != nil || int(n) <= s.maxJobs {
		return
	}
	drop := int(n) - s.maxJobs
	if drop > 32 {
		drop = 32
	}
	for i := 0; i < drop; i++ {
		oldID, err := s.rdb.LPop(ctx, s.k("order")).Result()
		if err != nil {
			break
		}
		raw, err := s.rdb.HGet(ctx, s.k("jobs"), oldID).Result()
		if err != nil && err != redis.Nil {
			// A transient read failure is not evidence that this job can be deleted.
			_ = s.rdb.LPush(ctx, s.k("order"), oldID).Err()
			break
		}
		if err == nil {
			var j Job
			if json.Unmarshal([]byte(raw), &j) == nil && (j.Status == StatusPending || j.Status == StatusRunning) {
				_ = s.rdb.RPush(ctx, s.k("order"), oldID).Err()
				continue
			}
		}
		_ = s.rdb.HDel(ctx, s.k("jobs"), oldID).Err()
	}
}

func (s *RedisStore) ClaimNext(queue string, now time.Time, activePartitions map[string]bool) (*Job, error) {
	ctx := context.Background()
	var claimed *Job
	var retErr error
	lockErr := s.withDistributedLock(ctx, "q:"+queue, func() {
		q, ok := s.GetQueue(queue)
		if !ok || q.Paused {
			return
		}
		// Enforce optional cluster-wide concurrency cap across all nodes before claiming.
		if q.GlobalConcurrency > 0 {
			qRunKey := s.queueRunningKey(queue)
			runIDs, err := s.rdb.SMembers(ctx, qRunKey).Result()
			if err != nil {
				retErr = err
				return
			}
			if len(runIDs) >= q.GlobalConcurrency {
				active := 0
				for _, rid := range runIDs {
					if exists, err := s.rdb.Exists(ctx, s.leaseKey(rid)).Result(); err != nil {
						retErr = err
						return
					} else if exists > 0 {
						active++
					} else {
						_ = s.rdb.SRem(ctx, qRunKey, rid).Err()
					}
				}
				if active >= q.GlobalConcurrency {
					return
				}
			}
		}
		// O(log N + K): fetch only due jobs from the per-queue ready ZSET (at most 64 candidates).
		maxScore := fmt.Sprintf("%d", now.UnixMilli())
		ids, err := s.rdb.ZRangeByScore(ctx, s.readyKey(queue), &redis.ZRangeBy{
			Min:    "-inf",
			Max:    maxScore,
			Offset: 0,
			Count:  64,
		}).Result()
		if err != nil || len(ids) == 0 {
			retErr = err
			return
		}
		raws, err := s.rdb.HMGet(ctx, s.k("jobs"), ids...).Result()
		if err != nil {
			retErr = err
			return
		}
		for idx, id := range ids {
			rawVal := raws[idx]
			rawStr, ok := rawVal.(string)
			if !ok || rawStr == "" {
				_ = s.rdb.ZRem(ctx, s.readyKey(queue), id).Err()
				continue
			}
			var j Job
			if json.Unmarshal([]byte(rawStr), &j) != nil {
				_ = s.rdb.ZRem(ctx, s.readyKey(queue), id).Err()
				continue
			}
			if j.Queue != queue || j.Status != StatusPending {
				_ = s.rdb.ZRem(ctx, s.readyKey(queue), id).Err()
				continue
			}
			if j.RunAt.After(now) {
				continue
			}
			if j.PartitionKey != "" {
				if activePartitions[j.PartitionKey] {
					continue
				}
				if holderID, err := s.rdb.HGet(ctx, s.partKey(queue), j.PartitionKey).Result(); err == nil && holderID != "" {
					if exists, err := s.rdb.Exists(ctx, s.leaseKey(holderID)).Result(); err != nil {
						retErr = err
						return
					} else if exists > 0 {
						continue
					}
					_ = s.rdb.HDel(ctx, s.partKey(queue), j.PartitionKey).Err()
				} else if err != nil && err != redis.Nil {
					retErr = err
					return
				}
			}
			j.Status = StatusRunning
			j.Attempts++
			j.StartedAt = now
			j.Error = ""
			b, _ := json.Marshal(&j)
			pipe := s.rdb.TxPipeline()
			pipe.ZRem(ctx, s.readyKey(queue), id)
			pipe.HSet(ctx, s.k("jobs"), id, b)
			pipe.SAdd(ctx, s.runningKey(), id)
			pipe.SAdd(ctx, s.queueRunningKey(queue), id)
			if j.PartitionKey != "" {
				pipe.HSet(ctx, s.partKey(queue), j.PartitionKey, id)
			}
			pipe.Set(ctx, s.leaseKey(id), s.nodeID, defaultJobLeaseTTL)
			if _, retErr = pipe.Exec(ctx); retErr != nil {
				return
			}
			claimed = &j
			return
		}
	})
	if lockErr != nil {
		return nil, lockErr
	}
	return claimed, retErr
}

func (s *RedisStore) Complete(id string, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error {
	return s.finish(id, status, stdout, stderr, errMsg, nextRunAt, false)
}

// Interrupt releases a shutdown claim while preserving its retry budget.
func (s *RedisStore) Interrupt(id string) error {
	return s.finish(id, StatusPending, "", "", "", time.Time{}, true)
}

func (s *RedisStore) finish(id string, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time, interrupt bool) error {
	ctx := context.Background()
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
		owner, err := s.rdb.Get(ctx, s.leaseKey(id)).Result()
		if err != nil && err != redis.Nil {
			retErr = err
			return
		}
		if j.Status != StatusRunning || owner != s.nodeID {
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
		pipe := s.rdb.TxPipeline()
		pipe.HSet(ctx, s.k("jobs"), id, b)
		pipe.SRem(ctx, s.runningKey(), id)
		pipe.SRem(ctx, s.queueRunningKey(j.Queue), id)
		pipe.Del(ctx, s.leaseKey(id))
		if j.PartitionKey != "" {
			pipe.HDel(ctx, s.partKey(j.Queue), j.PartitionKey)
		}
		if status == StatusPending {
			pipe.ZAdd(ctx, s.readyKey(j.Queue), redis.Z{Score: float64(j.RunAt.UnixMilli()), Member: id})
		} else if j.UniqueKey != "" {
			pipe.Del(ctx, s.uniqKey(j.Queue, j.UniqueKey))
		}
		_, retErr = pipe.Exec(ctx)
	})
	if lockErr != nil {
		return lockErr
	}
	return retErr
}
func (s *RedisStore) RetryNow(id string) (*Job, error) {
	ctx := context.Background()
	raw, err := s.rdb.HGet(ctx, s.k("jobs"), id).Result()
	if err != nil {
		return nil, fmt.Errorf("job %q not found", id)
	}
	var peek Job
	if json.Unmarshal([]byte(raw), &peek) != nil {
		return nil, fmt.Errorf("invalid job %q", id)
	}
	var (
		out    *Job
		retErr error
	)
	lockErr := s.withDistributedLock(ctx, "q:"+peek.Queue, func() {
		raw, err := s.rdb.HGet(ctx, s.k("jobs"), id).Result()
		if err != nil {
			retErr = fmt.Errorf("job %q not found", id)
			return
		}
		var j Job
		if json.Unmarshal([]byte(raw), &j) != nil {
			retErr = fmt.Errorf("invalid job %q", id)
			return
		}
		if j.Status == StatusRunning {
			retErr = fmt.Errorf("job %q is currently running", id)
			return
		}
		j.Status = StatusPending
		j.RunAt = time.Now()
		j.Error = ""
		b, _ := json.Marshal(&j)
		pipe := s.rdb.TxPipeline()
		pipe.HSet(ctx, s.k("jobs"), id, b)
		pipe.ZAdd(ctx, s.readyKey(j.Queue), redis.Z{Score: float64(j.RunAt.UnixMilli()), Member: id})
		if _, retErr = pipe.Exec(ctx); retErr != nil {
			return
		}
		out = &j
	})
	if lockErr != nil {
		return nil, lockErr
	}
	return out, retErr
}

func (s *RedisStore) GetJob(id string) (*Job, bool) {
	raw, err := s.rdb.HGet(context.Background(), s.k("jobs"), id).Result()
	if err != nil {
		return nil, false
	}
	var j Job
	if json.Unmarshal([]byte(raw), &j) != nil {
		return nil, false
	}
	return &j, true
}

func (s *RedisStore) ListJobs(queue string, status JobStatus, limit int) []*Job {
	if limit <= 0 {
		limit = 100
	}
	ctx := context.Background()
	ids, err := s.rdb.LRange(ctx, s.k("order"), 0, -1).Result()
	if err != nil {
		return nil
	}
	out := make([]*Job, 0, limit)
	for i := len(ids) - 1; i >= 0 && len(out) < limit; i-- {
		raw, err := s.rdb.HGet(ctx, s.k("jobs"), ids[i]).Result()
		if err != nil {
			continue
		}
		var j Job
		if json.Unmarshal([]byte(raw), &j) != nil {
			continue
		}
		if queue != "" && j.Queue != queue {
			continue
		}
		if status != "" && j.Status != status {
			continue
		}
		out = append(out, &j)
	}
	return out
}

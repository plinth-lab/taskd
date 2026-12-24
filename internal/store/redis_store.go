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
	nodeState
	rdb     *redis.Client
	prefix  string
	maxJobs int
	nodeID  string
	mu      sync.Mutex
	claims  sync.Map // ID-only compatibility calls use the last locally issued token.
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
func (s *RedisStore) queueRunningKey(queue string) string  { return s.k("qrunning:" + queue) }
func (s *RedisStore) queueTerminalKey(queue string) string { return s.k("qterm:" + queue) }
func (s *RedisStore) terminalInitKey() string              { return s.k("qterm_v1") }
func (s *RedisStore) leaseKey(jobID string) string        { return s.k("lease:" + jobID) }
func (s *RedisStore) NodeID() string                      { return s.nodeID }
func (s *RedisStore) Close() error                        { return s.rdb.Close() }

// Ping checks Redis connectivity without issuing queue or job listing commands.
func (s *RedisStore) Ping(ctx context.Context) error {
	return s.rdb.Ping(ctx).Err()
}

// syncLegacyIndexes ensures any pre-existing pending/running jobs and per-queue terminal
// status counters from older versions are indexed on startup without scanning on steady-state polls.
func (s *RedisStore) syncLegacyIndexes() {
	ctx := context.Background()
	s.withDistributedLock(ctx, "global", func() {
		all, err := s.rdb.HGetAll(ctx, s.k("jobs")).Result()
		if err != nil {
			return
		}
		type termCounts struct {
			succeeded int64
			dead      int64
		}
		counts := make(map[string]*termCounts)
		if qMap, qErr := s.rdb.HGetAll(ctx, s.k("queues")).Result(); qErr == nil {
			for name := range qMap {
				counts[name] = &termCounts{}
			}
		}
		pipe := s.rdb.Pipeline()
		for id, raw := range all {
			var j Job
			if json.Unmarshal([]byte(raw), &j) != nil {
				continue
			}
			c := counts[j.Queue]
			if c == nil {
				c = &termCounts{}
				counts[j.Queue] = c
			}
			switch j.Status {
			case StatusSucceeded:
				c.succeeded++
			case StatusDead, StatusFailed:
				c.dead++
			case StatusPending, StatusRunning:
				pipe.Eval(ctx, luaSyncJobIndexes, s.transitionKeys(&j),
					id, raw, string(j.Status), j.PartitionKey, j.RunAt.UnixMilli(), s.k("lease:"))
			}
		}
		for qName, c := range counts {
			pipe.HSet(ctx, s.queueTerminalKey(qName), "succeeded", c.succeeded, "dead", c.dead)
		}
		pipe.Set(ctx, s.terminalInitKey(), "1", 0)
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

func (s *RedisStore) ListQueueConfigs() []QueueConfig {
	ctx := context.Background()
	qMap, err := s.rdb.HGetAll(ctx, s.k("queues")).Result()
	if err != nil {
		return nil
	}
	out := make([]QueueConfig, 0, len(qMap))
	for _, raw := range qMap {
		var cfg QueueConfig
		if json.Unmarshal([]byte(raw), &cfg) == nil {
			out = append(out, cfg)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *RedisStore) ListQueues() []QueueStats {
	cfgs := s.ListQueueConfigs()
	if len(cfgs) == 0 {
		return []QueueStats{}
	}
	ctx := context.Background()
	type queueCmds struct {
		pending *redis.IntCmd
		running *redis.IntCmd
		term    *redis.SliceCmd
	}
	pipe := s.rdb.Pipeline()
	initCmd := pipe.Exists(ctx, s.terminalInitKey())
	cmds := make([]queueCmds, len(cfgs))
	for i, cfg := range cfgs {
		cmds[i] = queueCmds{
			pending: pipe.ZCard(ctx, s.readyKey(cfg.Name)),
			running: pipe.SCard(ctx, s.queueRunningKey(cfg.Name)),
			term:    pipe.HMGet(ctx, s.queueTerminalKey(cfg.Name), "succeeded", "dead"),
		}
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		out := make([]QueueStats, 0, len(cfgs))
		for _, cfg := range cfgs {
			out = append(out, QueueStats{QueueConfig: cfg})
		}
		return out
	}
	if initCmd.Val() == 0 {
		s.syncLegacyIndexes()
		return s.listQueuesInitialized(ctx, cfgs)
	}
	out := make([]QueueStats, 0, len(cfgs))
	for i, cfg := range cfgs {
		st := QueueStats{
			QueueConfig: cfg,
			Pending:     int(cmds[i].pending.Val()),
			Running:     int(cmds[i].running.Val()),
		}
		vals := cmds[i].term.Val()
		if len(vals) >= 1 {
			st.Succeeded = parseNonNegCounter(vals[0])
		}
		if len(vals) >= 2 {
			st.Dead = parseNonNegCounter(vals[1])
		}
		out = append(out, st)
	}
	return out
}

func (s *RedisStore) listQueuesInitialized(ctx context.Context, cfgs []QueueConfig) []QueueStats {
	type queueCmds struct {
		pending *redis.IntCmd
		running *redis.IntCmd
		term    *redis.SliceCmd
	}
	pipe := s.rdb.Pipeline()
	cmds := make([]queueCmds, len(cfgs))
	for i, cfg := range cfgs {
		cmds[i] = queueCmds{
			pending: pipe.ZCard(ctx, s.readyKey(cfg.Name)),
			running: pipe.SCard(ctx, s.queueRunningKey(cfg.Name)),
			term:    pipe.HMGet(ctx, s.queueTerminalKey(cfg.Name), "succeeded", "dead"),
		}
	}
	_, _ = pipe.Exec(ctx)
	out := make([]QueueStats, 0, len(cfgs))
	for i, cfg := range cfgs {
		st := QueueStats{
			QueueConfig: cfg,
			Pending:     int(cmds[i].pending.Val()),
			Running:     int(cmds[i].running.Val()),
		}
		vals := cmds[i].term.Val()
		if len(vals) >= 1 {
			st.Succeeded = parseNonNegCounter(vals[0])
		}
		if len(vals) >= 2 {
			st.Dead = parseNonNegCounter(vals[1])
		}
		out = append(out, st)
	}
	return out
}

func parseNonNegCounter(v any) int {
	s, ok := v.(string)
	if !ok || s == "" {
		return 0
	}
	var n int
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0
		}
		n = n*10 + int(s[i]-'0')
	}
	return n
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
		var evictedJob Job
		hasEvicted := false
		if err == nil {
			if json.Unmarshal([]byte(raw), &evictedJob) == nil {
				if evictedJob.Status == StatusPending || evictedJob.Status == StatusRunning {
					_ = s.rdb.RPush(ctx, s.k("order"), oldID).Err()
					continue
				}
				hasEvicted = true
			}
		}
		if removed, delErr := s.rdb.HDel(ctx, s.k("jobs"), oldID).Result(); delErr == nil && removed > 0 && hasEvicted {
			s.decrementTerminalCounter(ctx, evictedJob.Queue, evictedJob.Status)
		}
	}
}

func (s *RedisStore) ClaimNext(queue string, now time.Time, activePartitions map[string]bool) (*Job, error) {
	ctx := context.Background()
	node := s.NodeIdentity()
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
		// Foreign jobs do not spend the local scan budget, so regional backlogs cannot starve peers.
		const batchSize, scanLimit = 64, 1024
		offset := int64(0)
		for scanned := 0; scanned < scanLimit; {
			maxScore := fmt.Sprintf("%d", now.UnixMilli())
			ids, err := s.rdb.ZRangeByScore(ctx, s.readyKey(queue), &redis.ZRangeBy{
				Min:    "-inf",
				Max:    maxScore,
				Offset: offset,
				Count:  batchSize,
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
			offset += int64(len(ids))
			for idx, id := range ids {
				rawVal := raws[idx]
				rawStr, ok := rawVal.(string)
				if !ok || rawStr == "" {
					removed, err := s.rdb.ZRem(ctx, s.readyKey(queue), id).Result()
					if err != nil {
						retErr = err
						return
					}
					offset -= removed
					continue
				}
				var j Job
				if json.Unmarshal([]byte(rawStr), &j) != nil {
					removed, err := s.rdb.ZRem(ctx, s.readyKey(queue), id).Result()
					if err != nil {
						retErr = err
						return
					}
					offset -= removed
					continue
				}
				if j.Queue != queue || j.Status != StatusPending {
					removed, err := s.rdb.ZRem(ctx, s.readyKey(queue), id).Result()
					if err != nil {
						retErr = err
						return
					}
					offset -= removed
					continue
				}
				if !NodeMatchesTarget(node, j.Affinity()) || j.RunAt.After(now) {
					continue
				}
				scanned++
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
					} else if err != nil && err != redis.Nil {
						retErr = err
						return
					}
				}
				j.leaseToken = rand.Text()
				j.Status = StatusRunning
				j.Attempts++
				j.StartedAt = now
				j.Error = ""
				b, _ := json.Marshal(&j)
				pipe := s.rdb.TxPipeline()
				result := pipe.Eval(ctx, luaClaimJob, s.transitionKeys(&j),
					id, rawStr, b, s.leaseValue(j.leaseToken), defaultJobLeaseTTL.Milliseconds(),
					j.PartitionKey, "", s.k("lease:"), q.GlobalConcurrency)
				if _, retErr = pipe.Exec(ctx); retErr != nil {
					return
				}
				if result.Val() != int64(1) {
					continue
				}
				s.claims.Store(id, j.leaseToken)
				claimed = &j
				return
			}
			if len(ids) < batchSize {
				return
			}
		}
	})
	if lockErr != nil {
		return nil, lockErr
	}
	return claimed, retErr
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
		prevStatus := j.Status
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
		s.decrementTerminalCounter(ctx, j.Queue, prevStatus)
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
	const batchSize = 256
	for end := len(ids); end > 0 && len(out) < limit; end -= batchSize {
		start := end - batchSize
		if start < 0 {
			start = 0
		}
		chunkLen := end - start
		fields := make([]string, chunkLen)
		for i := 0; i < chunkLen; i++ {
			fields[i] = ids[end-1-i]
		}
		vals, err := s.rdb.HMGet(ctx, s.k("jobs"), fields...).Result()
		if err != nil {
			continue
		}
		for _, v := range vals {
			if len(out) >= limit {
				break
			}
			raw, ok := v.(string)
			if !ok || raw == "" {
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
	}
	return out
}

var luaDecrNonNeg = redis.NewScript(`
local cur = tonumber(redis.call("HGET", KEYS[1], ARGV[1]) or "0")
if cur and cur > 0 then
  return redis.call("HINCRBY", KEYS[1], ARGV[1], -1)
end
return 0
`)

func (s *RedisStore) decrementTerminalCounter(ctx context.Context, queue string, status JobStatus) {
	field := ""
	switch status {
	case StatusSucceeded:
		field = "succeeded"
	case StatusDead, StatusFailed:
		field = "dead"
	default:
		return
	}
	_, _ = luaDecrNonNeg.Run(ctx, s.rdb, []string{s.queueTerminalKey(queue)}, field).Result()
}

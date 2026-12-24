// Package store implements durable job, queue and cron storage.
package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

type JobStatus string

const (
	StatusPending   JobStatus = "pending"
	StatusRunning   JobStatus = "running"
	StatusSucceeded JobStatus = "succeeded"
	StatusFailed    JobStatus = "failed"
	StatusDead      JobStatus = "dead"
)

type QueueConfig struct {
	Name              string `json:"name"`
	Concurrency       int    `json:"concurrency"`                  // 1 = strict FIFO serial, >1 = per-node parallel worker pool
	GlobalConcurrency int    `json:"global_concurrency,omitempty"` // optional cluster-wide running cap across all nodes (0 = unlimited)
	TimeoutSec        int    `json:"timeout_sec"`
	Paused            bool   `json:"paused"`
	Description       string `json:"description,omitempty"`
}

type CronSpec struct {
	TargetRegions []string `json:"target_regions,omitempty"`
	TargetNodes   []string `json:"target_nodes,omitempty"`
	TargetTags    []string `json:"target_tags,omitempty"`

	ID           string    `json:"id"`
	Name         string    `json:"name"`
	Expr         string    `json:"expr"`
	Queue        string    `json:"queue"`
	Executor     string    `json:"executor"` // php-cli | http | shell
	Handler      string    `json:"handler"`
	Args         []any     `json:"args,omitempty"`
	PartitionKey string    `json:"partition_key,omitempty"`
	TimeoutSec   int       `json:"timeout_sec,omitempty"`
	RetryDelays  []int     `json:"retry_delays,omitempty"`
	Enabled      bool      `json:"enabled"`
	LastRunAt    time.Time `json:"last_run_at,omitempty"`
	NextRunAt    time.Time `json:"next_run_at,omitempty"`
}

type Job struct {
	TargetRegions []string `json:"target_regions,omitempty"`
	TargetNodes   []string `json:"target_nodes,omitempty"`
	TargetTags    []string `json:"target_tags,omitempty"`

	leaseToken string // Immutable execution capability; deliberately absent from JSON.
	// Duplicate is transient enqueue metadata; it never changes the public job JSON.
	Duplicate    bool      `json:"-"`
	ID           string    `json:"id"`
	Queue        string    `json:"queue"`
	Executor     string    `json:"executor"` // php-cli | http | shell
	Handler      string    `json:"handler"`
	Args         []any     `json:"args,omitempty"`
	UniqueKey    string    `json:"unique_key,omitempty"`
	PartitionKey string    `json:"partition_key,omitempty"`
	Status       JobStatus `json:"status"`
	Attempts     int       `json:"attempts"`
	MaxRetries   int       `json:"max_retries"`
	RetryDelays  []int     `json:"retry_delays,omitempty"`
	TimeoutSec   int       `json:"timeout_sec,omitempty"`
	RunAt        time.Time `json:"run_at"`
	CreatedAt    time.Time `json:"created_at"`
	StartedAt    time.Time `json:"started_at,omitempty"`
	FinishedAt   time.Time `json:"finished_at,omitempty"`
	DurationMs   int64     `json:"duration_ms,omitempty"`
	Stdout       string    `json:"stdout,omitempty"`
	Stderr       string    `json:"stderr,omitempty"`
	Error        string    `json:"error,omitempty"`
}

type QueueStats struct {
	QueueConfig
	Pending   int `json:"pending"`
	Running   int `json:"running"`
	Succeeded int `json:"succeeded"`
	Dead      int `json:"dead"`
}

type snapshot struct {
	Seq    int64                  `json:"seq"`
	Queues map[string]QueueConfig `json:"queues"`
	Crons  map[string]CronSpec    `json:"crons"`
	Jobs   []*Job                 `json:"jobs"`
}

// FileStore is a crash-safe, zero-dependency persistent store backed by atomic JSON snapshots.
// It is designed behind clean methods so MySQL/Redis backends can be swapped in seamlessly.
type FileStore struct {
	nodeState
	fs      snapshotFS // nil uses the OS; injectable to exercise filesystem failures
	mu      sync.Mutex
	path    string
	maxJobs int
	seq     int64
	queues  map[string]QueueConfig
	crons   map[string]CronSpec
	jobs    map[string]*Job
	order   []string // FIFO insertion order
}

func NewFileStore(path string, maxJobs int) (*FileStore, error) {
	if maxJobs <= 0 {
		maxJobs = 5000
	}
	s := &FileStore{
		path:    path,
		maxJobs: maxJobs,
		queues:  make(map[string]QueueConfig),
		crons:   make(map[string]CronSpec),
		jobs:    make(map[string]*Job),
	}
	if path != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
		if err := s.load(); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	return s, nil
}

func (s *FileStore) load() error {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}
	var snap snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return err
	}
	s.seq = snap.Seq
	if snap.Queues != nil {
		s.queues = snap.Queues
	}
	if snap.Crons != nil {
		s.crons = snap.Crons
	}
	for _, j := range snap.Jobs {
		if j == nil {
			continue
		}
		// Recover interrupted running jobs on restart back to pending.
		if j.Status == StatusRunning {
			j.Status = StatusPending
		}
		s.jobs[j.ID] = j
		s.order = append(s.order, j.ID)
	}
	return nil
}

func (s *FileStore) EnsureQueue(cfg QueueConfig) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.TimeoutSec <= 0 {
		cfg.TimeoutSec = 300
	}
	if existing, ok := s.queues[cfg.Name]; ok {
		cfg.Paused = existing.Paused
	}
	old, existed := s.queues[cfg.Name]
	s.queues[cfg.Name] = cfg
	return s.commitLocked(func() {
		if existed {
			s.queues[cfg.Name] = old
		} else {
			delete(s.queues, cfg.Name)
		}
	})
}

func (s *FileStore) SetQueuePaused(name string, paused bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[name]
	if !ok {
		return fmt.Errorf("queue %q not found", name)
	}
	old := q
	q.Paused = paused
	s.queues[name] = q
	return s.commitLocked(func() { s.queues[name] = old })
}

func (s *FileStore) ListQueueConfigs() []QueueConfig {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]QueueConfig, 0, len(s.queues))
	for _, q := range s.queues {
		out = append(out, q)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *FileStore) ListQueues() []QueueStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]QueueStats, 0, len(s.queues))
	for _, q := range s.queues {
		st := QueueStats{QueueConfig: q}
		for _, j := range s.jobs {
			if j.Queue != q.Name {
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
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *FileStore) GetQueue(name string) (QueueConfig, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[name]
	return q, ok
}

func (s *FileStore) UpsertCron(spec CronSpec) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, existed := s.crons[spec.ID]
	s.crons[spec.ID] = copyCronAffinity(spec)
	return s.commitLocked(func() {
		if existed {
			s.crons[spec.ID] = old
		} else {
			delete(s.crons, spec.ID)
		}
	})
}

func (s *FileStore) DeleteCron(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, existed := s.crons[id]
	delete(s.crons, id)
	return s.commitLocked(func() {
		if existed {
			s.crons[id] = old
		}
	})
}

func (s *FileStore) ListCrons() []CronSpec {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]CronSpec, 0, len(s.crons))
	for _, c := range s.crons {
		out = append(out, copyCronAffinity(c))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *FileStore) GetCron(id string) (CronSpec, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.crons[id]
	return copyCronAffinity(c), ok
}

// Enqueue inserts a new job. If unique_key matches an existing pending/running job in the same queue,
// returns the existing job with Duplicate set on the returned copy.
func (s *FileStore) Enqueue(job *Job) (*Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	input := copyJobAffinity(*job)
	job = &input
	oldSeq := s.seq
	oldOrder := s.order
	oldJobs := make(map[string]*Job)
	if len(s.order) >= s.maxJobs {
		for id, j := range s.jobs {
			if j.Status == StatusSucceeded || j.Status == StatusDead {
				oldJobs[id] = j
			}
		}
	}
	if job.Queue == "" {
		job.Queue = "serial_default"
	}
	oldQueue, queueExisted := s.queues[job.Queue]
	if !queueExisted {
		s.queues[job.Queue] = QueueConfig{Name: job.Queue, Concurrency: 1, TimeoutSec: 300}
	}
	if job.UniqueKey != "" {
		for _, existing := range s.jobs {
			if existing.Queue == job.Queue && existing.UniqueKey == job.UniqueKey &&
				(existing.Status == StatusPending || existing.Status == StatusRunning) {
				cp := copyJobAffinity(*existing)
				cp.Duplicate = true
				return &cp, nil
			}
		}
	}
	s.seq++
	now := time.Now()
	if job.ID == "" {
		job.ID = fmt.Sprintf("job_%d_%d", now.UnixMilli(), s.seq)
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
	stored := *job
	if old, exists := s.jobs[stored.ID]; exists {
		oldJobs[stored.ID] = old
	}
	s.jobs[stored.ID] = &stored
	s.order = append(s.order, stored.ID)
	s.pruneLocked()
	if err := s.commitLocked(func() {
		s.seq, s.order = oldSeq, oldOrder
		delete(s.jobs, stored.ID)
		for id, old := range oldJobs {
			s.jobs[id] = old
		}
		if queueExisted {
			s.queues[job.Queue] = oldQueue
		} else {
			delete(s.queues, job.Queue)
		}
	}); err != nil {
		return nil, err
	}
	cp := copyJobAffinity(stored)
	return &cp, nil
}

func (s *FileStore) pruneLocked() {
	if len(s.order) <= s.maxJobs {
		return
	}
	kept := make([]string, 0, len(s.order))
	dropBudget := len(s.order) - s.maxJobs
	for _, id := range s.order {
		j, ok := s.jobs[id]
		if !ok {
			continue
		}
		if dropBudget > 0 && (j.Status == StatusSucceeded || j.Status == StatusDead) {
			delete(s.jobs, id)
			dropBudget--
			continue
		}
		kept = append(kept, id)
	}
	s.order = kept
}

// ClaimNext finds the earliest due pending job in queue whose partition_key is not currently active.
func (s *FileStore) ClaimNext(queue string, now time.Time, activePartitions map[string]bool) (*Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.queues[queue]
	if !ok || q.Paused {
		return nil, nil
	}
	node := s.NodeIdentity()
	for _, id := range s.order {
		j, ok := s.jobs[id]
		if !ok || j.Queue != queue || j.Status != StatusPending {
			continue
		}
		if !NodeMatchesTarget(node, j.Affinity()) || j.RunAt.After(now) {
			continue
		}
		if j.PartitionKey != "" && activePartitions[j.PartitionKey] {
			continue
		}
		old := *j
		j.Status = StatusRunning
		j.Attempts++
		j.StartedAt = now
		j.Error = ""
		if err := s.commitLocked(func() { *j = old }); err != nil {
			return nil, err
		}
		cp := copyJobAffinity(*j)
		return &cp, nil
	}
	return nil, nil
}

func (s *FileStore) Complete(id string, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return fmt.Errorf("job %q not found", id)
	}
	old := *j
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
	return s.commitLocked(func() { *j = old })
}

func (s *FileStore) RetryNow(id string) (*Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return nil, fmt.Errorf("job %q not found", id)
	}
	if j.Status == StatusRunning {
		return nil, fmt.Errorf("job %q is currently running", id)
	}
	old := *j
	j.Status = StatusPending
	j.RunAt = time.Now()
	j.Error = ""
	if err := s.commitLocked(func() { *j = old }); err != nil {
		return nil, err
	}
	cp := copyJobAffinity(*j)
	return &cp, nil
}

func (s *FileStore) GetJob(id string) (*Job, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return nil, false
	}
	cp := copyJobAffinity(*j)
	return &cp, true
}

func (s *FileStore) ListJobs(queue string, status JobStatus, limit int) []*Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 {
		limit = 100
	}
	out := make([]*Job, 0, limit)
	for i := len(s.order) - 1; i >= 0 && len(out) < limit; i-- {
		j, ok := s.jobs[s.order[i]]
		if !ok {
			continue
		}
		if queue != "" && j.Queue != queue {
			continue
		}
		if status != "" && j.Status != status {
			continue
		}
		cp := copyJobAffinity(*j)
		out = append(out, &cp)
	}
	return out
}

func truncateStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "\n...[truncated]"
}

// Interrupt releases a shutdown-cancelled claim without spending a retry attempt.
func (s *FileStore) Interrupt(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return fmt.Errorf("job %q not found", id)
	}
	old := *j
	if j.Status != StatusRunning {
		return nil
	}
	j.Status = StatusPending
	if j.Attempts > 0 {
		j.Attempts--
	}
	j.StartedAt = time.Time{}
	return s.commitLocked(func() { *j = old })
}

package store

import (
	"context"
	"errors"
	"time"
)

// ErrLeaseLost indicates that a distributed execution lease is no longer owned by this node.
var ErrLeaseLost = errors.New("job execution lease lost")

// Store is the persistence contract implemented by FileStore, MySQLStore, and RedisStore.
type Store interface {
	EnsureQueue(cfg QueueConfig) error
	SetQueuePaused(name string, paused bool) error
	ListQueues() []QueueStats
	GetQueue(name string) (QueueConfig, bool)

	UpsertCron(spec CronSpec) error
	DeleteCron(id string) error
	ListCrons() []CronSpec
	GetCron(id string) (CronSpec, bool)

	Enqueue(job *Job) (*Job, error)
	ClaimNext(queue string, now time.Time, activePartitions map[string]bool) (*Job, error)
	Complete(id string, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error
	Interrupt(id string) error
	RetryNow(id string) (*Job, error)
	GetJob(id string) (*Job, bool)
	ListJobs(queue string, status JobStatus, limit int) []*Job
	Close() error
}

// ClusterCoordinator is an optional interface implemented by distributed stores (e.g. RedisStore)
// to support multi-node HA: cron leader election, job execution leases, and safe crash recovery.
type ClusterCoordinator interface {
	NodeID() string
	AcquireCronLeader(ctx context.Context, ttl time.Duration) bool
	RenewJobLease(jobID string, ttl time.Duration) error
	RecoverStaleRunningJobs() int
}

// ClaimLeases binds every mutation to the immutable claim returned by ClaimNext.
// Tokens are private execution metadata and never enter the public Job JSON.
// The ID-only Store methods remain available to existing in-process callers.
type ClaimLeases interface {
	RenewClaimLease(job *Job, ttl time.Duration) error
	CompleteClaim(job *Job, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error
	InterruptClaim(job *Job) error
}

// StaleJobRecoverer allows lease recovery independently of cron leadership.
type StaleJobRecoverer interface {
	RecoverStaleRunningJobs() int
}

// QueueConfigLister is an optional fast path for enumerating configured queues
// without scanning or aggregating job status histograms across the entire job store.
type QueueConfigLister interface {
	ListQueueConfigs() []QueueConfig
}

// Close is a no-op for FileStore.
func (s *FileStore) Close() error { return nil }

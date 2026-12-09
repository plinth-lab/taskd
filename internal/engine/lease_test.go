package engine

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/plinth-lab/taskd/internal/store"
)

type fakeClusterStore struct {
	*store.FileStore
	renewFn       func(jobID string, ttl time.Duration) error
	completeCalls atomic.Int32
}

func (f *fakeClusterStore) NodeID() string { return "test-node-1" }
func (f *fakeClusterStore) AcquireCronLeader(ctx context.Context, ttl time.Duration) bool {
	return true
}
func (f *fakeClusterStore) RenewJobLease(jobID string, ttl time.Duration) error {
	return f.renewFn(jobID, ttl)
}
func (f *fakeClusterStore) RecoverStaleRunningJobs() int { return 0 }
func (f *fakeClusterStore) Complete(id string, status store.JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error {
	f.completeCalls.Add(1)
	return f.FileStore.Complete(id, status, stdout, stderr, errMsg, nextRunAt)
}

type blockingExec struct {
	cancelled atomic.Bool
}

func (b *blockingExec) Execute(ctx context.Context, job *store.Job) ExecResult {
	select {
	case <-ctx.Done():
		b.cancelled.Store(true)
		return ExecResult{Err: ctx.Err()}
	case <-time.After(2 * time.Second):
		return ExecResult{}
	}
}

func TestExecuteJobCancelsOnLeaseLost(t *testing.T) {
	fs, err := store.NewFileStore("", 100)
	if err != nil {
		t.Fatal(err)
	}
	fcs := &fakeClusterStore{
		FileStore: fs,
		renewFn: func(jobID string, ttl time.Duration) error {
			return store.ErrLeaseLost
		},
	}
	exec := &blockingExec{}
	eng := New(fcs, Config{
		LeaseRenewInterval: 15 * time.Millisecond,
		LeaseTTL:           100 * time.Millisecond,
	}, exec)

	job := &store.Job{ID: "job-lease-lost", Queue: "default", TimeoutSec: 5}
	eng.executeJob(context.Background(), job, 5)

	if !exec.cancelled.Load() {
		t.Fatal("expected job execution context to be cancelled when lease is lost")
	}
	if fcs.completeCalls.Load() != 0 {
		t.Fatalf("expected Complete() NOT to be called after lease loss, got %d calls", fcs.completeCalls.Load())
	}
}

func TestExecuteJobCancelsAfterThreeTransientLeaseErrors(t *testing.T) {
	fs, err := store.NewFileStore("", 100)
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	fcs := &fakeClusterStore{
		FileStore: fs,
		renewFn: func(jobID string, ttl time.Duration) error {
			attempts.Add(1)
			return errors.New("redis timeout")
		},
	}
	exec := &blockingExec{}
	eng := New(fcs, Config{
		LeaseRenewInterval: 10 * time.Millisecond,
		LeaseTTL:           100 * time.Millisecond,
	}, exec)

	job := &store.Job{ID: "job-transient-err", Queue: "default", TimeoutSec: 5}
	eng.executeJob(context.Background(), job, 5)

	if attempts.Load() != 3 {
		t.Fatalf("expected exactly 3 renew attempts before cancellation, got %d", attempts.Load())
	}
	if !exec.cancelled.Load() {
		t.Fatal("expected execution context to be cancelled after 3 consecutive renew errors")
	}
	if fcs.completeCalls.Load() != 0 {
		t.Fatalf("expected Complete() NOT to be called after lease loss, got %d calls", fcs.completeCalls.Load())
	}
}

// claimAwareStore implements leases without cron coordination, as MySQL does.
// It records the actual claim object so the engine cannot accidentally use ID-only writes.
type claimAwareStore struct {
	*store.FileStore
	renew       func(*store.Job) error
	completed   chan *store.Job
	interrupted chan *store.Job
}

func (s *claimAwareStore) RenewClaimLease(j *store.Job, _ time.Duration) error {
	return s.renew(j)
}
func (s *claimAwareStore) CompleteClaim(j *store.Job, _ store.JobStatus, _, _, _ string, _ time.Time) error {
	s.completed <- j
	return nil
}
func (s *claimAwareStore) InterruptClaim(j *store.Job) error {
	s.interrupted <- j
	return nil
}

func TestEnginePropagatesOriginalClaimToLeaseOperations(t *testing.T) {
	for _, scenario := range []string{"complete", "interrupt", "lease-lost"} {
		t.Run(scenario, func(t *testing.T) {
			fs, err := store.NewFileStore("", 10)
			if err != nil {
				t.Fatal(err)
			}
			claim := &store.Job{ID: "claimed", TimeoutSec: 5}
			renewed := make(chan *store.Job, 1)
			st := &claimAwareStore{
				FileStore:   fs,
				completed:   make(chan *store.Job, 1),
				interrupted: make(chan *store.Job, 1),
				renew:       func(j *store.Job) error { renewed <- j; return store.ErrLeaseLost },
			}
			parent, cancel := context.WithCancel(context.Background())
			defer cancel()
			executor := &funcExecutor{fn: func(ctx context.Context, _ *store.Job) ExecResult {
				if scenario == "interrupt" {
					cancel()
				}
				if scenario == "lease-lost" {
					<-ctx.Done()
					return ExecResult{Err: ctx.Err()}
				}
				return ExecResult{}
			}}
			eng := New(st, Config{LeaseRenewInterval: time.Millisecond}, executor)
			eng.executeJob(parent, claim, 5)
			var got *store.Job
			switch scenario {
			case "complete":
				select {
				case got = <-st.completed:
				default:
					t.Fatal("claim completion missing")
				}
			case "interrupt":
				select {
				case got = <-st.interrupted:
				default:
					t.Fatal("claim interrupt missing")
				}
			case "lease-lost":
				select {
				case got = <-renewed:
				default:
					t.Fatal("claim renewal missing")
				}
				if len(st.completed) != 0 || len(st.interrupted) != 0 {
					t.Fatal("lost claim was mutated")
				}
			}
			if got != claim {
				t.Fatalf("engine lost claim identity: got=%p want=%p", got, claim)
			}
		})
	}
}

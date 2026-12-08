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

package engine

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/plinth-lab/taskd/internal/cron"
	"github.com/plinth-lab/taskd/internal/store"
)

type funcExecutor struct {
	fn func(ctx context.Context, job *store.Job) ExecResult
}

func (f *funcExecutor) Execute(ctx context.Context, job *store.Job) ExecResult {
	return f.fn(ctx, job)
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for: %s", msg)
}

func TestSerialQueueFIFOAndSingleConcurrency(t *testing.T) {
	st, err := store.NewFileStore("", 100)
	if err != nil {
		t.Fatal(err)
	}
	st.EnsureQueue(store.QueueConfig{Name: "serial", Concurrency: 1, TimeoutSec: 10})

	var (
		active    int32
		maxActive int32
		mu        sync.Mutex
		order     []string
	)
	eng := New(st, Config{PollInterval: 10 * time.Millisecond}, &funcExecutor{
		fn: func(_ context.Context, job *store.Job) ExecResult {
			cur := atomic.AddInt32(&active, 1)
			for {
				prev := atomic.LoadInt32(&maxActive)
				if cur <= prev || atomic.CompareAndSwapInt32(&maxActive, prev, cur) {
					break
				}
			}
			time.Sleep(35 * time.Millisecond)
			mu.Lock()
			order = append(order, job.Handler)
			mu.Unlock()
			atomic.AddInt32(&active, -1)
			return ExecResult{Stdout: "ok"}
		},
	})
	eng.Start(context.Background())
	defer eng.Stop()

	for _, h := range []string{"step1", "step2", "step3"} {
		st.Enqueue(&store.Job{Queue: "serial", Handler: h})
	}
	eng.Notify()

	waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(order) == 3
	}, "all 3 serial jobs")

	if maxActive != 1 {
		t.Fatalf("expected maxActive=1 in serial queue, got %d", maxActive)
	}
	if order[0] != "step1" || order[1] != "step2" || order[2] != "step3" {
		t.Fatalf("expected FIFO order [step1 step2 step3], got %v", order)
	}
}

func TestParallelQueueAndPartitionSerialization(t *testing.T) {
	st, err := store.NewFileStore("", 100)
	if err != nil {
		t.Fatal(err)
	}
	st.EnsureQueue(store.QueueConfig{Name: "parallel", Concurrency: 4, TimeoutSec: 10})

	var (
		active         int32
		maxActive      int32
		partOverlap    int32
		partActiveLock sync.Mutex
		partActive     = map[string]int{}
		doneCount      int32
	)
	eng := New(st, Config{PollInterval: 10 * time.Millisecond}, &funcExecutor{
		fn: func(_ context.Context, job *store.Job) ExecResult {
			cur := atomic.AddInt32(&active, 1)
			for {
				prev := atomic.LoadInt32(&maxActive)
				if cur <= prev || atomic.CompareAndSwapInt32(&maxActive, prev, cur) {
					break
				}
			}
			if job.PartitionKey != "" {
				partActiveLock.Lock()
				partActive[job.PartitionKey]++
				if partActive[job.PartitionKey] > 1 {
					atomic.AddInt32(&partOverlap, 1)
				}
				partActiveLock.Unlock()
			}
			time.Sleep(50 * time.Millisecond)
			if job.PartitionKey != "" {
				partActiveLock.Lock()
				partActive[job.PartitionKey]--
				partActiveLock.Unlock()
			}
			atomic.AddInt32(&active, -1)
			atomic.AddInt32(&doneCount, 1)
			return ExecResult{Stdout: "ok"}
		},
	})
	eng.Start(context.Background())
	defer eng.Stop()

	// Two jobs share partition "gameA" (must serialize), while "gameB" & "gameC" run in parallel.
	st.Enqueue(&store.Job{Queue: "parallel", Handler: "a1", PartitionKey: "gameA"})
	st.Enqueue(&store.Job{Queue: "parallel", Handler: "a2", PartitionKey: "gameA"})
	st.Enqueue(&store.Job{Queue: "parallel", Handler: "b1", PartitionKey: "gameB"})
	st.Enqueue(&store.Job{Queue: "parallel", Handler: "c1", PartitionKey: "gameC"})
	eng.Notify()

	waitUntil(t, 2*time.Second, func() bool {
		return atomic.LoadInt32(&doneCount) == 4
	}, "all 4 parallel jobs")

	if maxActive < 2 {
		t.Fatalf("expected parallel execution (maxActive >= 2), got %d", maxActive)
	}
	if partOverlap != 0 {
		t.Fatalf("expected zero overlap on same partition_key, got %d", partOverlap)
	}
}

func TestUniqueKeyDedupAndRetryBackoff(t *testing.T) {
	st, err := store.NewFileStore("", 100)
	if err != nil {
		t.Fatal(err)
	}
	st.EnsureQueue(store.QueueConfig{Name: "retryq", Concurrency: 1, TimeoutSec: 5})

	j1, err1 := st.Enqueue(&store.Job{Queue: "retryq", Handler: "flaky", UniqueKey: "k1", RetryDelays: []int{1}})
	j2, err2 := st.Enqueue(&store.Job{Queue: "retryq", Handler: "flaky", UniqueKey: "k1"})
	if err1 != nil || err2 != nil {
		t.Fatalf("enqueue: %v %v", err1, err2)
	}
	if j1.Duplicate || !j2.Duplicate || j1.ID != j2.ID {
		t.Fatalf("expected unique_key dedup: dup1=%v dup2=%v ids=%s/%s", j1.Duplicate, j2.Duplicate, j1.ID, j2.ID)
	}

	var calls int32
	eng := New(st, Config{PollInterval: 20 * time.Millisecond}, &funcExecutor{
		fn: func(_ context.Context, _ *store.Job) ExecResult {
			if atomic.AddInt32(&calls, 1) == 1 {
				return ExecResult{Err: errors.New("temporary failure")}
			}
			return ExecResult{Stdout: "recovered"}
		},
	})
	eng.Start(context.Background())
	defer eng.Stop()

	waitUntil(t, 3*time.Second, func() bool {
		j, ok := st.GetJob(j1.ID)
		return ok && j.Status == store.StatusSucceeded
	}, "job recovery after retry")

	if atomic.LoadInt32(&calls) != 2 {
		t.Fatalf("expected 2 attempts, got %d", calls)
	}
}

func TestCronExprParseAndMatch(t *testing.T) {
	expr, err := cron.Parse("*/10 9-18 * * 1-5")
	if err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	mon := time.Date(2026, 12, 7, 10, 20, 0, 0, time.Local) // Monday 10:20
	if !expr.Matches(mon) {
		t.Fatalf("expected %v to match", mon)
	}
	sun := time.Date(2026, 12, 6, 10, 20, 0, 0, time.Local) // Sunday 10:20
	if expr.Matches(sun) {
		t.Fatalf("expected Sunday %v not to match", sun)
	}
}

func TestNoRetryMarksDeadImmediately(t *testing.T) {
	st, err := store.NewFileStore("", 100)
	if err != nil {
		t.Fatal(err)
	}
	st.EnsureQueue(store.QueueConfig{Name: "noretryq", Concurrency: 1, TimeoutSec: 5})

	j, _ := st.Enqueue(&store.Job{Queue: "noretryq", Handler: "bad_payload", RetryDelays: []int{1, 2, 3}})
	var calls int32
	eng := New(st, Config{PollInterval: 10 * time.Millisecond}, &funcExecutor{
		fn: func(_ context.Context, _ *store.Job) ExecResult {
			atomic.AddInt32(&calls, 1)
			return ExecResult{Err: errors.New("400 bad request"), NoRetry: true}
		},
	})
	eng.Start(context.Background())
	defer eng.Stop()
	eng.Notify()

	waitUntil(t, 2*time.Second, func() bool {
		got, ok := st.GetJob(j.ID)
		return ok && got.Status == store.StatusDead
	}, "job marked dead immediately on NoRetry")

	if atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("expected exactly 1 call on NoRetry, got %d", calls)
	}
}

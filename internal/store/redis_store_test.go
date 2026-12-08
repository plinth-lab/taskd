package store

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func newTestRedisPair(t *testing.T) (*RedisStore, *RedisStore, func()) {
	t.Helper()
	if testRedisAddr == "" {
		t.Skip("sandbox denies local sockets; Redis socket integration unavailable")
	}
	prefix := fmt.Sprintf("taskd_test_%d", time.Now().UnixNano())
	a, err := NewRedisStoreWithNodeID(testRedisAddr, "", 0, prefix, 500, "node-A")
	if err != nil {
		t.Fatalf("isolated redis unavailable: %v", err)
	}
	b, err := NewRedisStoreWithNodeID(testRedisAddr, "", 0, prefix, 500, "node-B")
	if err != nil {
		_ = a.Close()
		t.Fatalf("node-B connect failed: %v", err)
	}
	cleanup := func() {
		ctx := context.Background()
		keys, _ := a.rdb.Keys(ctx, prefix+":*").Result()
		if len(keys) > 0 {
			_ = a.rdb.Del(ctx, keys...).Err()
		}
		_ = a.Close()
		_ = b.Close()
	}
	return a, b, cleanup
}

func TestRedisMultiNodeClaimMutualExclusion(t *testing.T) {
	a, b, cleanup := newTestRedisPair(t)
	defer cleanup()

	a.EnsureQueue(QueueConfig{Name: "q1", Concurrency: 4, TimeoutSec: 60})
	const total = 20
	for i := 0; i < total; i++ {
		a.Enqueue(&Job{Queue: "q1", Handler: fmt.Sprintf("h_%d", i)})
	}

	var (
		mu      sync.Mutex
		claimed = make(map[string]string)
		dups    int
		wg      sync.WaitGroup
	)
	worker := func(name string, st *RedisStore) {
		defer wg.Done()
		for {
			j, _ := st.ClaimNext("q1", time.Now(), nil)
			if j == nil {
				return
			}
			mu.Lock()
			if prev, exists := claimed[j.ID]; exists {
				dups++
				t.Errorf("duplicate claim for %s: prev=%s curr=%s", j.ID, prev, name)
			}
			claimed[j.ID] = name
			mu.Unlock()
		}
	}
	wg.Add(2)
	go worker("node-A", a)
	go worker("node-B", b)
	wg.Wait()

	if dups != 0 {
		t.Fatalf("expected 0 duplicate claims, got %d", dups)
	}
	if len(claimed) != total {
		t.Fatalf("expected %d unique claims, got %d", total, len(claimed))
	}
}

func TestRedisMultiNodePartitionExclusion(t *testing.T) {
	a, b, cleanup := newTestRedisPair(t)
	defer cleanup()

	a.EnsureQueue(QueueConfig{Name: "qpart", Concurrency: 4, TimeoutSec: 60})
	j1, _ := a.Enqueue(&Job{Queue: "qpart", Handler: "h1", PartitionKey: "app_1001"})
	j2, _ := a.Enqueue(&Job{Queue: "qpart", Handler: "h2", PartitionKey: "app_1001"})

	c1, _ := a.ClaimNext("qpart", time.Now(), nil)
	if c1 == nil || c1.ID != j1.ID {
		t.Fatalf("expected node-A to claim %s, got %+v", j1.ID, c1)
	}
	// Node B must NOT claim j2 while j1 (same PartitionKey) is running with an active lease on node-A.
	if c2, _ := b.ClaimNext("qpart", time.Now(), nil); c2 != nil {
		t.Fatalf("expected node-B to be blocked by cluster PartitionKey, but claimed %s", c2.ID)
	}
	// Complete j1 on node-A, then node-B can immediately claim j2.
	a.Complete(j1.ID, StatusSucceeded, "ok", "", "", time.Time{})
	c2, _ := b.ClaimNext("qpart", time.Now(), nil)
	if c2 == nil || c2.ID != j2.ID {
		t.Fatalf("expected node-B to claim %s after j1 finished, got %+v", j2.ID, c2)
	}
}

func TestRedisMultiNodeCronLeaderAndDedup(t *testing.T) {
	a, b, cleanup := newTestRedisPair(t)
	defer cleanup()

	ctx := context.Background()
	if !a.AcquireCronLeader(ctx, 250*time.Millisecond) {
		t.Fatalf("node-A should acquire cron leader")
	}
	if b.AcquireCronLeader(ctx, 250*time.Millisecond) {
		t.Fatalf("node-B must NOT acquire cron leader while node-A holds lease")
	}
	// After TTL expires, node-B takes over automatically.
	time.Sleep(300 * time.Millisecond)
	if !b.AcquireCronLeader(ctx, 250*time.Millisecond) {
		t.Fatalf("node-B should take over cron leader after TTL expiry")
	}

	// A completed job releases its unique key for subsequent enqueue.
	a.EnsureQueue(QueueConfig{Name: "qcron", Concurrency: 1, TimeoutSec: 60})
	uKey := "cron:daily_job:29999999"
	jA, errA := a.Enqueue(&Job{Queue: "qcron", Handler: "cron/h", UniqueKey: uKey})
	if errA != nil || jA.Duplicate {
		t.Fatalf("first cron enqueue should not be dup")
	}
	c, _ := a.ClaimNext("qcron", time.Now(), nil)
	a.Complete(c.ID, StatusSucceeded, "done", "", "", time.Time{})

	// Node B may enqueue the same key once the previous job is terminal.
	jB, errB := b.Enqueue(&Job{Queue: "qcron", Handler: "cron/h", UniqueKey: uKey})
	if errB != nil {
		t.Fatal(errB)
	}
	if jB.Duplicate || jB.ID == jA.ID {
		t.Fatalf("terminal cron should release active dedup window for %s, got dup=%v id=%s", jA.ID, jB.Duplicate, jB.ID)
	}
}

func TestRedisSafeCrashRecoveryRespectsLiveLease(t *testing.T) {
	a, b, cleanup := newTestRedisPair(t)
	defer cleanup()

	a.EnsureQueue(QueueConfig{Name: "qrec", Concurrency: 1, TimeoutSec: 60})
	j, _ := a.Enqueue(&Job{Queue: "qrec", Handler: "long_job"})
	claimed, _ := a.ClaimNext("qrec", time.Now(), nil)
	if claimed == nil || claimed.ID != j.ID {
		t.Fatalf("expected claim %s", j.ID)
	}

	// Node B runs recovery while node-A's lease is alive -> must recover 0!
	if n := b.RecoverStaleRunningJobs(); n != 0 {
		t.Fatalf("expected 0 recovered while lease alive, got %d", n)
	}

	// Simulate node-A crash (lease expired/deleted) -> node-B recovers and claims!
	_ = a.rdb.Del(context.Background(), a.leaseKey(j.ID)).Err()
	if n := b.RecoverStaleRunningJobs(); n != 1 {
		t.Fatalf("expected 1 orphaned job recovered after lease expiry, got %d", n)
	}
	reclaimed, _ := b.ClaimNext("qrec", time.Now(), nil)
	if reclaimed == nil || reclaimed.ID != j.ID {
		t.Fatalf("expected node-B to reclaim %s, got %+v", j.ID, reclaimed)
	}
}

func TestRedisHighThroughputMultiNode(t *testing.T) {
	a, b, cleanup := newTestRedisPair(t)
	defer cleanup()

	a.EnsureQueue(QueueConfig{Name: "qfast", Concurrency: 16, TimeoutSec: 60})
	const total = 400

	enqueueStart := time.Now()
	var enqWG sync.WaitGroup
	enqWG.Add(2)
	go func() {
		defer enqWG.Done()
		for i := 0; i < total/2; i++ {
			a.Enqueue(&Job{Queue: "qfast", Handler: fmt.Sprintf("fast_a_%d", i)})
		}
	}()
	go func() {
		defer enqWG.Done()
		for i := 0; i < total/2; i++ {
			b.Enqueue(&Job{Queue: "qfast", Handler: fmt.Sprintf("fast_b_%d", i)})
		}
	}()
	enqWG.Wait()
	enqElapsed := time.Since(enqueueStart)

	var (
		mu      sync.Mutex
		claimed = make(map[string]string, total)
		dups    int
		wg      sync.WaitGroup
	)
	drainStart := time.Now()
	worker := func(name string, st *RedisStore) {
		defer wg.Done()
		for {
			j, _ := st.ClaimNext("qfast", time.Now(), nil)
			if j == nil {
				return
			}
			mu.Lock()
			if prev, exists := claimed[j.ID]; exists {
				dups++
				t.Errorf("duplicate claim for %s: prev=%s curr=%s", j.ID, prev, name)
			}
			claimed[j.ID] = name
			mu.Unlock()
			st.Complete(j.ID, StatusSucceeded, "ok", "", "", time.Time{})
		}
	}
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go worker(fmt.Sprintf("node-A-%d", i), a)
		go worker(fmt.Sprintf("node-B-%d", i), b)
	}
	wg.Wait()
	drainElapsed := time.Since(drainStart)

	if dups != 0 {
		t.Fatalf("expected 0 duplicate claims, got %d", dups)
	}
	if len(claimed) != total {
		t.Fatalf("expected %d unique claims, got %d", total, len(claimed))
	}

	ctx := context.Background()
	if readyLeft, _ := a.rdb.ZCard(ctx, a.readyKey("qfast")).Result(); readyLeft != 0 {
		t.Fatalf("expected ready ZSET empty, got %d", readyLeft)
	}
	if runningLeft, _ := a.rdb.SCard(ctx, a.runningKey()).Result(); runningLeft != 0 {
		t.Fatalf("expected running Set empty, got %d", runningLeft)
	}
	t.Logf("2-node Redis throughput (%d jobs): enqueue=%v (%.0f/s), claim+complete=%v (%.0f/s)",
		total,
		enqElapsed.Round(time.Millisecond), float64(total)/enqElapsed.Seconds(),
		drainElapsed.Round(time.Millisecond), float64(total)/drainElapsed.Seconds(),
	)
}

func TestRedisMultiNodeGlobalConcurrencyCap(t *testing.T) {
	a, b, cleanup := newTestRedisPair(t)
	defer cleanup()
	a.EnsureQueue(QueueConfig{Name: "qcap", Concurrency: 4, GlobalConcurrency: 2, TimeoutSec: 30})
	b.EnsureQueue(QueueConfig{Name: "qcap", Concurrency: 4, GlobalConcurrency: 2, TimeoutSec: 30})

	for i := 0; i < 4; i++ {
		a.Enqueue(&Job{Queue: "qcap", Handler: fmt.Sprintf("h/%d", i), RunAt: time.Now().Add(-time.Second)})
	}

	now := time.Now()
	j1, _ := a.ClaimNext("qcap", now, nil)
	j2, _ := b.ClaimNext("qcap", now, nil)
	if j1 == nil || j2 == nil {
		t.Fatalf("expected first 2 claims across node A and B to succeed, got j1=%v j2=%v", j1, j2)
	}
	// Cluster cap (2) is now saturated: neither node A nor node B may claim a 3rd job.
	if j3, _ := a.ClaimNext("qcap", now, nil); j3 != nil {
		t.Fatalf("expected node A blocked by GlobalConcurrency=2, got %s", j3.ID)
	}
	if j3, _ := b.ClaimNext("qcap", now, nil); j3 != nil {
		t.Fatalf("expected node B blocked by GlobalConcurrency=2, got %s", j3.ID)
	}

	// Completing j1 frees one cluster slot.
	a.Complete(j1.ID, StatusSucceeded, "ok", "", "", time.Time{})
	j3, _ := b.ClaimNext("qcap", now, nil)
	if j3 == nil {
		t.Fatal("expected node B to claim 3rd job after j1 completed")
	}
	b.Complete(j2.ID, StatusSucceeded, "ok", "", "", time.Time{})
	b.Complete(j3.ID, StatusSucceeded, "ok", "", "", time.Time{})
}

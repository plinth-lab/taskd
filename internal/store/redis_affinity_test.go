// Redis integration checks targeting beyond the old scan limit and expiring observations.
package store

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisAffinityScansBeyondForeignBacklog(t *testing.T) {
	a, b, cleanup := newTestRedisPair(t)
	defer cleanup()
	a.SetNodeIdentity(NodeIdentity{NodeID: "sg-1", Region: "sg", Tags: []string{"primary"}})
	b.SetNodeIdentity(NodeIdentity{NodeID: "us-1", Region: "us", Tags: []string{"primary"}})
	if err := a.EnsureQueue(QueueConfig{Name: "q", Concurrency: 4}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	now := time.Now()
	// Populate through the native Redis representation to avoid 1100 producer lock round trips.
	pipe := a.rdb.TxPipeline()
	for i := 0; i < 1100; i++ {
		job := Job{ID: fmt.Sprintf("foreign_%04d", i), Queue: "q", Handler: "foreign", Status: StatusPending, RunAt: now, TargetRegions: []string{"us"}}
		raw, _ := json.Marshal(job)
		pipe.HSet(ctx, a.k("jobs"), job.ID, raw)
		pipe.ZAdd(ctx, a.readyKey("q"), redis.Z{Score: float64(now.UnixMilli()), Member: job.ID})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	local, err := a.Enqueue(&Job{Queue: "q", Handler: "local", TargetRegions: []string{"sg"}, TargetNodes: []string{"sg-1"}, TargetTags: []string{"primary"}})
	if err != nil {
		t.Fatal(err)
	}
	job, err := a.ClaimNext("q", time.Now(), nil)
	if err != nil || job == nil || job.ID != local.ID {
		t.Fatalf("claim=%+v err=%v", job, err)
	}
	if count := a.rdb.ZCard(ctx, a.readyKey("q")).Val(); count != 1100 {
		t.Fatalf("foreign queue count=%d", count)
	}
	job, err = b.ClaimNext("q", time.Now(), nil)
	if err != nil || job == nil || job.Handler != "foreign" {
		t.Fatalf("peer claim=%+v err=%v", job, err)
	}
}

func TestRedisNodeHeartbeatTTLAndScopedElection(t *testing.T) {
	a, b, cleanup := newTestRedisPair(t)
	defer cleanup()
	ctx := context.Background()
	now := time.Now()
	for _, info := range []NodeInfo{
		{NodeIdentity: NodeIdentity{NodeID: "sg-1", Region: "sg", Tags: []string{"primary"}}, StartedAt: now, LastSeenAt: now},
		{NodeIdentity: NodeIdentity{NodeID: "us-1", Region: "us", Tags: []string{}}, StartedAt: now, LastSeenAt: now},
	} {
		if err := a.HeartbeatNode(ctx, info, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	nodes, err := b.ListNodes(ctx)
	if err != nil || len(nodes) != 2 || nodes[0].NodeID != "sg-1" || nodes[1].Region != "us" {
		t.Fatalf("nodes=%+v err=%v", nodes, err)
	}
	keys, err := a.rdb.Keys(ctx, a.k("node:*")).Result()
	if err != nil || len(keys) != 2 {
		t.Fatalf("keys=%v err=%v", keys, err)
	}
	for _, key := range keys {
		if ttl := a.rdb.PTTL(ctx, key).Val(); ttl <= 0 || ttl > time.Minute {
			t.Fatalf("TTL=%v", ttl)
		}
		// Expire at a past server timestamp without sleep or flaky timing assertions.
		if err := a.rdb.PExpireAt(ctx, key, now.Add(-time.Second)).Err(); err != nil {
			t.Fatal(err)
		}
	}
	nodes, err = b.ListNodes(ctx)
	if err != nil || len(nodes) != 0 {
		t.Fatalf("expired nodes=%+v err=%v", nodes, err)
	}
	if !a.AcquireTargetCron(ctx, "local-cron", time.Minute) || b.AcquireTargetCron(ctx, "local-cron", time.Minute) {
		t.Fatal("scoped leader was not exclusive")
	}
	if !b.AcquireTargetCron(ctx, "different-cron", time.Minute) || !a.AcquireTargetCron(ctx, "local-cron", time.Minute) {
		t.Fatal("scoped elections not independent or renewable")
	}
}

func TestRedisNodeRegistryWithoutNetworkDoesNotPanic(t *testing.T) {
	st := &RedisStore{}
	if err := st.HeartbeatNode(context.Background(), NodeInfo{}, time.Minute); err == nil {
		t.Fatal("nil client accepted")
	}
	if _, err := st.ListNodes(context.Background()); err == nil {
		t.Fatal("nil client accepted")
	}
	if st.AcquireTargetCron(context.Background(), "id", time.Minute) {
		t.Fatal("nil client elected")
	}
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer client.Close()
	st.rdb = client
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := st.HeartbeatNode(ctx, NodeInfo{}, time.Minute); err == nil {
		t.Fatal("offline heartbeat succeeded")
	}
	if _, err := st.ListNodes(ctx); err == nil {
		t.Fatal("offline list succeeded")
	}
}

func TestRedisAffinityPaginationWithoutNetwork(t *testing.T) {
	const foreignCount = 1100
	offsets := []int64{}
	committed := ""
	rawJobs := make(map[string]string)
	for i := 0; i <= foreignCount+2; i++ {
		job := Job{ID: fmt.Sprint(i), Queue: "q", Status: StatusPending, TargetRegions: []string{"us"}}
		if i >= foreignCount {
			job.TargetRegions = []string{"sg"}
			job.TargetNodes = []string{"sg-1"}
			job.TargetTags = []string{"primary"}
		}
		if i == foreignCount {
			job.TargetNodes = []string{"sg-2"}
		}
		if i == foreignCount+1 {
			job.TargetTags = []string{"secondary"}
		}
		raw, _ := json.Marshal(job)
		rawJobs[job.ID] = string(raw)
	}
	st := newAtomicScriptedRedis(t, func(cmd redis.Cmder) error {
		switch cmd.Name() {
		case "set":
			cmd.(*redis.BoolCmd).SetVal(true)
		case "hget":
			cmd.(*redis.StringCmd).SetVal(`{"name":"q","concurrency":4}`)
		case "zrangebyscore":
			offset := cmd.Args()[5].(int64)
			offsets = append(offsets, offset)
			ids := []string{}
			for i := offset; i < offset+64 && i <= foreignCount+2; i++ {
				ids = append(ids, fmt.Sprint(i))
			}
			cmd.(*redis.StringSliceCmd).SetVal(ids)
		case "hmget":
			values := []any{}
			for _, id := range cmd.Args()[2:] {
				values = append(values, rawJobs[id.(string)])
			}
			cmd.(*redis.SliceCmd).SetVal(values)
		case "eval", "evalsha":
			cmd.(*redis.Cmd).SetVal(int64(1))
		default:
			t.Fatalf("unexpected command %s", cmd.Name())
		}
		return nil
	}, func(cmd redis.Cmder) {
		args := cmd.Args()
		numKeys := args[2].(int)
		committed = args[3+numKeys].(string)
		cmd.(*redis.Cmd).SetVal(int64(1))
	})
	st.SetNodeIdentity(NodeIdentity{NodeID: "sg-1", Region: "sg", Tags: []string{"primary"}})
	job, err := st.ClaimNext("q", time.Now(), nil)
	if err != nil || job == nil || job.ID != fmt.Sprint(foreignCount+2) || committed != job.ID || len(offsets) != 18 {
		t.Fatalf("job=%+v err=%v committed=%s pages=%d", job, err, committed, len(offsets))
	}
}

func TestRedisNodeRegistryContractWithoutNetwork(t *testing.T) {
	values := make(map[string]string)
	expiries := make(map[string]time.Duration)
	st := newAtomicScriptedRedis(t, func(cmd redis.Cmder) error {
		args := cmd.Args()
		switch cmd.Name() {
		case "set":
			key := args[1].(string)
			values[key] = string(args[2].([]byte))
			if args[3] != "ex" || args[4] != int64(30) {
				t.Fatalf("heartbeat TTL args=%v", args[3:])
			}
			expiries[key] = 30 * time.Second
			cmd.(*redis.StatusCmd).SetVal("OK")
		case "scan":
			keys := []string{}
			for key := range values {
				keys = append(keys, key)
			}
			cmd.(*redis.ScanCmd).SetVal(keys, 0)
		case "get":
			value, ok := values[args[1].(string)]
			if !ok {
				return redis.Nil
			}
			cmd.(*redis.StringCmd).SetVal(value)
		default:
			t.Fatalf("unexpected command %s", cmd.Name())
		}
		return nil
	}, func(redis.Cmder) { t.Fatal("unexpected pipeline") })
	now := time.Now()
	info := NodeInfo{NodeIdentity: NodeIdentity{NodeID: "sg-1", Region: "sg", Tags: []string{"primary"}}, StartedAt: now, LastSeenAt: now}
	if err := st.HeartbeatNode(context.Background(), info, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	nodes, err := st.ListNodes(context.Background())
	if err != nil || len(nodes) != 1 || nodes[0].NodeID != "sg-1" || nodes[0].Region != "sg" || len(expiries) != 1 {
		t.Fatalf("nodes=%+v err=%v", nodes, err)
	}
	for key := range values {
		delete(values, key)
	}
	nodes, err = st.ListNodes(context.Background())
	if err != nil || len(nodes) != 0 {
		t.Fatalf("expired list=%+v err=%v", nodes, err)
	}
}

func TestRedisScopedCronElectionWithoutNetwork(t *testing.T) {
	owners := make(map[string]string)
	create := func(owner string) *RedisStore {
		st := newAtomicScriptedRedis(t, func(cmd redis.Cmder) error {
			args := cmd.Args()
			if cmd.Name() != "evalsha" {
				t.Fatalf("unexpected command=%s", cmd.Name())
			}
			key, candidate := args[3].(string), args[4].(string)
			value := int64(0)
			if owners[key] == "" || owners[key] == candidate {
				owners[key] = candidate
				value = 1
			}
			cmd.(*redis.Cmd).SetVal(value)
			return nil
		}, func(redis.Cmder) { t.Fatal("unexpected pipeline") })
		st.nodeID = owner
		return st
	}
	a, b := create("a"), create("b")
	ctx := context.Background()
	if !a.AcquireTargetCron(ctx, "sg-cron", time.Minute) || b.AcquireTargetCron(ctx, "sg-cron", time.Minute) {
		t.Fatal("scoped election is not exclusive")
	}
	if !b.AcquireTargetCron(ctx, "us-cron", time.Minute) || !a.AcquireTargetCron(ctx, "sg-cron", time.Minute) {
		t.Fatal("scoped election is not independent or renewable")
	}
}

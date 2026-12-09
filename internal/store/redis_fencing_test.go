// Fencing tests exercise public store behavior with both isolated Redis and socket-free fault injection.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisExpiredClaimCannotMutateReplacement(t *testing.T) {
	for _, sameOwner := range []bool{false, true} {
		t.Run(fmt.Sprint(sameOwner), func(t *testing.T) {
			a, b, cleanup := newTestRedisPair(t)
			defer cleanup()
			if sameOwner {
				b.nodeID = a.nodeID
			}
			if _, err := a.Enqueue(&Job{Queue: "q", Handler: "work", PartitionKey: "p", UniqueKey: "u"}); err != nil {
				t.Fatal(err)
			}
			old, err := a.ClaimNext("q", time.Now(), nil)
			if err != nil || old == nil {
				t.Fatalf("old=%+v %v", old, err)
			}
			if err := a.rdb.PExpire(context.Background(), a.leaseKey(old.ID), time.Millisecond).Err(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(5 * time.Millisecond)
			if n := b.RecoverStaleRunningJobs(); n != 1 {
				t.Fatalf("recovered=%d", n)
			}
			next, err := b.ClaimNext("q", time.Now(), nil)
			if err != nil || next == nil || old.leaseToken == next.leaseToken {
				t.Fatalf("replacement=%+v err=%v", next, err)
			}
			for name, call := range map[string]func() error{
				"complete":        func() error { return a.CompleteClaim(old, StatusSucceeded, "stale", "", "", time.Time{}) },
				"interrupt":       func() error { return a.InterruptClaim(old) },
				"renew":           func() error { return a.RenewClaimLease(old, time.Minute) },
				"legacy-complete": func() error { return a.Complete(old.ID, StatusSucceeded, "stale", "", "", time.Time{}) },
			} {
				if err := call(); !errors.Is(err, ErrLeaseLost) {
					t.Fatalf("%s accepted stale execution: %v", name, err)
				}
			}
			got, ok := b.GetJob(next.ID)
			if !ok || got.Status != StatusRunning || got.Stdout != "" || got.Attempts != 2 {
				t.Fatalf("new job overwritten: %+v", got)
			}
			ctx := context.Background()
			if value := b.rdb.Get(ctx, b.leaseKey(next.ID)).Val(); value != b.leaseValue(next.leaseToken) {
				t.Fatalf("new lease damaged: %q", value)
			}
			if holder := b.rdb.HGet(ctx, b.partKey("q"), "p").Val(); holder != next.ID {
				t.Fatalf("partition damaged: %q", holder)
			}
			if err := b.CompleteClaim(next, StatusSucceeded, "fresh", "", "", time.Time{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRedisSameStoreReclaimKeepsExecutionIdentity(t *testing.T) {
	a, _, cleanup := newTestRedisPair(t)
	defer cleanup()
	if _, err := a.Enqueue(&Job{Queue: "q", Handler: "work"}); err != nil {
		t.Fatal(err)
	}
	old, err := a.ClaimNext("q", time.Now(), nil)
	if err != nil || old == nil {
		t.Fatalf("claim=%+v %v", old, err)
	}
	a.rdb.Del(context.Background(), a.leaseKey(old.ID))
	if n := a.RecoverStaleRunningJobs(); n != 1 {
		t.Fatalf("recovered=%d", n)
	}
	current, err := a.ClaimNext("q", time.Now(), nil)
	if err != nil || current == nil {
		t.Fatalf("claim=%+v %v", current, err)
	}
	if err := a.CompleteClaim(old, StatusDead, "stale", "", "", time.Time{}); !errors.Is(err, ErrLeaseLost) {
		t.Fatal(err)
	}
	if err := a.RenewClaimLease(current, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := a.CompleteClaim(current, StatusSucceeded, "fresh", "", "", time.Time{}); err != nil {
		t.Fatal(err)
	}
}

func TestRedisClaimScansPastHotPartition(t *testing.T) {
	a, b, cleanup := newTestRedisPair(t)
	defer cleanup()
	base := time.Now().Add(-time.Minute)
	if _, err := a.Enqueue(&Job{Queue: "q", Handler: "holder", PartitionKey: "hot", RunAt: base}); err != nil {
		t.Fatal(err)
	}
	holder, err := a.ClaimNext("q", time.Now(), nil)
	if err != nil || holder == nil {
		t.Fatalf("holder=%+v %v", holder, err)
	}
	for i := 0; i < 70; i++ {
		if _, err := a.Enqueue(&Job{Queue: "q", Handler: "blocked", PartitionKey: "hot", RunAt: base.Add(time.Duration(i+1) * time.Millisecond)}); err != nil {
			t.Fatal(err)
		}
	}
	free, err := a.Enqueue(&Job{Queue: "q", Handler: "free", PartitionKey: "cold", RunAt: base.Add(time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	got, err := b.ClaimNext("q", time.Now(), nil)
	if err != nil || got == nil || got.ID != free.ID {
		t.Fatalf("starved free partition: got=%+v err=%v", got, err)
	}
}

func TestRedisFencingRejectsAtAtomicCommitWithoutNetwork(t *testing.T) {
	for _, op := range []string{"complete", "interrupt", "renew"} {
		t.Run(op, func(t *testing.T) {
			raw := `{"id":"job","queue":"q","status":"running","partition_key":"p","attempts":2}`
			commitChecked := false
			st := newAtomicScriptedRedis(t, func(cmd redis.Cmder) error {
				switch cmd.Name() {
				case "set":
					cmd.(*redis.BoolCmd).SetVal(true)
				case "hget":
					cmd.(*redis.StringCmd).SetVal(raw)
				case "evalsha", "eval":
					// The fake database has a new token. The script must receive the old
					// execution's owner+token rather than whatever is currently in Redis.
					if strings.Contains(fmt.Sprint(cmd.Args()), "node:old") {
						commitChecked = true
						cmd.(*redis.Cmd).SetVal(int64(0))
					} else {
						cmd.(*redis.Cmd).SetVal(int64(1))
					}
				default:
					t.Fatalf("unexpected command %s", cmd.Name())
				}
				return nil
			}, func(cmd redis.Cmder) {
				if !strings.Contains(fmt.Sprint(cmd.Args()), "node:old") {
					t.Fatal("completion lost execution token")
				}
				commitChecked = true
				cmd.(*redis.Cmd).SetVal(int64(0))
			})
			claim := &Job{ID: "job", leaseToken: "old"}
			var err error
			switch op {
			case "complete":
				err = st.CompleteClaim(claim, StatusSucceeded, "old", "", "", time.Time{})
			case "interrupt":
				err = st.InterruptClaim(claim)
			case "renew":
				err = st.RenewClaimLease(claim, time.Minute)
			}
			if !errors.Is(err, ErrLeaseLost) || !commitChecked {
				t.Fatalf("err=%v checked=%v", err, commitChecked)
			}
		})
	}
}

// atomicScriptedHook substitutes only the database transport; production claim logic stays intact.
type atomicScriptedHook struct {
	process  func(redis.Cmder) error
	pipeline func(redis.Cmder)
}

func (h atomicScriptedHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h atomicScriptedHook) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error { return h.process(cmd) }
}
func (h atomicScriptedHook) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if cmd.Name() == "eval" {
				h.pipeline(cmd)
			}
		}
		return nil
	}
}
func newAtomicScriptedRedis(t *testing.T, process func(redis.Cmder) error, pipeline func(redis.Cmder)) *RedisStore {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: "unused:0", MaxRetries: -1})
	client.AddHook(atomicScriptedHook{process: process, pipeline: pipeline})
	t.Cleanup(func() { _ = client.Close() })
	return &RedisStore{rdb: client, prefix: "test", nodeID: "node", maxJobs: 100}
}

func TestRedisPagedClaimWithoutNetwork(t *testing.T) {
	for _, limit := range []bool{false, true} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			pages, offset, commits := 0, int64(0), 0
			rawJobs := map[string]string{}
			st := newAtomicScriptedRedis(t, func(cmd redis.Cmder) error {
				switch cmd.Name() {
				case "set":
					cmd.(*redis.BoolCmd).SetVal(true)
				case "hget":
					if cmd.Args()[1] != "test:queues" {
						return redis.Nil
					}
					cmd.(*redis.StringCmd).SetVal(`{"name":"q","concurrency":4}`)
				case "zrangebyscore":
					args := cmd.Args()
					if args[5] != offset || args[6] != int64(64) {
						t.Fatalf("wrong page args: %v", args)
					}
					pages++
					ids := []string{}
					for i := 0; i < 64; i++ {
						idx := int(offset) + i
						if !limit && idx > 70 {
							break
						}
						id := fmt.Sprint(idx)
						partition := "hot"
						if idx == 70 && !limit {
							partition = "free"
						}
						raw, _ := json.Marshal(&Job{ID: id, Queue: "q", Status: StatusPending, PartitionKey: partition})
						rawJobs[id] = string(raw)
						ids = append(ids, id)
					}
					offset += int64(len(ids))
					cmd.(*redis.StringSliceCmd).SetVal(ids)
				case "hmget":
					values := []any{}
					for _, id := range cmd.Args()[2:] {
						values = append(values, rawJobs[id.(string)])
					}
					cmd.(*redis.SliceCmd).SetVal(values)
				case "evalsha", "eval":
					cmd.(*redis.Cmd).SetVal(int64(1))
				default:
					t.Fatalf("unexpected command %s", cmd.Name())
				}
				return nil
			}, func(cmd redis.Cmder) {
				commits++
				cmd.(*redis.Cmd).SetVal(int64(1))
			})
			job, err := st.ClaimNext("q", time.Now(), map[string]bool{"hot": true})
			if err != nil {
				t.Fatal(err)
			}
			if limit {
				if job != nil || pages != 16 || commits != 0 {
					t.Fatalf("scan budget: %+v pages=%d commits=%d", job, pages, commits)
				}
			} else if job == nil || job.ID != "70" || pages != 2 || commits != 1 {
				t.Fatalf("job=%+v pages=%d commits=%d", job, pages, commits)
			}
		})
	}
}

func TestLeaseTokenNeverAppearsInJobJSON(t *testing.T) {
	raw, err := json.Marshal(&Job{ID: "job", leaseToken: "secret-capability"})
	if err != nil || strings.Contains(string(raw), "secret-capability") || strings.Contains(string(raw), "lease") {
		t.Fatalf("private lease leaked: %s %v", raw, err)
	}
}

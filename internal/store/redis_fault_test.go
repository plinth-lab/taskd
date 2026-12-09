// Redis fault tests start an isolated local server and inject command failures at the client boundary.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

var testRedisAddr string

func TestMain(m *testing.M) {
	os.Exit(runRedisTests(m))
}
func runRedisTests(m *testing.M) int {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, "Redis socket integration unavailable:", err)
		return m.Run()
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	testRedisAddr = net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	cmd := exec.Command("redis-server", "--bind", "127.0.0.1", "--port", strconv.Itoa(port), "--save", "", "--appendonly", "no")
	if err = cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "isolated redis-server:", err)
		return 1
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	client := redis.NewClient(&redis.Options{Addr: testRedisAddr})
	defer client.Close()
	deadline := time.Now().Add(5 * time.Second)
	for client.Ping(context.Background()).Err() != nil {
		if time.Now().After(deadline) {
			fmt.Fprintln(os.Stderr, "isolated Redis did not become ready")
			return 1
		}
		time.Sleep(10 * time.Millisecond)
	}
	return m.Run()
}

type redisFaultHook struct {
	enabled  atomic.Bool
	command  string
	pipeline bool
}

func (h *redisFaultHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *redisFaultHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h.enabled.Load() && cmd.Name() == h.command {
			return errDiskFault
		}
		return next(ctx, cmd)
	}
}
func (h *redisFaultHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if h.enabled.Load() && h.pipeline {
			return errDiskFault
		}
		return next(ctx, cmds)
	}
}

func TestRedisLockFailuresNeverEnterCriticalSection(t *testing.T) {
	a, _, cleanup := newTestRedisPair(t)
	defer cleanup()
	ctx := context.Background()
	if err := a.rdb.Set(ctx, a.k("lock:blocked"), "peer", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	entered := false
	if err := a.withDistributedLock(cancelled, "blocked", func() { entered = true }); err == nil || entered {
		t.Fatalf("lock error=%v entered=%v", err, entered)
	}
	hook := &redisFaultHook{command: "set"}
	a.rdb.AddHook(hook)
	hook.enabled.Store(true)
	if err := a.withDistributedLock(ctx, "free", func() { entered = true }); !errors.Is(err, errDiskFault) || entered {
		t.Fatalf("connection failure entered lock: %v", err)
	}
}

func TestRedisRecoveryReadFailurePreservesIndex(t *testing.T) {
	a, _, cleanup := newTestRedisPair(t)
	defer cleanup()
	job, err := a.Enqueue(&Job{Queue: "q", Handler: "work"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.ClaimNext("q", time.Now(), nil); err != nil {
		t.Fatal(err)
	}
	if err = a.rdb.Del(context.Background(), a.leaseKey(job.ID)).Err(); err != nil {
		t.Fatal(err)
	}
	hook := &redisFaultHook{command: "hget"}
	a.rdb.AddHook(hook)
	hook.enabled.Store(true)
	if n := a.RecoverStaleRunningJobs(); n != 0 {
		t.Fatalf("recovered on connection error=%d", n)
	}
	if !a.rdb.SIsMember(context.Background(), a.runningKey(), job.ID).Val() {
		t.Fatal("connection failure deleted recovery index")
	}
	hook.enabled.Store(false)
	if n := a.RecoverStaleRunningJobs(); n != 1 {
		t.Fatalf("recovery after reconnect=%d", n)
	}
	if err = a.rdb.SAdd(context.Background(), a.runningKey(), "missing").Err(); err != nil {
		t.Fatal(err)
	}
	a.RecoverStaleRunningJobs()
	if a.rdb.SIsMember(context.Background(), a.runningKey(), "missing").Val() {
		t.Fatal("redis.Nil did not clean missing record")
	}
}

func TestRedisWriteErrorsPropagateAndClaimsStayPending(t *testing.T) {
	a, _, cleanup := newTestRedisPair(t)
	defer cleanup()
	if err := a.EnsureQueue(QueueConfig{Name: "q"}); err != nil {
		t.Fatal(err)
	}
	hook := &redisFaultHook{pipeline: true}
	a.rdb.AddHook(hook)
	hook.enabled.Store(true)
	if job, err := a.Enqueue(&Job{Queue: "q", Handler: "failed"}); job != nil || !errors.Is(err, errDiskFault) {
		t.Fatalf("enqueue=%+v %v", job, err)
	}
	hook.enabled.Store(false)
	job, err := a.Enqueue(&Job{Queue: "q", Handler: "work"})
	if err != nil {
		t.Fatal(err)
	}
	hook.enabled.Store(true)
	if claimed, err := a.ClaimNext("q", time.Now(), nil); claimed != nil || !errors.Is(err, errDiskFault) {
		t.Fatalf("claim=%+v %v", claimed, err)
	}
	hook.enabled.Store(false)
	if got, _ := a.GetJob(job.ID); got.Status != StatusPending {
		t.Fatalf("failed claim changed job=%+v", got)
	}
	if _, err = a.ClaimNext("q", time.Now(), nil); err != nil {
		t.Fatal(err)
	}
	if err = a.Interrupt(job.ID); err != nil {
		t.Fatal(err)
	}
	got, _ := a.GetJob(job.ID)
	if got.Status != StatusPending || got.Attempts != 0 {
		t.Fatalf("interrupt=%+v", got)
	}
}

// scriptedRedisHook supplies protocol-level responses without a socket. It leaves all
// store locking/recovery logic intact and records any destructive commands after faults.
type scriptedRedisHook struct {
	process func(redis.Cmder) error
}

func (h scriptedRedisHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h scriptedRedisHook) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error { return h.process(cmd) }
}
func (h scriptedRedisHook) ProcessPipelineHook(_ redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(_ context.Context, _ []redis.Cmder) error { return errDiskFault }
}
func newScriptedRedis(t *testing.T, process func(redis.Cmder) error) *RedisStore {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: "unused:0", MaxRetries: -1})
	client.AddHook(scriptedRedisHook{process: process})
	t.Cleanup(func() { _ = client.Close() })
	return &RedisStore{rdb: client, prefix: "test", nodeID: "node", maxJobs: 100}
}

func TestRedisLockErrorsWithoutNetwork(t *testing.T) {
	for _, connectionError := range []bool{false, true} {
		t.Run(strconv.FormatBool(connectionError), func(t *testing.T) {
			st := newScriptedRedis(t, func(cmd redis.Cmder) error {
				if connectionError {
					return errDiskFault
				}
				cmd.(*redis.BoolCmd).SetVal(false)
				return nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			entered := false
			err := st.withDistributedLock(ctx, "busy", func() { entered = true })
			if err == nil || entered {
				t.Fatalf("lock error=%v entered=%v", err, entered)
			}
			if job, err := st.Enqueue(&Job{Queue: "q", Handler: "work"}); job != nil || err == nil {
				t.Fatalf("enqueue under failed lock=%+v %v", job, err)
			}
		})
	}
}

func TestRedisRecoveryDistinguishesMissingFromConnectionError(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(strconv.FormatBool(missing), func(t *testing.T) {
			removed := 0
			st := newScriptedRedis(t, func(cmd redis.Cmder) error {
				switch cmd.Name() {
				case "smembers":
					cmd.(*redis.StringSliceCmd).SetVal([]string{"orphan"})
				case "set":
					cmd.(*redis.BoolCmd).SetVal(true)
				case "exists":
					cmd.(*redis.IntCmd).SetVal(0)
				case "hget":
					if missing {
						return redis.Nil
					}
					return errDiskFault
				case "srem":
					removed++
					cmd.(*redis.IntCmd).SetVal(1)
				case "evalsha", "eval":
					cmd.(*redis.Cmd).SetVal(int64(1))
				default:
					t.Fatalf("unexpected command %s", cmd.Name())
				}
				return nil
			})
			if count := st.RecoverStaleRunningJobs(); count != 0 {
				t.Fatalf("unexpected recovery count %d", count)
			}
			if missing && removed != 1 || !missing && removed != 0 {
				t.Fatalf("missing=%v destructive removals=%d", missing, removed)
			}
		})
	}
}

func TestRedisEnqueuePipelineErrorWithoutNetwork(t *testing.T) {
	st := newScriptedRedis(t, func(cmd redis.Cmder) error {
		switch cmd.Name() {
		case "set":
			cmd.(*redis.BoolCmd).SetVal(true)
		case "hget":
			cmd.(*redis.StringCmd).SetVal(`{"name":"q","concurrency":1,"timeout_sec":300}`)
		case "incr":
			cmd.(*redis.IntCmd).SetVal(1)
		case "evalsha", "eval":
			cmd.(*redis.Cmd).SetVal(int64(1))
		default:
			t.Fatalf("unexpected command %s", cmd.Name())
		}
		return nil
	})
	if job, err := st.Enqueue(&Job{Queue: "q", Handler: "work"}); job != nil || !errors.Is(err, errDiskFault) {
		t.Fatalf("enqueue=%+v err=%v", job, err)
	}
}

func TestRedisMutationPipelineFailuresWithoutNetwork(t *testing.T) {
	for _, method := range []string{"claim", "complete", "interrupt", "retry"} {
		t.Run(method, func(t *testing.T) {
			status := StatusPending
			if method == "complete" || method == "interrupt" {
				status = StatusRunning
			}
			raw, err := json.Marshal(&Job{ID: "job", Queue: "q", Handler: "work", Status: status, Attempts: 1})
			if err != nil {
				t.Fatal(err)
			}
			st := newScriptedRedis(t, func(cmd redis.Cmder) error {
				switch cmd.Name() {
				case "set":
					cmd.(*redis.BoolCmd).SetVal(true)
				case "hget":
					value := string(raw)
					if cmd.Args()[1] == "test:queues" {
						value = `{"name":"q","concurrency":1,"timeout_sec":300}`
					}
					cmd.(*redis.StringCmd).SetVal(value)
				case "get":
					cmd.(*redis.StringCmd).SetVal("node")
				case "zrangebyscore":
					cmd.(*redis.StringSliceCmd).SetVal([]string{"job"})
				case "hmget":
					cmd.(*redis.SliceCmd).SetVal([]any{string(raw)})
				case "evalsha", "eval":
					cmd.(*redis.Cmd).SetVal(int64(1))
				default:
					t.Fatalf("unexpected command %s", cmd.Name())
				}
				return nil
			})
			st.claims.Store("job", "execution-token")
			switch method {
			case "claim":
				var job *Job
				job, err = st.ClaimNext("q", time.Now(), nil)
				if job != nil {
					t.Fatalf("failed claim returned %+v", job)
				}
			case "complete":
				err = st.Complete("job", StatusSucceeded, "ok", "", "", time.Time{})
			case "interrupt":
				err = st.Interrupt("job")
			case "retry":
				var job *Job
				job, err = st.RetryNow("job")
				if job != nil {
					t.Fatalf("failed retry returned %+v", job)
				}
			}
			if !errors.Is(err, errDiskFault) {
				t.Fatalf("lost pipeline failure: %v", err)
			}
		})
	}
}

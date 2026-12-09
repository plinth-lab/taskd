// Placement tests cover scheduling, real child processes and bounded heartbeat lifecycle.
package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/plinth-lab/taskd/internal/store"
)

func TestChildEnvironmentForShellAndPHP(t *testing.T) {
	t.Setenv("TASKD_TEST_INHERITED", "inherited")
	t.Setenv("APP_ENV", "old")
	t.Setenv("TASKD_REGION", "wrong")
	dir := t.TempDir()
	fakePHP := filepath.Join(dir, "php")
	script := "#!/bin/sh\nprintf '%s|%s|%s|%s' \"$TASKD_TEST_INHERITED\" \"$APP_ENV\" \"$TASKD_REGION\" \"$TASKD_NODE_ID\"\n"
	if err := os.WriteFile(fakePHP, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	st, _ := store.NewFileStore("", 100)
	cfg := Config{PHPBin: fakePHP, Region: "sg", NodeID: "sg-1", Tags: []string{"primary"}, PHPEnv: map[string]string{"APP_ENV": "prod_sg", "TASKD_REGION": "spoof", "TASKD_NODE_ID": "spoof"}}
	eng := New(st, cfg, nil)
	cfg.PHPEnv["APP_ENV"] = "mutated"
	cfg.Tags[0] = "mutated"
	if eng.Identity().Tags[0] != "primary" {
		t.Fatal("config alias escaped")
	}
	for _, executor := range []string{"shell", "php-cli"} {
		t.Run(executor, func(t *testing.T) {
			job := &store.Job{Executor: executor, Handler: `printf '%s|%s|%s|%s' "$TASKD_TEST_INHERITED" "$APP_ENV" "$TASKD_REGION" "$TASKD_NODE_ID"`}
			result := eng.executor.Execute(context.Background(), job)
			if result.Err != nil || result.Stdout != "inherited|prod_sg|sg|sg-1" {
				t.Fatalf("result=%+v", result)
			}
		})
	}
	if os.Getenv("APP_ENV") != "old" {
		t.Fatal("parent environment modified")
	}
}

func TestDefaultNodeIDIsHostname(t *testing.T) {
	st, _ := store.NewFileStore("", 10)
	eng := New(st, Config{}, nil)
	host, _ := os.Hostname()
	if eng.NodeID() != host || st.NodeIdentity().NodeID != host {
		t.Fatalf("node=%s host=%s", eng.NodeID(), host)
	}
}

type affinityClusterStore struct {
	*store.FileStore
	targetCalls  int
	targetLeader bool
}

func (s *affinityClusterStore) NodeID() string                                        { return "private-lease-id" }
func (s *affinityClusterStore) AcquireCronLeader(context.Context, time.Duration) bool { return false }
func (s *affinityClusterStore) RenewJobLease(string, time.Duration) error             { return nil }
func (s *affinityClusterStore) RecoverStaleRunningJobs() int                          { return 0 }
func (s *affinityClusterStore) AcquireTargetCron(context.Context, string, time.Duration) bool {
	s.targetCalls++
	return s.targetLeader
}

func TestCronAffinityBypassesForeignGlobalLeaderAndPropagates(t *testing.T) {
	fs, _ := store.NewFileStore("", 100)
	st := &affinityClusterStore{FileStore: fs, targetLeader: true}
	eng := New(st, Config{Region: "sg", NodeID: "sg-1", Tags: []string{"primary"}}, nil)
	base := store.CronSpec{ID: "local", Expr: "* * * * *", Queue: "q", Handler: "work", Enabled: true, TargetRegions: []string{"sg"}, TargetNodes: []string{"sg-1"}, TargetTags: []string{"primary"}}
	global := base
	global.ID, global.TargetRegions, global.TargetNodes, global.TargetTags = "global", nil, nil, nil
	foreign := base
	foreign.ID, foreign.TargetRegions = "foreign", []string{"us"}
	for _, spec := range []store.CronSpec{base, global, foreign} {
		if err := st.UpsertCron(spec); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().Truncate(time.Minute)
	eng.tickCrons(now)
	jobs := st.ListJobs("q", "", 100)
	if len(jobs) != 1 || !reflect.DeepEqual(jobs[0].Affinity(), base.Affinity()) {
		t.Fatalf("jobs=%+v", jobs)
	}
	if st.targetCalls != 1 {
		t.Fatalf("foreign nodes attempted scoped election: %d", st.targetCalls)
	}
	eng.mu.Lock()
	eng.isCronLeader = true
	eng.mu.Unlock()
	st.targetLeader = false
	eng.tickCrons(now.Add(time.Minute))
	jobs = st.ListJobs("q", "", 100)
	if len(jobs) != 2 || jobs[0].UniqueKey != "cron:global:"+formatMinute(now.Add(time.Minute)) {
		t.Fatalf("leader jobs=%+v", jobs)
	}
}

func formatMinute(now time.Time) string { return fmt.Sprint(now.Unix() / 60) }

type heartbeatStore struct {
	*store.FileStore
	mu           sync.Mutex
	observations []store.NodeInfo
	fail         bool
}

func (s *heartbeatStore) HeartbeatNode(ctx context.Context, info store.NodeInfo, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ttl != 30*time.Second {
		return errors.New("unexpected TTL")
	}
	s.observations = append(s.observations, info)
	if s.fail {
		return errors.New("offline")
	}
	return nil
}
func (s *heartbeatStore) ListNodes(context.Context) ([]store.NodeInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]store.NodeInfo{}, s.observations...), nil
}
func TestHeartbeatLifecycleAndOfflineStart(t *testing.T) {
	for _, offline := range []bool{false, true} {
		fs, _ := store.NewFileStore("", 10)
		st := &heartbeatStore{FileStore: fs, fail: offline}
		eng := New(st, Config{Region: "sg", NodeID: "sg-1"}, nil)
		eng.Start(context.Background())
		nodes, err := eng.Nodes(context.Background())
		eng.Stop()
		if err != nil || len(nodes) != 1 || nodes[0].NodeID != "sg-1" || nodes[0].StartedAt.IsZero() || nodes[0].LastSeenAt.Before(nodes[0].StartedAt) {
			t.Fatalf("nodes=%+v err=%v", nodes, err)
		}
	}
}

func TestCronLeaderFailoverWithinTargetTickMinute(t *testing.T) {
	fs, _ := store.NewFileStore("", 100)
	st := &affinityClusterStore{FileStore: fs, targetLeader: true}
	eng := New(st, Config{Region: "sg", NodeID: "sg-1"}, nil)
	for _, spec := range []store.CronSpec{
		{ID: "global", Expr: "* * * * *", Queue: "q", Handler: "global", Enabled: true},
		{ID: "target", Expr: "* * * * *", Queue: "q", Handler: "target", Enabled: true, TargetRegions: []string{"sg"}},
	} {
		if err := st.UpsertCron(spec); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().Truncate(time.Minute)
	eng.scheduleCronTick(now)
	if jobs := st.ListJobs("q", "", 100); len(jobs) != 1 || jobs[0].Handler != "target" {
		t.Fatalf("nonleader jobs=%+v", jobs)
	}
	eng.mu.Lock()
	eng.isCronLeader = true
	eng.mu.Unlock()
	eng.scheduleCronTick(now.Add(time.Second))
	jobs := st.ListJobs("q", "", 100)
	if len(jobs) != 2 || jobs[0].Handler != "global" || st.targetCalls != 1 {
		t.Fatalf("failover jobs=%+v targetCalls=%d", jobs, st.targetCalls)
	}
	eng.scheduleCronTick(now.Add(2 * time.Second))
	if jobs := st.ListJobs("q", "", 100); len(jobs) != 2 {
		t.Fatalf("same minute re-dispatched: %+v", jobs)
	}
}

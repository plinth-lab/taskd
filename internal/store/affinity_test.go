// Affinity behavior is exercised through public matching and real store operations.
package store

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestNodeMatchesTarget(t *testing.T) {
	node := NodeIdentity{NodeID: "sg-1", Region: "sg", Tags: []string{"primary", "batch"}}
	for _, tc := range []struct {
		name   string
		target TargetAffinity
		want   bool
	}{
		{"legacy", TargetAffinity{}, true},
		{"region OR", TargetAffinity{TargetRegions: []string{"us", "sg"}}, true},
		{"wrong region", TargetAffinity{TargetRegions: []string{"us"}}, false},
		{"node OR", TargetAffinity{TargetNodes: []string{"us-1", "sg-1"}}, true},
		{"wrong node", TargetAffinity{TargetNodes: []string{"sg-2"}}, false},
		{"tag OR", TargetAffinity{TargetTags: []string{"secondary", "batch"}}, true},
		{"wrong tag", TargetAffinity{TargetTags: []string{"secondary"}}, false},
		{"AND pass", TargetAffinity{[]string{"sg"}, []string{"sg-1"}, []string{"primary"}}, true},
		{"AND fail", TargetAffinity{[]string{"us"}, []string{"sg-1"}, []string{"primary"}}, false},
		{"case sensitive", TargetAffinity{TargetRegions: []string{"SG"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := NodeMatchesTarget(node, tc.target); got != tc.want {
				t.Fatalf("match=%v want %v", got, tc.want)
			}
		})
	}
	if NodeMatchesTarget(NodeIdentity{}, TargetAffinity{TargetTags: []string{"primary"}}) {
		t.Fatal("tagless node matched restricted target")
	}
}

func TestAffinityJSONCompatibility(t *testing.T) {
	for _, value := range []any{Job{}, CronSpec{}} {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal(raw, &fields); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"target_regions", "target_nodes", "target_tags"} {
			if _, exists := fields[key]; exists {
				t.Fatalf("legacy JSON gained %s", key)
			}
		}
	}
}

func TestFileAffinityPersistsAndSkipsForeignJobs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	st, err := NewFileStore(path, 100)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := st.Enqueue(&Job{Queue: "q", Handler: "foreign", TargetRegions: []string{"us"}})
	if err != nil {
		t.Fatal(err)
	}
	target := &Job{Queue: "q", Handler: "local", TargetRegions: []string{"sg"}, TargetNodes: []string{"sg-1"}, TargetTags: []string{"primary"}}
	local, err := st.Enqueue(target)
	if err != nil {
		t.Fatal(err)
	}
	target.TargetRegions[0] = "mutated"
	local.TargetNodes[0] = "mutated"
	spec := CronSpec{ID: "cron", TargetRegions: []string{"sg"}, TargetNodes: []string{"sg-1"}, TargetTags: []string{"primary"}}
	if err := st.UpsertCron(spec); err != nil {
		t.Fatal(err)
	}
	spec.TargetTags[0] = "mutated"
	st, err = NewFileStore(path, 100)
	if err != nil {
		t.Fatal(err)
	}
	st.SetNodeIdentity(NodeIdentity{NodeID: "sg-1", Region: "sg", Tags: []string{"primary"}})
	job, err := st.ClaimNext("q", time.Now(), nil)
	if err != nil || job == nil || job.ID != local.ID {
		t.Fatalf("claim=%+v err=%v", job, err)
	}
	job.TargetRegions[0] = "mutated"
	saved, _ := st.GetJob(job.ID)
	if saved.TargetRegions[0] != "sg" {
		t.Fatal("claim mutated persisted target")
	}
	peer, _ := st.GetJob(foreign.ID)
	if peer.Status != StatusPending || peer.Attempts != 0 {
		t.Fatal("foreign job consumed")
	}
	cron, _ := st.GetCron("cron")
	if cron.TargetTags[0] != "primary" {
		t.Fatalf("cron=%+v", cron)
	}
	cron.TargetTags[0] = "mutated"
	listed := st.ListCrons()
	if listed[0].TargetTags[0] != "primary" {
		t.Fatal("cron alias escaped")
	}
	st.SetNodeIdentity(NodeIdentity{NodeID: "us-1", Region: "us"})
	job, err = st.ClaimNext("q", time.Now(), nil)
	if err != nil || job == nil || job.ID != foreign.ID {
		t.Fatalf("peer claim=%+v err=%v", job, err)
	}
}

func TestNodeIdentityConcurrentSnapshots(t *testing.T) {
	var state nodeState
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				input := NodeIdentity{NodeID: "sg-1", Region: "sg", Tags: []string{"primary"}}
				state.SetNodeIdentity(input)
				input.Tags[0] = "mutated"
				got := state.NodeIdentity()
				if !reflect.DeepEqual(got.Tags, []string{"primary"}) {
					t.Errorf("identity=%+v", got)
				}
				got.Tags[0] = "detached"
			}
		}()
	}
	wg.Wait()
}

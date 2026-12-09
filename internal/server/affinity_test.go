// API contract tests cover optional affinity fields and authenticated node observations.
package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/plinth-lab/taskd/internal/engine"
	"github.com/plinth-lab/taskd/internal/store"
)

func TestAffinityAPIAndNodeObservation(t *testing.T) {
	st, err := store.NewFileStore("", 100)
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(st, engine.Config{Region: "sg", NodeID: "sg-1", Tags: []string{"primary"}}, nil)
	handler := New(st, eng, "secret", "file").Handler()
	request := func(method, path, body, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("X-Taskd-Token", token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	for _, token := range []string{"", "wrong"} {
		if rec := request("GET", "/api/nodes", "", token); rec.Code != http.StatusUnauthorized {
			t.Fatalf("nodes auth=%d", rec.Code)
		}
	}
	if rec := request("POST", "/api/nodes", "", "secret"); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("nodes method=%d", rec.Code)
	}
	rec := request("GET", "/api/nodes", "", "secret")
	var nodes struct {
		OK    bool             `json:"ok"`
		Nodes []store.NodeInfo `json:"nodes"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &nodes); err != nil {
		t.Fatal(err)
	}
	if rec.Code != 200 || !nodes.OK || len(nodes.Nodes) != 1 || nodes.Nodes[0].NodeID != "sg-1" || nodes.Nodes[0].StartedAt.IsZero() || nodes.Nodes[0].LastSeenAt.IsZero() {
		t.Fatalf("nodes=%s", rec.Body)
	}
	rec = request("GET", "/api/health", "", "")
	var health map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &health); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"ok", "driver", "node_id", "is_cron_leader", "time", "region", "tags"} {
		if _, exists := health[key]; !exists {
			t.Fatalf("health missing %s", key)
		}
	}
	if health["region"] != "sg" || health["node_id"] != "sg-1" {
		t.Fatalf("health=%v", health)
	}
	rec = request("POST", "/api/jobs", `{"queue":"q","handler":"work","target_regions":["sg"],"target_nodes":["sg-1"],"target_tags":["primary"]}`, "secret")
	var enqueued struct {
		Job store.Job `json:"job"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &enqueued); err != nil {
		t.Fatal(err)
	}
	want := store.TargetAffinity{TargetRegions: []string{"sg"}, TargetNodes: []string{"sg-1"}, TargetTags: []string{"primary"}}
	if rec.Code != 200 || !reflect.DeepEqual(enqueued.Job.Affinity(), want) {
		t.Fatalf("job=%s", rec.Body)
	}
	rec = request("POST", "/api/crons", `{"id":"local","expr":"* * * * *","handler":"work","target_regions":["sg"],"target_nodes":["sg-1"],"target_tags":["primary"]}`, "secret")
	spec, ok := st.GetCron("local")
	if rec.Code != 200 || !ok || !reflect.DeepEqual(spec.Affinity(), want) {
		t.Fatalf("cron=%s", rec.Body)
	}
}

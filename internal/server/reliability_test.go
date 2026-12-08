// API contract tests verify legacy success payloads and real persistence failures over HTTP handlers.
package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/plinth-lab/taskd/internal/engine"
	"github.com/plinth-lab/taskd/internal/store"
)

func TestListenPolicyLegacyAndStrict(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:8090", ":8090", "[::]:8090", "example.com:8090"} {
		warning, err := ListenPolicy(addr, "", false)
		if err != nil || !strings.Contains(warning, "SECURITY WARNING") {
			t.Fatalf("legacy=%q %v", warning, err)
		}
		if _, err := ListenPolicy(addr, "", true); err == nil {
			t.Fatalf("strict accepted %s", addr)
		}
		for _, strict := range []bool{false, true} {
			if warning, err := ListenPolicy(addr, "secret", strict); err != nil || warning != "" {
				t.Fatalf("authenticated=%q %v", warning, err)
			}
		}
	}
	if warning, err := ListenPolicy("127.0.0.1:8090", "", true); err != nil || warning != "" {
		t.Fatalf("loopback=%q %v", warning, err)
	}
	if _, err := ListenPolicy("invalid", "", false); err == nil {
		t.Fatal("invalid address accepted")
	}
}

func TestEnqueueSuccessAndFailureHTTPContract(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, "state.json")
	st, err := store.NewFileStore(state, 100)
	if err != nil {
		t.Fatal(err)
	}
	handler := New(st, engine.New(st, engine.Config{}, nil), "", "file").Handler()
	request := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest("POST", "/api/jobs", strings.NewReader(body)))
		return rec
	}
	var id string
	for _, duplicate := range []bool{false, true} {
		rec := request(`{"handler":"test","unique_key":"same"}`)
		var payload struct {
			Ok        bool           `json:"ok"`
			Duplicate bool           `json:"duplicate"`
			Job       map[string]any `json:"job"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		if rec.Code != 200 || !payload.Ok || payload.Duplicate != duplicate {
			t.Fatalf("response=%d %s", rec.Code, rec.Body)
		}
		for _, key := range []string{"id", "queue", "executor", "handler", "status", "attempts", "max_retries", "run_at", "created_at"} {
			if _, ok := payload.Job[key]; !ok {
				t.Fatalf("missing job field %s", key)
			}
		}
		if duplicate && payload.Job["id"] != id {
			t.Fatal("dedup changed job ID")
		}
		id = payload.Job["id"].(string)
	}
	// Replace the destination with a directory: atomic rename must fail even as root.
	if err := os.Remove(state); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(state, 0700); err != nil {
		t.Fatal(err)
	}
	rec := request(`{"handler":"must-fail"}`)
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if rec.Code != 503 || payload["ok"] != false || payload["error"] == "" {
		t.Fatalf("write failure=%d %s", rec.Code, rec.Body)
	}
	if len(st.ListJobs("", "", 100)) != 1 {
		t.Fatal("failed enqueue remained in memory")
	}
}

type limitStore struct {
	store.Store
	observed int
}

func (s *limitStore) ListJobs(q string, status store.JobStatus, limit int) []*store.Job {
	s.observed = limit
	return []*store.Job{}
}
func TestHTTPJobLimitIsBounded(t *testing.T) {
	st, _ := store.NewFileStore("", 100)
	recorder := &limitStore{Store: st}
	handler := New(recorder, nil, "", "file").Handler()
	for _, limit := range []string{"5001", "9223372036854775807", "999999999999999999999999999999999999"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/jobs?limit="+limit, nil))
		if rec.Code != 200 || recorder.observed != 5000 {
			t.Fatalf("limit=%s observed=%d", limit, recorder.observed)
		}
	}
}

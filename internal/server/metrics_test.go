package server

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/plinth-lab/taskd/internal/engine"
	"github.com/plinth-lab/taskd/internal/store"
)

func TestMetricsEndpointExposesPrometheusFormat(t *testing.T) {
	st, err := store.NewFileStore(filepath.Join(t.TempDir(), "state.json"), 100)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()
	if err := st.EnsureQueue(store.QueueConfig{Name: "exports", Concurrency: 4}); err != nil {
		t.Fatalf("ensure queue: %v", err)
	}
	if _, err := st.Enqueue(&store.Job{Queue: "exports", Executor: "shell", Handler: "echo ok"}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	eng := engine.New(st, engine.Config{NodeID: "sg-node-1", Region: "sg"}, nil)
	srv := New(st, eng, "metrics-token", "file")
	handler := srv.Handler()

	unauth := httptest.NewRecorder()
	handler.ServeHTTP(unauth, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if unauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", unauth.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("X-Taskd-Token", "metrics-token")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`taskd_up{node_id="sg-node-1",region="sg",driver="file"} 1`,
		`taskd_queue_concurrency{queue="exports"} 4`,
		`taskd_queue_jobs{queue="exports",status="pending"} 1`,
		`taskd_crons_total 0`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, body)
		}
	}
}

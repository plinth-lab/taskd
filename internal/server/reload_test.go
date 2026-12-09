package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/plinth-lab/taskd/internal/engine"
	"github.com/plinth-lab/taskd/internal/store"
)

func TestSchedulesReloadEndpoint(t *testing.T) {
	st, err := store.NewFileStore(filepath.Join(t.TempDir(), "state.json"), 100)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	eng := engine.New(st, engine.Config{}, nil)
	srv := New(st, eng, "secret-token", "file")

	// Unconfigured reloader returns 501
	req := httptest.NewRequest(http.MethodPost, "/api/schedules/reload", nil)
	req.Header.Set("X-Taskd-Token", "secret-token")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("expected 501 when reloader unset, got %d", rec.Code)
	}

	// Missing token returns 401
	req = httptest.NewRequest(http.MethodPost, "/api/schedules/reload", nil)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// Non-POST returns 405
	req = httptest.NewRequest(http.MethodGet, "/api/schedules/reload", nil)
	req.Header.Set("X-Taskd-Token", "secret-token")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on GET, got %d", rec.Code)
	}

	// Success reload returns 200 with counts
	srv.SetScheduleReloader(func() (int, int, error) {
		return 3, 7, nil
	})
	req = httptest.NewRequest(http.MethodPost, "/api/schedules/reload", nil)
	req.Header.Set("X-Taskd-Token", "secret-token")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on reload, got %d: %s", rec.Code, rec.Body.String())
	}
	var body struct {
		OK     bool `json:"ok"`
		Queues int  `json:"queues"`
		Crons  int  `json:"crons"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !body.OK || body.Queues != 3 || body.Crons != 7 {
		t.Fatalf("unexpected reload payload: %+v", body)
	}

	// Failing reloader returns 500
	srv.SetScheduleReloader(func() (int, int, error) {
		return 0, 0, errors.New("boom")
	})
	req = httptest.NewRequest(http.MethodPost, "/api/schedules/reload", nil)
	req.Header.Set("X-Taskd-Token", "secret-token")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on reload error, got %d", rec.Code)
	}
}

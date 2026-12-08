package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/plinth-lab/taskd/internal/store"
)

func TestValidateListenAddress(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:8090", "localhost:8090", "[::1]:8090"} {
		if err := ValidateListenAddress(addr, ""); err != nil {
			t.Errorf("loopback %s: %v", addr, err)
		}
	}
	for _, addr := range []string{":8090", "0.0.0.0:8090", "[::]:8090", "192.168.1.10:8090", "example.com:8090"} {
		for _, token := range []string{"", " \t"} {
			if err := ValidateListenAddress(addr, token); err == nil {
				t.Errorf("accepted unauthenticated listener %s", addr)
			}
		}
		if err := ValidateListenAddress(addr, "secret"); err != nil {
			t.Errorf("authenticated listener %s: %v", addr, err)
		}
	}
	if err := ValidateListenAddress("invalid", "secret"); err == nil {
		t.Error("accepted invalid listen address")
	}
}

func TestAPIAuthenticationAndDashboard(t *testing.T) {
	st, err := store.NewFileStore("", 100)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	handler := New(st, nil, "secret", "file").Handler()
	for _, path := range []string{"/api/queues", "/api/jobs", "/api/crons"} {
		for _, token := range []string{"", "wrong", "secret"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("X-Taskd-Token", token)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			want := http.StatusUnauthorized
			if token == "secret" {
				want = http.StatusOK
			}
			if rec.Code != want {
				t.Errorf("%s with token %q: got %d, want %d", path, token, rec.Code, want)
			}
		}
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Body.String(), "<!doctype html>") {
		t.Fatalf("dashboard not served: %d", rec.Code)
	}
}

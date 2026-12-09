package taskd

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientDispatchNodesAndReload(t *testing.T) {
	var seenToken string
	var seenPath string
	var seenBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenToken = r.Header.Get("X-Taskd-Token")
		seenPath = r.Method + " " + r.URL.Path
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&seenBody)
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/jobs":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "job": map[string]any{"id": "job-1"}})
		case "/api/nodes":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "nodes": []any{map[string]any{"node_id": "sg-1", "region": "sg"}}})
		case "/api/schedules/reload":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "queues": 2, "crons": 5})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(srv.URL, "secret-token", WithHTTPClient(srv.Client()))
	ctx := context.Background()

	res, err := client.Dispatch(ctx, DispatchRequest{
		Queue:         "exports",
		Executor:      "php-cli",
		Handler:       "export:orders",
		Args:          []string{"--date=2026-12-09"},
		TargetRegions: []string{"sg"},
	})
	if err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}
	if !res.OK || res.Job["id"] != "job-1" {
		t.Fatalf("unexpected DispatchResponse: %+v", res)
	}
	if seenToken != "secret-token" || seenPath != "POST /api/jobs" {
		t.Fatalf("unexpected request: token=%q path=%q", seenToken, seenPath)
	}
	if seenBody["queue"] != "exports" || seenBody["handler"] != "export:orders" {
		t.Fatalf("unexpected payload: %+v", seenBody)
	}

	nodes, err := client.ListNodes(ctx)
	if err != nil || nodes["ok"] != true {
		t.Fatalf("ListNodes failed: %v %+v", err, nodes)
	}

	reloaded, err := client.ReloadSchedules(ctx)
	if err != nil || !reloaded.OK || reloaded.Queues != 2 || reloaded.Crons != 5 {
		t.Fatalf("ReloadSchedules failed: %v %+v", err, reloaded)
	}
}

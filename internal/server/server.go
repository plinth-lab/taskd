// Package server exposes the task API and its embedded management dashboard.
package server

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/plinth-lab/taskd/internal/cron"
	"github.com/plinth-lab/taskd/internal/engine"
	"github.com/plinth-lab/taskd/internal/store"
)

// ScheduleReloadFunc reloads declarative schedule bundles and returns the applied queue and cron counts.
type ScheduleReloadFunc func() (queues int, crons int, err error)

type Server struct {
	store           store.Store
	engine          *engine.Engine
	token           string
	driver          string
	scheduleReload  ScheduleReloadFunc
	healthMu        sync.Mutex
	healthCheckedAt time.Time
	healthErr       error
}

const healthProbeCacheTTL = 2 * time.Second

func New(st store.Store, eng *engine.Engine, token, driver string) *Server {
	return &Server{store: st, engine: eng, token: token, driver: driver}
}

// SetScheduleReloader registers the callback invoked by POST /api/schedules/reload.
func (s *Server) SetScheduleReloader(fn ScheduleReloadFunc) {
	s.scheduleReload = fn
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleDashboard)
	mux.HandleFunc("/api/health", s.handleHealth)
	mux.HandleFunc("/metrics", s.withAuth(s.handleMetrics))
	mux.HandleFunc("/api/nodes", s.withAuth(s.handleNodes))
	mux.HandleFunc("/api/schedules/reload", s.withAuth(s.handleSchedulesReload))
	mux.HandleFunc("/api/queues", s.withAuth(s.handleQueues))
	mux.HandleFunc("/api/queues/", s.withAuth(s.handleQueueAction))
	mux.HandleFunc("/api/jobs", s.withAuth(s.handleJobs))
	mux.HandleFunc("/api/jobs/", s.withAuth(s.handleJobItem))
	mux.HandleFunc("/api/crons", s.withAuth(s.handleCrons))
	mux.HandleFunc("/api/crons/", s.withAuth(s.handleCronItem))
	return s.limitJSONBodies(mux)
}

const maxJSONRequestBodyBytes = 4 << 20

// limitJSONBodies caps POST request bodies before JSON decoders allocate memory for them.
func (s *Server) limitJSONBodies(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.Body != nil {
			if r.ContentLength > maxJSONRequestBodyBytes {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{
					"ok":    false,
					"error": "request body too large",
				})
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, maxJSONRequestBodyBytes)
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.token != "" && !s.authorizedToken(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		next(w, r)
	}
}

func (s *Server) authorizedToken(r *http.Request) bool {
	provided := strings.TrimSpace(r.Header.Get("X-Taskd-Token"))
	if provided == "" {
		provided = bearerToken(r.Header.Get("Authorization"))
	}
	if provided == "" {
		return false
	}
	// Compare fixed-size digests so differing token lengths cannot short-circuit the check.
	providedDigest := sha256.Sum256([]byte(provided))
	expectedDigest := sha256.Sum256([]byte(s.token))
	return subtle.ConstantTimeCompare(providedDigest[:], expectedDigest[:]) == 1
}

func bearerToken(header string) string {
	fields := strings.Fields(header)
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return ""
	}
	return fields[1]
}

func decodeJSONRequest(w http.ResponseWriter, r *http.Request, dst any, invalidMessage string) bool {
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		var maxBytesError *http.MaxBytesError
		if errors.As(err, &maxBytesError) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{
				"ok":    false,
				"error": "request body too large",
			})
			return false
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": invalidMessage})
		return false
	}
	return true
}

func (s *Server) handleSchedulesReload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	if s.scheduleReload == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]any{"ok": false, "error": "schedule reload not configured"})
		return
	}
	queues, crons, err := s.scheduleReload()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     true,
		"queues": queues,
		"crons":  crons,
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	if err := s.cachedStoreReadiness(); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok":    false,
			"error": "store unavailable",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"region":         s.engine.Identity().Region,
		"tags":           s.engine.Identity().Tags,
		"ok":             true,
		"driver":         s.driver,
		"node_id":        s.engine.NodeID(),
		"is_cron_leader": s.engine.IsCronLeader(),
		"time":           time.Now().Format(time.RFC3339),
	})
}

// cachedStoreReadiness serializes probes and reuses the result for a short
// window so unauthenticated /api/health traffic cannot amplify storage load.
func (s *Server) cachedStoreReadiness() error {
	s.healthMu.Lock()
	defer s.healthMu.Unlock()
	if !s.healthCheckedAt.IsZero() && time.Since(s.healthCheckedAt) < healthProbeCacheTTL {
		return s.healthErr
	}
	s.healthErr = s.probeStoreReadiness()
	s.healthCheckedAt = time.Now()
	return s.healthErr
}

// probeStoreReadiness keeps /api/health cheap while still surfacing broken storage.
func (s *Server) probeStoreReadiness() (err error) {
	if s.store == nil {
		return nil
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("store readiness probe panic: %v", recovered)
		}
	}()
	probe, ok := s.store.(interface{ Ping(context.Context) error })
	if !ok {
		// FileStore is process-local and has no remote connection to probe. All
		// remote stores must expose Ping so health never falls back to a costly
		// ListQueues() GROUP BY scan on an unauthenticated endpoint.
		if _, inProcess := s.store.(*store.FileStore); inProcess {
			return nil
		}
		return errors.New("store does not implement Ping(context.Context)")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return probe.Ping(ctx)
}

func (s *Server) handleQueues(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "queues": s.store.ListQueues()})
	case http.MethodPost:
		var cfg store.QueueConfig
		if !decodeJSONRequest(w, r, &cfg, "invalid queue config") {
			return
		}
		if strings.TrimSpace(cfg.Name) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid queue config"})
			return
		}
		if err := s.store.EnsureQueue(cfg); err != nil {
			storageError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "queues": s.store.ListQueues()})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
	}
}

func (s *Server) handleQueueAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/queues/")
	parts := strings.Split(trimmed, "/")
	if len(parts) != 2 {
		writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "not found"})
		return
	}
	name, action := parts[0], parts[1]
	var err error
	switch action {
	case "pause":
		err = s.store.SetQueuePaused(name, true)
	case "resume":
		err = s.store.SetQueuePaused(name, false)
		if err == nil {
			s.engine.Notify()
		}
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "unknown action"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

type enqueueReq struct {
	TargetRegions []string `json:"target_regions,omitempty"`
	TargetNodes   []string `json:"target_nodes,omitempty"`
	TargetTags    []string `json:"target_tags,omitempty"`

	Queue        string `json:"queue"`
	Executor     string `json:"executor"`
	Handler      string `json:"handler"`
	Args         []any  `json:"args"`
	DelaySec     int    `json:"delay_sec"`
	UniqueKey    string `json:"unique_key"`
	PartitionKey string `json:"partition_key"`
	MaxRetries   int    `json:"max_retries"`
	RetryDelays  []int  `json:"retry_delays"`
	TimeoutSec   int    `json:"timeout_sec"`
}

func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		q := r.URL.Query().Get("queue")
		st := store.JobStatus(r.URL.Query().Get("status"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit > 5000 {
			limit = 5000
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "jobs": s.store.ListJobs(q, st, limit)})
	case http.MethodPost:
		var req enqueueReq
		if !decodeJSONRequest(w, r, &req, "handler is required") {
			return
		}
		if strings.TrimSpace(req.Handler) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "handler is required"})
			return
		}
		runAt := time.Now()
		if req.DelaySec > 0 {
			runAt = runAt.Add(time.Duration(req.DelaySec) * time.Second)
		}
		job, err := s.store.Enqueue(&store.Job{
			TargetRegions: req.TargetRegions,
			TargetNodes:   req.TargetNodes,
			TargetTags:    req.TargetTags,
			Queue:         req.Queue,
			Executor:      req.Executor,
			Handler:       req.Handler,
			Args:          req.Args,
			UniqueKey:     req.UniqueKey,
			PartitionKey:  req.PartitionKey,
			MaxRetries:    req.MaxRetries,
			RetryDelays:   req.RetryDelays,
			TimeoutSec:    req.TimeoutSec,
			RunAt:         runAt,
		})
		if err != nil {
			storageError(w, err)
			return
		}
		s.engine.Notify()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "job": job, "duplicate": job.Duplicate})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
	}
}

func (s *Server) handleJobItem(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/jobs/")
	parts := strings.Split(trimmed, "/")
	id := parts[0]
	if len(parts) == 1 && r.Method == http.MethodGet {
		job, ok := s.store.GetJob(id)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "job not found"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "job": job})
		return
	}
	if len(parts) == 2 && parts[1] == "retry" && r.Method == http.MethodPost {
		job, err := s.store.RetryNow(id)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		s.engine.Notify()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "job": job})
		return
	}
	writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "not found"})
}

func (s *Server) handleCrons(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "crons": s.store.ListCrons()})
	case http.MethodPost:
		var spec store.CronSpec
		if !decodeJSONRequest(w, r, &spec, "id and handler required") {
			return
		}
		if spec.ID == "" || spec.Handler == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "id and handler required"})
			return
		}
		expr, err := cron.Parse(spec.Expr)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		if spec.Queue == "" {
			spec.Queue = "serial_default"
		}
		if spec.Executor == "" {
			spec.Executor = "php-cli"
		}
		spec.NextRunAt = expr.Next(time.Now())
		if err := s.store.UpsertCron(spec); err != nil {
			storageError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "cron": spec})
	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
	}
}

func (s *Server) handleCronItem(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/api/crons/")
	parts := strings.Split(trimmed, "/")
	id := parts[0]
	if len(parts) == 1 && r.Method == http.MethodDelete {
		if err := s.store.DeleteCron(id); err != nil {
			storageError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		return
	}
	if len(parts) == 2 && parts[1] == "trigger" && r.Method == http.MethodPost {
		spec, ok := s.store.GetCron(id)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "cron not found"})
			return
		}
		job, err := s.engine.TriggerCron(spec, time.Now())
		if err != nil {
			storageError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "job": job, "duplicate": job.Duplicate})
		return
	}
	writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "not found"})
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(dashboardHTML))
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

//go:embed dashboard.html
var dashboardHTML string

// ValidateListenAddress prevents unauthenticated access beyond explicit loopback hosts.
// Placeholder tokens are treated as unconfigured so copied examples cannot expose an API.
func ValidateListenAddress(addr, token string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid taskd listen address %q: %w", addr, err)
	}
	// Do not resolve arbitrary DNS names: their address can change after validation.
	loopback := strings.EqualFold(host, "localhost") || host == "127.0.0.1" || host == "::1"
	trimmedToken := strings.TrimSpace(token)
	placeholder := strings.EqualFold(trimmedToken, "change-me-in-production")
	if !loopback && (trimmedToken == "" || placeholder) {
		return fmt.Errorf("security: refusing non-loopback listener %q without a non-placeholder token; set -token, TASKD_TOKEN, or config token (X-Taskd-Token), or bind to 127.0.0.1 / localhost / [::1]", addr)
	}
	return nil
}

func storageError(w http.ResponseWriter, err error) {
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "error": err.Error()})
}

// ListenPolicy preserves legacy unauthenticated listeners unless strict mode is requested.
// Invalid address syntax is always rejected; relaxed security is logged by the caller.
func ListenPolicy(addr, token string, strict bool) (warning string, err error) {
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return "", err
	}
	if err := ValidateListenAddress(addr, token); err != nil {
		if strict {
			return "", err
		}
		return fmt.Sprintf("SECURITY WARNING: unauthenticated non-loopback listener %q; configure token or strict_auth=true", addr), nil
	}
	return "", nil
}

func (s *Server) handleNodes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	nodes, err := s.engine.Nodes(ctx)
	if err != nil {
		storageError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "nodes": nodes})
}

package server

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/plinth-lab/taskd/internal/cron"
	"github.com/plinth-lab/taskd/internal/engine"
	"github.com/plinth-lab/taskd/internal/store"
)

type Server struct {
	store  store.Store
	engine *engine.Engine
	token  string
	driver string
}

func New(st store.Store, eng *engine.Engine, token, driver string) *Server {
	return &Server{store: st, engine: eng, token: token, driver: driver}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleDashboard)
	mux.HandleFunc("/api/health", s.handleHealth)
	mux.HandleFunc("/api/queues", s.withAuth(s.handleQueues))
	mux.HandleFunc("/api/queues/", s.withAuth(s.handleQueueAction))
	mux.HandleFunc("/api/jobs", s.withAuth(s.handleJobs))
	mux.HandleFunc("/api/jobs/", s.withAuth(s.handleJobItem))
	mux.HandleFunc("/api/crons", s.withAuth(s.handleCrons))
	mux.HandleFunc("/api/crons/", s.withAuth(s.handleCronItem))
	return mux
}

func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.token != "" && r.Header.Get("X-Taskd-Token") != s.token {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"ok": false, "error": "unauthorized"})
			return
		}
		next(w, r)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":             true,
		"driver":         s.driver,
		"node_id":        s.engine.NodeID(),
		"is_cron_leader": s.engine.IsCronLeader(),
		"time":           time.Now().Format(time.RFC3339),
	})
}

func (s *Server) handleQueues(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "queues": s.store.ListQueues()})
	case http.MethodPost:
		var cfg store.QueueConfig
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil || strings.TrimSpace(cfg.Name) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid queue config"})
			return
		}
		s.store.EnsureQueue(cfg)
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
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "jobs": s.store.ListJobs(q, st, limit)})
	case http.MethodPost:
		var req enqueueReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.Handler) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "handler is required"})
			return
		}
		runAt := time.Now()
		if req.DelaySec > 0 {
			runAt = runAt.Add(time.Duration(req.DelaySec) * time.Second)
		}
		job, dup := s.store.Enqueue(&store.Job{
			Queue:        req.Queue,
			Executor:     req.Executor,
			Handler:      req.Handler,
			Args:         req.Args,
			UniqueKey:    req.UniqueKey,
			PartitionKey: req.PartitionKey,
			MaxRetries:   req.MaxRetries,
			RetryDelays:  req.RetryDelays,
			TimeoutSec:   req.TimeoutSec,
			RunAt:        runAt,
		})
		s.engine.Notify()
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "job": job, "duplicate": dup})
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
		if err := json.NewDecoder(r.Body).Decode(&spec); err != nil || spec.ID == "" || spec.Handler == "" {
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
		s.store.UpsertCron(spec)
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
		s.store.DeleteCron(id)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		return
	}
	if len(parts) == 2 && parts[1] == "trigger" && r.Method == http.MethodPost {
		spec, ok := s.store.GetCron(id)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "cron not found"})
			return
		}
		job, dup := s.engine.TriggerCron(spec, time.Now())
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "job": job, "duplicate": dup})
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

const dashboardHTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<title>taskd · 轻量任务引擎</title>
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, "PingFang SC", sans-serif; margin: 0; background: #f5f7fa; color: #1f2329; }
  header { background: #0f172a; color: #fff; padding: 14px 24px; display: flex; justify-content: space-between; align-items: center; }
  main { max-width: 1180px; margin: 20px auto; padding: 0 20px; display: grid; gap: 18px; }
  .card { background: #fff; border: 1px solid #e5e7eb; border-radius: 10px; padding: 16px; }
  h2 { margin: 0 0 12px; font-size: 16px; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { border-bottom: 1px solid #eef0f4; padding: 8px 10px; text-align: left; }
  th { color: #64748b; font-weight: 600; background: #fafbfc; }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; }
  .pending { background: #fef3c7; color: #b45309; }
  .running { background: #dbeafe; color: #1d4ed8; }
  .succeeded { background: #d1fae5; color: #047857; }
  .dead, .failed { background: #fee2e2; color: #b91c1c; }
  button { padding: 4px 10px; border: 1px solid #d1d5db; border-radius: 6px; background: #fff; cursor: pointer; font-size: 12px; }
  button:hover { background: #eff6ff; border-color: #93c5fd; color: #1d4ed8; }
</style>
</head>
<body>
<header><strong>taskd · 轻量任务引擎（串行 / 并行 / Cron）</strong><button onclick="refresh()">刷新</button></header>
<main>
  <section class="card"><h2>队列状态</h2><table id="queues"></table></section>
  <section class="card"><h2>定时任务（Cron）</h2><table id="crons"></table></section>
  <section class="card"><h2>最近任务（Jobs）</h2><table id="jobs"></table></section>
</main>
<script>
async function post(url) { await fetch(url, { method: 'POST' }); await refresh(); }
async function refresh() {
  const [qRes, cRes, jRes] = await Promise.all([
    fetch('/api/queues').then(r => r.json()),
    fetch('/api/crons').then(r => r.json()),
    fetch('/api/jobs?limit=50').then(r => r.json())
  ]);
  document.getElementById('queues').innerHTML =
    '<tr><th>队列</th><th>模式</th><th>并发</th><th>待执行</th><th>运行中</th><th>成功</th><th>死信</th><th>操作</th></tr>' +
    (qRes.queues || []).map(q => '<tr><td><b>'+q.name+'</b></td><td>'+(q.concurrency===1?'单进程串行':'多进程并行')+'</td><td>'+q.concurrency+'</td><td>'+q.pending+'</td><td>'+q.running+'</td><td>'+q.succeeded+'</td><td>'+q.dead+'</td><td><button onclick="post(\'/api/queues/'+q.name+'/'+(q.paused?'resume':'pause')+'\')">'+(q.paused?'恢复':'暂停')+'</button></td></tr>').join('');
  document.getElementById('crons').innerHTML =
    '<tr><th>ID</th><th>名称</th><th>Cron</th><th>队列</th><th>Handler</th><th>下次运行</th><th>操作</th></tr>' +
    (cRes.crons || []).map(c => '<tr><td>'+c.id+'</td><td>'+c.name+'</td><td><code>'+c.expr+'</code></td><td>'+c.queue+'</td><td><code>'+c.handler+'</code></td><td>'+(c.next_run_at||'-')+'</td><td><button onclick="post(\'/api/crons/'+c.id+'/trigger\')">立即执行</button></td></tr>').join('');
  document.getElementById('jobs').innerHTML =
    '<tr><th>ID</th><th>队列</th><th>Handler</th><th>状态</th><th>尝试</th><th>耗时</th><th>错误/输出</th><th>操作</th></tr>' +
    (jRes.jobs || []).map(j => '<tr><td><code>'+j.id+'</code></td><td>'+j.queue+'</td><td><code>'+j.handler+'</code></td><td><span class="badge '+j.status+'">'+j.status+'</span></td><td>'+j.attempts+'</td><td>'+(j.duration_ms||0)+'ms</td><td>'+(j.error||j.stdout||'').slice(0,120)+'</td><td>'+(j.status!=='running'?'<button onclick="post(\'/api/jobs/'+j.id+'/retry\')">重试</button>':'')+'</td></tr>').join('');
}
refresh(); setInterval(refresh, 3000);
</script>
</body>
</html>`

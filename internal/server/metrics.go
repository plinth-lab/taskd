package server

import (
	"fmt"
	"net/http"
	"strings"
)

// handleMetrics exposes Prometheus text exposition metrics (GET /metrics)
// with zero external dependencies so operators can scrape queue depth, job
// states, cron counts, and node status directly.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	id := s.engine.Identity()
	cronLeader := 0
	if s.engine.IsCronLeader() {
		cronLeader = 1
	}

	var b strings.Builder
	b.WriteString("# HELP taskd_up Whether the taskd server is up and serving.\n")
	b.WriteString("# TYPE taskd_up gauge\n")
	fmt.Fprintf(&b, "taskd_up{node_id=%q,region=%q,driver=%q} 1\n", id.NodeID, id.Region, s.driver)

	b.WriteString("# HELP taskd_cron_leader Whether this node currently holds cron leadership (1=yes, 0=no).\n")
	b.WriteString("# TYPE taskd_cron_leader gauge\n")
	fmt.Fprintf(&b, "taskd_cron_leader{node_id=%q} %d\n", id.NodeID, cronLeader)

	queues := s.store.ListQueues()
	b.WriteString("# HELP taskd_queues_total Total configured queues.\n")
	b.WriteString("# TYPE taskd_queues_total gauge\n")
	fmt.Fprintf(&b, "taskd_queues_total %d\n", len(queues))

	b.WriteString("# HELP taskd_queue_paused Whether a queue is paused (1=paused, 0=active).\n")
	b.WriteString("# TYPE taskd_queue_paused gauge\n")
	b.WriteString("# HELP taskd_queue_concurrency Configured max concurrency for a queue.\n")
	b.WriteString("# TYPE taskd_queue_concurrency gauge\n")
	b.WriteString("# HELP taskd_queue_jobs Number of jobs per queue and status.\n")
	b.WriteString("# TYPE taskd_queue_jobs gauge\n")
	for _, q := range queues {
		paused := 0
		if q.Paused {
			paused = 1
		}
		fmt.Fprintf(&b, "taskd_queue_paused{queue=%q} %d\n", q.Name, paused)
		fmt.Fprintf(&b, "taskd_queue_concurrency{queue=%q} %d\n", q.Name, q.Concurrency)
		fmt.Fprintf(&b, "taskd_queue_jobs{queue=%q,status=\"pending\"} %d\n", q.Name, q.Pending)
		fmt.Fprintf(&b, "taskd_queue_jobs{queue=%q,status=\"running\"} %d\n", q.Name, q.Running)
		fmt.Fprintf(&b, "taskd_queue_jobs{queue=%q,status=\"succeeded\"} %d\n", q.Name, q.Succeeded)
		fmt.Fprintf(&b, "taskd_queue_jobs{queue=%q,status=\"dead\"} %d\n", q.Name, q.Dead)
	}

	crons := s.store.ListCrons()
	enabledCrons := 0
	for _, c := range crons {
		if c.Enabled {
			enabledCrons++
		}
	}
	b.WriteString("# HELP taskd_crons_total Total registered cron schedules.\n")
	b.WriteString("# TYPE taskd_crons_total gauge\n")
	fmt.Fprintf(&b, "taskd_crons_total %d\n", len(crons))
	b.WriteString("# HELP taskd_crons_enabled Enabled cron schedules.\n")
	b.WriteString("# TYPE taskd_crons_enabled gauge\n")
	fmt.Fprintf(&b, "taskd_crons_enabled %d\n", enabledCrons)

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(b.String()))
}

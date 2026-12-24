// MySQL storage implements the shared persistence contract with validated SQL table identifiers.
package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// MySQLStore persists queues, crons, and jobs in MySQL 5.7+ / 8.0+.
type MySQLStore struct {
	nodeState
	db     *sql.DB
	prefix string
	seqMu  sync.Mutex
	seq    int64
	nodeID string
	claims sync.Map
}

func NewMySQLStore(dsn, tablePrefix string) (*MySQLStore, error) {
	// The prefix is interpolated inside quoted identifiers, so reject delimiters before any I/O.
	if !regexp.MustCompile(`^[A-Za-z0-9_]*$`).MatchString(tablePrefix) {
		return nil, fmt.Errorf("invalid mysql table_prefix: only ASCII letters, digits and underscore are allowed")
	}
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("mysql dsn is required")
	}
	if !strings.Contains(dsn, "parseTime=") {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		dsn += sep + "parseTime=true&loc=Local&charset=utf8mb4"
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("mysql ping failed: %w", err)
	}
	if tablePrefix == "" {
		tablePrefix = "taskd_"
	}
	s := &MySQLStore{db: db, prefix: tablePrefix, nodeID: generateNodeID()}
	if err := s.initSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}
	if _, err := s.recoverExpired(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *MySQLStore) tbl(name string) string {
	return s.prefix + name
}

func (s *MySQLStore) Close() error {
	return s.db.Close()
}

// Ping checks database connectivity without scanning job or queue tables.
func (s *MySQLStore) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *MySQLStore) EnsureQueue(cfg QueueConfig) error {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.TimeoutSec <= 0 {
		cfg.TimeoutSec = 300
	}
	_, err := s.db.Exec(
		"INSERT INTO `"+s.tbl("queue")+"` (`name`, `concurrency`, `timeout_sec`, `paused`, `description`) "+
			"VALUES (?, ?, ?, ?, ?) "+
			"ON DUPLICATE KEY UPDATE `concurrency`=VALUES(`concurrency`), `timeout_sec`=VALUES(`timeout_sec`), `description`=VALUES(`description`)",
		cfg.Name, cfg.Concurrency, cfg.TimeoutSec, boolToInt(cfg.Paused), cfg.Description,
	)
	return err
}

func (s *MySQLStore) SetQueuePaused(name string, paused bool) error {
	res, err := s.db.Exec("UPDATE `"+s.tbl("queue")+"` SET `paused` = ? WHERE `name` = ?", boolToInt(paused), name)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		if _, ok := s.GetQueue(name); !ok {
			return fmt.Errorf("queue %q not found", name)
		}
	}
	return nil
}

func (s *MySQLStore) GetQueue(name string) (QueueConfig, bool) {
	var cfg QueueConfig
	var paused int
	err := s.db.QueryRow(
		"SELECT `name`, `concurrency`, `timeout_sec`, `paused`, `description` FROM `"+s.tbl("queue")+"` WHERE `name` = ?",
		name,
	).Scan(&cfg.Name, &cfg.Concurrency, &cfg.TimeoutSec, &paused, &cfg.Description)
	if err != nil {
		return QueueConfig{}, false
	}
	cfg.Paused = paused != 0
	return cfg, true
}

func (s *MySQLStore) ListQueueConfigs() []QueueConfig {
	rows, err := s.db.Query("SELECT `name`, `concurrency`, `timeout_sec`, `paused`, `description` FROM `" + s.tbl("queue") + "` ORDER BY `name` ASC")
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []QueueConfig
	for rows.Next() {
		var q QueueConfig
		var paused int
		if err := rows.Scan(&q.Name, &q.Concurrency, &q.TimeoutSec, &paused, &q.Description); err != nil {
			continue
		}
		q.Paused = paused != 0
		out = append(out, q)
	}
	return out
}

func (s *MySQLStore) ListQueues() []QueueStats {
	rows, err := s.db.Query("SELECT `name`, `concurrency`, `timeout_sec`, `paused`, `description` FROM `" + s.tbl("queue") + "` ORDER BY `name` ASC")
	if err != nil {
		return nil
	}
	defer rows.Close()
	byName := map[string]*QueueStats{}
	var order []string
	for rows.Next() {
		var q QueueStats
		var paused int
		if err := rows.Scan(&q.Name, &q.Concurrency, &q.TimeoutSec, &paused, &q.Description); err != nil {
			continue
		}
		q.Paused = paused != 0
		byName[q.Name] = &q
		order = append(order, q.Name)
	}
	cntRows, err := s.db.Query("SELECT `queue`, `status`, COUNT(*) FROM `" + s.tbl("job") + "` GROUP BY `queue`, `status`")
	if err == nil {
		defer cntRows.Close()
		for cntRows.Next() {
			var qName, status string
			var cnt int
			if err := cntRows.Scan(&qName, &status, &cnt); err != nil {
				continue
			}
			st, ok := byName[qName]
			if !ok {
				continue
			}
			switch JobStatus(status) {
			case StatusPending:
				st.Pending += cnt
			case StatusRunning:
				st.Running += cnt
			case StatusSucceeded:
				st.Succeeded += cnt
			case StatusDead, StatusFailed:
				st.Dead += cnt
			}
		}
	}
	out := make([]QueueStats, 0, len(order))
	for _, n := range order {
		out = append(out, *byName[n])
	}
	return out
}

func (s *MySQLStore) UpsertCron(spec CronSpec) error {
	argsJSON, err := json.Marshal(spec.Args)
	if err != nil {
		return err
	}
	retryJSON, _ := json.Marshal(spec.RetryDelays)
	_, err = s.db.Exec(
		"INSERT INTO `"+s.tbl("cron")+"` (`id`,`name`,`expr`,`queue`,`executor`,`handler`,`args_json`,`partition_key`,`timeout_sec`,`retry_delays_json`,`enabled`,`last_run_at`,`next_run_at`,`target_regions`,`target_nodes`,`target_tags`) "+
			"VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "+
			"ON DUPLICATE KEY UPDATE `name`=VALUES(`name`),`expr`=VALUES(`expr`),`queue`=VALUES(`queue`),`executor`=VALUES(`executor`),`handler`=VALUES(`handler`),`args_json`=VALUES(`args_json`),`partition_key`=VALUES(`partition_key`),`timeout_sec`=VALUES(`timeout_sec`),`retry_delays_json`=VALUES(`retry_delays_json`),`enabled`=VALUES(`enabled`),`last_run_at`=VALUES(`last_run_at`),`next_run_at`=VALUES(`next_run_at`),`target_regions`=VALUES(`target_regions`),`target_nodes`=VALUES(`target_nodes`),`target_tags`=VALUES(`target_tags`)",
		spec.ID, spec.Name, spec.Expr, spec.Queue, spec.Executor, spec.Handler, string(argsJSON),
		spec.PartitionKey, spec.TimeoutSec, string(retryJSON), boolToInt(spec.Enabled),
		nullTime(spec.LastRunAt), nullTime(spec.NextRunAt),
		jsonStrings(spec.TargetRegions), jsonStrings(spec.TargetNodes), jsonStrings(spec.TargetTags),
	)
	return err
}

func (s *MySQLStore) DeleteCron(id string) error {
	_, err := s.db.Exec("DELETE FROM `"+s.tbl("cron")+"` WHERE `id` = ?", id)
	return err
}

func (s *MySQLStore) ListCrons() []CronSpec {
	rows, err := s.db.Query("SELECT `id`,`name`,`expr`,`queue`,`executor`,`handler`,`args_json`,`partition_key`,`timeout_sec`,`retry_delays_json`,`enabled`,`last_run_at`,`next_run_at`,`target_regions`,`target_nodes`,`target_tags` FROM `" + s.tbl("cron") + "` ORDER BY `id` ASC")
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []CronSpec
	for rows.Next() {
		if c, ok := scanCron(rows); ok {
			out = append(out, c)
		}
	}
	return out
}

func (s *MySQLStore) GetCron(id string) (CronSpec, bool) {
	row := s.db.QueryRow("SELECT `id`,`name`,`expr`,`queue`,`executor`,`handler`,`args_json`,`partition_key`,`timeout_sec`,`retry_delays_json`,`enabled`,`last_run_at`,`next_run_at`,`target_regions`,`target_nodes`,`target_tags` FROM `"+s.tbl("cron")+"` WHERE `id` = ?", id)
	return scanCron(row)
}

func (s *MySQLStore) Enqueue(job *Job) (*Job, error) {
	if job.Queue == "" {
		job.Queue = "serial_default"
	}
	if _, ok := s.GetQueue(job.Queue); !ok {
		if err := s.EnsureQueue(QueueConfig{Name: job.Queue, Concurrency: 1, TimeoutSec: 300}); err != nil {
			return nil, err
		}
	}
	now := time.Now()
	s.seqMu.Lock()
	s.seq++
	seq := s.seq
	s.seqMu.Unlock()
	if job.ID == "" {
		job.ID = fmt.Sprintf("job_%d_%d_%s", now.UnixMilli(), seq, rand.Text())
	}
	if job.Executor == "" {
		job.Executor = "php-cli"
	}
	if job.RunAt.IsZero() {
		job.RunAt = now
	}
	job.CreatedAt = now
	job.Status = StatusPending
	if len(job.RetryDelays) > 0 && job.MaxRetries == 0 {
		job.MaxRetries = len(job.RetryDelays)
	}
	argsJSON, err := json.Marshal(job.Args)
	if err != nil {
		return nil, err
	}
	retryJSON, _ := json.Marshal(job.RetryDelays)
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if existing, err := s.reserveUnique(tx, job); err != nil {
		return nil, err
	} else if existing != nil {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
		existing.Duplicate = true
		return existing, nil
	}
	_, err = tx.Exec(
		"INSERT INTO `"+s.tbl("job")+"` (`id`,`queue`,`executor`,`handler`,`args_json`,`unique_key`,`partition_key`,`status`,`attempts`,`max_retries`,`retry_delays_json`,`timeout_sec`,`run_at`,`created_at`,`target_regions`,`target_nodes`,`target_tags`) "+
			"VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
		job.ID, job.Queue, job.Executor, job.Handler, string(argsJSON),
		job.UniqueKey, job.PartitionKey, string(job.Status), job.Attempts, job.MaxRetries,
		string(retryJSON), job.TimeoutSec, job.RunAt, job.CreatedAt,
		jsonStrings(job.TargetRegions), jsonStrings(job.TargetNodes), jsonStrings(job.TargetTags),
	)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	cp := *job
	return &cp, nil
}

func (s *MySQLStore) GetJob(id string) (*Job, bool) {
	return scanJob(s.db.QueryRow(
		"SELECT `id`,`queue`,`executor`,`handler`,`args_json`,`unique_key`,`partition_key`,`status`,`attempts`,`max_retries`,`retry_delays_json`,`timeout_sec`,`run_at`,`created_at`,`started_at`,`finished_at`,`duration_ms`,`stdout`,`stderr`,`error`,`target_regions`,`target_nodes`,`target_tags` FROM `"+s.tbl("job")+"` WHERE `id` = ?",
		id,
	))
}

func (s *MySQLStore) ListJobs(queue string, status JobStatus, limit int) []*Job {
	if limit <= 0 {
		limit = 100
	}
	query := "SELECT `id`,`queue`,`executor`,`handler`,`args_json`,`unique_key`,`partition_key`,`status`,`attempts`,`max_retries`,`retry_delays_json`,`timeout_sec`,`run_at`,`created_at`,`started_at`,`finished_at`,`duration_ms`,`stdout`,`stderr`,`error`,`target_regions`,`target_nodes`,`target_tags` FROM `" + s.tbl("job") + "` WHERE 1=1"
	var args []any
	if queue != "" {
		query += " AND `queue` = ?"
		args = append(args, queue)
	}
	if status != "" {
		query += " AND `status` = ?"
		args = append(args, string(status))
	}
	query += " ORDER BY `seq_id` DESC LIMIT ?"
	args = append(args, limit)
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := make([]*Job, 0, limit)
	for rows.Next() {
		if j, ok := scanJob(rows); ok {
			out = append(out, j)
		}
	}
	return out
}

type scanner interface {
	Scan(dest ...any) error
}

func scanCron(sc scanner) (CronSpec, bool) {
	var c CronSpec
	var argsRaw, retryRaw, regions, nodes, tags sql.NullString
	var enabled int
	var lastAt, nextAt sql.NullTime
	if err := sc.Scan(
		&c.ID, &c.Name, &c.Expr, &c.Queue, &c.Executor, &c.Handler,
		&argsRaw, &c.PartitionKey, &c.TimeoutSec, &retryRaw, &enabled, &lastAt, &nextAt,
		&regions, &nodes, &tags,
	); err != nil {
		return CronSpec{}, false
	}
	if err := decodeAffinity(regions, nodes, tags, &c.TargetRegions, &c.TargetNodes, &c.TargetTags); err != nil {
		return CronSpec{}, false
	}
	c.Enabled = enabled != 0
	if argsRaw.Valid && argsRaw.String != "" {
		_ = json.Unmarshal([]byte(argsRaw.String), &c.Args)
	}
	if retryRaw.Valid && retryRaw.String != "" {
		_ = json.Unmarshal([]byte(retryRaw.String), &c.RetryDelays)
	}
	if lastAt.Valid {
		c.LastRunAt = lastAt.Time
	}
	if nextAt.Valid {
		c.NextRunAt = nextAt.Time
	}
	return c, true
}

func scanJob(sc scanner) (*Job, bool) {
	j, err := scanJobResult(sc)
	return j, err == nil
}

func scanJobResult(sc scanner) (*Job, error) {
	var j Job
	var statusStr string
	var argsRaw, retryRaw, stdout, stderr, errStr, regions, nodes, tags sql.NullString
	var startedAt, finishedAt sql.NullTime
	if err := sc.Scan(
		&j.ID, &j.Queue, &j.Executor, &j.Handler, &argsRaw,
		&j.UniqueKey, &j.PartitionKey, &statusStr, &j.Attempts, &j.MaxRetries,
		&retryRaw, &j.TimeoutSec, &j.RunAt, &j.CreatedAt, &startedAt, &finishedAt,
		&j.DurationMs, &stdout, &stderr, &errStr, &regions, &nodes, &tags,
	); err != nil {
		return nil, err
	}
	if err := decodeAffinity(regions, nodes, tags, &j.TargetRegions, &j.TargetNodes, &j.TargetTags); err != nil {
		return nil, err
	}
	j.Status = JobStatus(statusStr)
	if argsRaw.Valid && argsRaw.String != "" {
		_ = json.Unmarshal([]byte(argsRaw.String), &j.Args)
	}
	if retryRaw.Valid && retryRaw.String != "" {
		_ = json.Unmarshal([]byte(retryRaw.String), &j.RetryDelays)
	}
	if startedAt.Valid {
		j.StartedAt = startedAt.Time
	}
	if finishedAt.Valid {
		j.FinishedAt = finishedAt.Time
	}
	j.Stdout = stdout.String
	j.Stderr = stderr.String
	j.Error = errStr.String
	return &j, nil
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

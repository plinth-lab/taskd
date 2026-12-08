// MySQL storage implements the shared persistence contract with validated SQL table identifiers.
package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// MySQLStore persists queues, crons, and jobs in MySQL 5.7+ / 8.0+.
type MySQLStore struct {
	db     *sql.DB
	prefix string
	seqMu  sync.Mutex
	seq    int64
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
	s := &MySQLStore{db: db, prefix: tablePrefix}
	if err := s.initSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}
	// Recover any jobs left in running state from an unclean shutdown.
	_, _ = db.Exec("UPDATE `" + s.tbl("job") + "` SET status = 'pending' WHERE status = 'running'")
	return s, nil
}

func (s *MySQLStore) tbl(name string) string {
	return s.prefix + name
}

func (s *MySQLStore) initSchema() error {
	ddls := []string{
		"CREATE TABLE IF NOT EXISTS `" + s.tbl("queue") + "` (" +
			"`name` VARCHAR(100) NOT NULL PRIMARY KEY," +
			"`concurrency` INT NOT NULL DEFAULT 1," +
			"`timeout_sec` INT NOT NULL DEFAULT 300," +
			"`paused` TINYINT(1) NOT NULL DEFAULT 0," +
			"`description` VARCHAR(255) NOT NULL DEFAULT ''," +
			"`updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
		"CREATE TABLE IF NOT EXISTS `" + s.tbl("cron") + "` (" +
			"`id` VARCHAR(100) NOT NULL PRIMARY KEY," +
			"`name` VARCHAR(160) NOT NULL DEFAULT ''," +
			"`expr` VARCHAR(80) NOT NULL," +
			"`queue` VARCHAR(100) NOT NULL," +
			"`executor` VARCHAR(32) NOT NULL DEFAULT 'php-cli'," +
			"`handler` VARCHAR(255) NOT NULL," +
			"`args_json` TEXT," +
			"`partition_key` VARCHAR(120) NOT NULL DEFAULT ''," +
			"`timeout_sec` INT NOT NULL DEFAULT 0," +
			"`retry_delays_json` VARCHAR(255) NOT NULL DEFAULT '[]'," +
			"`enabled` TINYINT(1) NOT NULL DEFAULT 1," +
			"`last_run_at` DATETIME NULL," +
			"`next_run_at` DATETIME NULL," +
			"`updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
		"CREATE TABLE IF NOT EXISTS `" + s.tbl("job") + "` (" +
			"`seq_id` BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY," +
			"`id` VARCHAR(80) NOT NULL UNIQUE," +
			"`queue` VARCHAR(100) NOT NULL," +
			"`executor` VARCHAR(32) NOT NULL DEFAULT 'php-cli'," +
			"`handler` VARCHAR(255) NOT NULL," +
			"`args_json` MEDIUMTEXT," +
			"`unique_key` VARCHAR(160) NOT NULL DEFAULT ''," +
			"`partition_key` VARCHAR(120) NOT NULL DEFAULT ''," +
			"`status` VARCHAR(20) NOT NULL DEFAULT 'pending'," +
			"`attempts` INT NOT NULL DEFAULT 0," +
			"`max_retries` INT NOT NULL DEFAULT 0," +
			"`retry_delays_json` VARCHAR(255) NOT NULL DEFAULT '[]'," +
			"`timeout_sec` INT NOT NULL DEFAULT 0," +
			"`run_at` DATETIME NOT NULL," +
			"`created_at` DATETIME NOT NULL," +
			"`started_at` DATETIME NULL," +
			"`finished_at` DATETIME NULL," +
			"`duration_ms` BIGINT NOT NULL DEFAULT 0," +
			"`stdout` MEDIUMTEXT," +
			"`stderr` MEDIUMTEXT," +
			"`error` TEXT," +
			"KEY `idx_queue_status_run` (`queue`, `status`, `run_at`, `seq_id`)," +
			"KEY `idx_queue_unique` (`queue`, `unique_key`, `status`)" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
	}
	for _, ddl := range ddls {
		if _, err := s.db.Exec(ddl); err != nil {
			return fmt.Errorf("init mysql schema: %w", err)
		}
	}
	return nil
}

func (s *MySQLStore) Close() error {
	return s.db.Close()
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
		"INSERT INTO `"+s.tbl("cron")+"` (`id`,`name`,`expr`,`queue`,`executor`,`handler`,`args_json`,`partition_key`,`timeout_sec`,`retry_delays_json`,`enabled`,`last_run_at`,`next_run_at`) "+
			"VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) "+
			"ON DUPLICATE KEY UPDATE `name`=VALUES(`name`),`expr`=VALUES(`expr`),`queue`=VALUES(`queue`),`executor`=VALUES(`executor`),`handler`=VALUES(`handler`),`args_json`=VALUES(`args_json`),`partition_key`=VALUES(`partition_key`),`timeout_sec`=VALUES(`timeout_sec`),`retry_delays_json`=VALUES(`retry_delays_json`),`enabled`=VALUES(`enabled`),`last_run_at`=VALUES(`last_run_at`),`next_run_at`=VALUES(`next_run_at`)",
		spec.ID, spec.Name, spec.Expr, spec.Queue, spec.Executor, spec.Handler, string(argsJSON),
		spec.PartitionKey, spec.TimeoutSec, string(retryJSON), boolToInt(spec.Enabled),
		nullTime(spec.LastRunAt), nullTime(spec.NextRunAt),
	)
	return err
}

func (s *MySQLStore) DeleteCron(id string) error {
	_, err := s.db.Exec("DELETE FROM `"+s.tbl("cron")+"` WHERE `id` = ?", id)
	return err
}

func (s *MySQLStore) ListCrons() []CronSpec {
	rows, err := s.db.Query("SELECT `id`,`name`,`expr`,`queue`,`executor`,`handler`,`args_json`,`partition_key`,`timeout_sec`,`retry_delays_json`,`enabled`,`last_run_at`,`next_run_at` FROM `" + s.tbl("cron") + "` ORDER BY `id` ASC")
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
	row := s.db.QueryRow("SELECT `id`,`name`,`expr`,`queue`,`executor`,`handler`,`args_json`,`partition_key`,`timeout_sec`,`retry_delays_json`,`enabled`,`last_run_at`,`next_run_at` FROM `"+s.tbl("cron")+"` WHERE `id` = ?", id)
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
	if job.UniqueKey != "" {
		var existingID string
		err := s.db.QueryRow(
			"SELECT `id` FROM `"+s.tbl("job")+"` WHERE `queue` = ? AND `unique_key` = ? AND `status` IN ('pending','running') LIMIT 1",
			job.Queue, job.UniqueKey,
		).Scan(&existingID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		if err == nil && existingID != "" {
			if existing, ok := s.GetJob(existingID); ok {
				existing.Duplicate = true
				return existing, nil
			}
		}
	}
	now := time.Now()
	s.seqMu.Lock()
	s.seq++
	seq := s.seq
	s.seqMu.Unlock()
	if job.ID == "" {
		job.ID = fmt.Sprintf("job_%d_%d", now.UnixMilli(), seq)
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
	_, err = s.db.Exec(
		"INSERT INTO `"+s.tbl("job")+"` (`id`,`queue`,`executor`,`handler`,`args_json`,`unique_key`,`partition_key`,`status`,`attempts`,`max_retries`,`retry_delays_json`,`timeout_sec`,`run_at`,`created_at`) "+
			"VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
		job.ID, job.Queue, job.Executor, job.Handler, string(argsJSON),
		job.UniqueKey, job.PartitionKey, string(job.Status), job.Attempts, job.MaxRetries,
		string(retryJSON), job.TimeoutSec, job.RunAt, job.CreatedAt,
	)
	if err != nil {
		return nil, err
	}
	cp := *job
	return &cp, nil
}

func (s *MySQLStore) ClaimNext(queue string, now time.Time, activePartitions map[string]bool) (*Job, error) {
	q, ok := s.GetQueue(queue)
	if !ok || q.Paused {
		return nil, nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	query := "SELECT `id`,`queue`,`executor`,`handler`,`args_json`,`unique_key`,`partition_key`,`status`,`attempts`,`max_retries`,`retry_delays_json`,`timeout_sec`,`run_at`,`created_at`,`started_at`,`finished_at`,`duration_ms`,`stdout`,`stderr`,`error` " +
		"FROM `" + s.tbl("job") + "` WHERE `queue` = ? AND `status` = 'pending' AND `run_at` <= ?"
	args := []any{queue, now}
	if len(activePartitions) > 0 {
		placeholders := make([]string, 0, len(activePartitions))
		for pk := range activePartitions {
			placeholders = append(placeholders, "?")
			args = append(args, pk)
		}
		query += " AND (`partition_key` = '' OR `partition_key` NOT IN (" + strings.Join(placeholders, ",") + "))"
	}
	query += " ORDER BY `seq_id` ASC LIMIT 1 FOR UPDATE"

	job, found := scanJob(tx.QueryRow(query, args...))
	if !found {
		return nil, nil
	}
	job.Status = StatusRunning
	job.Attempts++
	job.StartedAt = now
	job.Error = ""
	if _, err := tx.Exec(
		"UPDATE `"+s.tbl("job")+"` SET `status`='running', `attempts`=?, `started_at`=?, `error`='' WHERE `id`=?",
		job.Attempts, now, job.ID,
	); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return job, nil
}

func (s *MySQLStore) Complete(id string, status JobStatus, stdout, stderr, errMsg string, nextRunAt time.Time) error {
	now := time.Now()
	var durMs int64
	if j, ok := s.GetJob(id); ok && !j.StartedAt.IsZero() {
		durMs = now.Sub(j.StartedAt).Milliseconds()
	}
	if status == StatusPending && !nextRunAt.IsZero() {
		_, err := s.db.Exec(
			"UPDATE `"+s.tbl("job")+"` SET `status`=?, `stdout`=?, `stderr`=?, `error`=?, `finished_at`=?, `duration_ms`=?, `run_at`=? WHERE `id`=?",
			string(status), truncateStr(stdout, 32768), truncateStr(stderr, 32768), errMsg, now, durMs, nextRunAt, id,
		)
		return err
	}
	_, err := s.db.Exec(
		"UPDATE `"+s.tbl("job")+"` SET `status`=?, `stdout`=?, `stderr`=?, `error`=?, `finished_at`=?, `duration_ms`=? WHERE `id`=?",
		string(status), truncateStr(stdout, 32768), truncateStr(stderr, 32768), errMsg, now, durMs, id,
	)
	return err
}
func (s *MySQLStore) RetryNow(id string) (*Job, error) {
	j, ok := s.GetJob(id)
	if !ok {
		return nil, fmt.Errorf("job %q not found", id)
	}
	if j.Status == StatusRunning {
		return nil, fmt.Errorf("job %q is currently running", id)
	}
	now := time.Now()
	if _, err := s.db.Exec(
		"UPDATE `"+s.tbl("job")+"` SET `status`='pending', `run_at`=?, `error`='' WHERE `id`=?",
		now, id,
	); err != nil {
		return nil, err
	}
	j.Status = StatusPending
	j.RunAt = now
	j.Error = ""
	return j, nil
}

func (s *MySQLStore) GetJob(id string) (*Job, bool) {
	return scanJob(s.db.QueryRow(
		"SELECT `id`,`queue`,`executor`,`handler`,`args_json`,`unique_key`,`partition_key`,`status`,`attempts`,`max_retries`,`retry_delays_json`,`timeout_sec`,`run_at`,`created_at`,`started_at`,`finished_at`,`duration_ms`,`stdout`,`stderr`,`error` FROM `"+s.tbl("job")+"` WHERE `id` = ?",
		id,
	))
}

func (s *MySQLStore) ListJobs(queue string, status JobStatus, limit int) []*Job {
	if limit <= 0 {
		limit = 100
	}
	query := "SELECT `id`,`queue`,`executor`,`handler`,`args_json`,`unique_key`,`partition_key`,`status`,`attempts`,`max_retries`,`retry_delays_json`,`timeout_sec`,`run_at`,`created_at`,`started_at`,`finished_at`,`duration_ms`,`stdout`,`stderr`,`error` FROM `" + s.tbl("job") + "` WHERE 1=1"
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
	var argsRaw, retryRaw sql.NullString
	var enabled int
	var lastAt, nextAt sql.NullTime
	if err := sc.Scan(
		&c.ID, &c.Name, &c.Expr, &c.Queue, &c.Executor, &c.Handler,
		&argsRaw, &c.PartitionKey, &c.TimeoutSec, &retryRaw, &enabled, &lastAt, &nextAt,
	); err != nil {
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
	var j Job
	var statusStr string
	var argsRaw, retryRaw, stdout, stderr, errStr sql.NullString
	var startedAt, finishedAt sql.NullTime
	if err := sc.Scan(
		&j.ID, &j.Queue, &j.Executor, &j.Handler, &argsRaw,
		&j.UniqueKey, &j.PartitionKey, &statusStr, &j.Attempts, &j.MaxRetries,
		&retryRaw, &j.TimeoutSec, &j.RunAt, &j.CreatedAt, &startedAt, &finishedAt,
		&j.DurationMs, &stdout, &stderr, &errStr,
	); err != nil {
		return nil, false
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
	return &j, true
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

// Interrupt returns a running claim to pending without consuming its attempt.
func (s *MySQLStore) Interrupt(id string) error {
	_, err := s.db.Exec("UPDATE `"+s.tbl("job")+"` SET `status`='pending', `attempts`=GREATEST(`attempts`-1,0), `started_at`=NULL WHERE `id`=? AND `status`='running'", id)
	return err
}

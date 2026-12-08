package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/plinth-lab/taskd/internal/cron"
	"github.com/plinth-lab/taskd/internal/engine"
	"github.com/plinth-lab/taskd/internal/server"
	"github.com/plinth-lab/taskd/internal/store"
)

type fileConfig struct {
	Addr          string              `json:"addr"`
	Driver        string              `json:"driver"` // file | mysql | redis
	DataFile      string              `json:"data_file"`
	MySQLDSN      string              `json:"mysql_dsn"`
	TablePrefix   string              `json:"table_prefix"`
	RedisAddr     string              `json:"redis_addr"`
	RedisPassword string              `json:"redis_password"`
	RedisDB       int                 `json:"redis_db"`
	RedisPrefix   string              `json:"redis_prefix"`
	Token         string              `json:"token"`
	PHPBin        string              `json:"php_bin"`
	PHPEntry      string              `json:"php_entry"`
	PHPCommand    string              `json:"php_command"`
	PHPWorkDir    string              `json:"php_work_dir"`
	HTTPBaseURL   string              `json:"http_base_url"`
	Queues        []store.QueueConfig `json:"queues"`
	Crons         []store.CronSpec    `json:"crons"`
}

func main() {
	cfgPath := flag.String("config", "", "path to JSON config file")
	addr := flag.String("addr", "127.0.0.1:8090", "HTTP listen address")
	driver := flag.String("driver", "file", "storage driver: file | mysql | redis")
	dataFile := flag.String("data", "data/taskd-state.json", "persistent state file path (driver=file)")
	mysqlDSN := flag.String("mysql-dsn", "", "MySQL DSN user:pass@tcp(host:port)/db (driver=mysql)")
	redisAddr := flag.String("redis-addr", "127.0.0.1:6379", "Redis host:port (driver=redis)")
	redisPass := flag.String("redis-password", "", "Redis password (driver=redis)")
	redisDB := flag.Int("redis-db", 0, "Redis DB index (driver=redis)")
	phpBin := flag.String("php-bin", "php", "PHP CLI binary")
	phpEntry := flag.String("php-entry", "artisan", "PHP CLI entrypoint (e.g. artisan, think, bin/console)")
	phpCmd := flag.String("php-cmd", "task:exec", "PHP CLI command passed before handler (empty to omit)")
	phpCwd := flag.String("php-cwd", "", "PHP project root directory")
	token := flag.String("token", "", "optional X-Taskd-Token auth header")
	flag.Parse()

	fc := fileConfig{
		Addr:          *addr,
		Driver:        *driver,
		DataFile:      *dataFile,
		MySQLDSN:      *mysqlDSN,
		RedisAddr:     *redisAddr,
		RedisPassword: *redisPass,
		RedisDB:       *redisDB,
		Token:         *token,
		PHPBin:        *phpBin,
		PHPEntry:      *phpEntry,
		PHPCommand:    *phpCmd,
		PHPWorkDir:    *phpCwd,
	}
	if *cfgPath != "" {
		raw, err := os.ReadFile(*cfgPath)
		if err != nil {
			log.Fatalf("read config %s: %v", *cfgPath, err)
		}
		if err := json.Unmarshal(raw, &fc); err != nil {
			log.Fatalf("parse config %s: %v", *cfgPath, err)
		}
	}
	if fc.Driver == "" {
		fc.Driver = "file"
	}

	var (
		st  store.Store
		err error
	)
	switch fc.Driver {
	case "file":
		st, err = store.NewFileStore(fc.DataFile, 5000)
	case "mysql":
		st, err = store.NewMySQLStore(fc.MySQLDSN, fc.TablePrefix)
	case "redis":
		st, err = store.NewRedisStore(fc.RedisAddr, fc.RedisPassword, fc.RedisDB, fc.RedisPrefix, 5000)
	default:
		log.Fatalf("unsupported driver %q (expected file|mysql|redis)", fc.Driver)
	}
	if err != nil {
		log.Fatalf("init %s store: %v", fc.Driver, err)
	}
	defer func() { _ = st.Close() }()

	// Ensure default serial & parallel queues exist.
	st.EnsureQueue(store.QueueConfig{Name: "serial_default", Concurrency: 1, TimeoutSec: 300, Description: "默认单进程串行队列"})
	st.EnsureQueue(store.QueueConfig{Name: "parallel_fast", Concurrency: 4, TimeoutSec: 300, Description: "默认多进程并行队列"})
	for _, q := range fc.Queues {
		st.EnsureQueue(q)
	}
	now := time.Now()
	for _, c := range fc.Crons {
		if expr, err := cron.Parse(c.Expr); err == nil {
			c.NextRunAt = expr.Next(now)
			st.UpsertCron(c)
		} else {
			log.Printf("skip invalid cron %q (%s): %v", c.ID, c.Expr, err)
		}
	}

	eng := engine.New(st, engine.Config{
		PHPBin:      fc.PHPBin,
		PHPEntry:    fc.PHPEntry,
		PHPCommand:  fc.PHPCommand,
		PHPWorkDir:  fc.PHPWorkDir,
		HTTPBaseURL: fc.HTTPBaseURL,
		HTTPAuthKey: fc.Token,
	}, nil)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	eng.Start(ctx)

	srv := &http.Server{
		Addr:              fc.Addr,
		Handler:           server.New(st, eng, fc.Token, fc.Driver).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("taskd listening on http://%s (driver=%s, php_cwd=%q)", fc.Addr, fc.Driver, fc.PHPWorkDir)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http serve: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("taskd shutting down...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	eng.Stop()
	log.Println("taskd stopped cleanly")
}

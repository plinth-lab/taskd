// Command taskd configures storage, dispatch, HTTP serving and bounded graceful shutdown.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/plinth-lab/taskd/internal/cron"
	"github.com/plinth-lab/taskd/internal/engine"
	"github.com/plinth-lab/taskd/internal/schedule"
	"github.com/plinth-lab/taskd/internal/server"
	"github.com/plinth-lab/taskd/internal/store"
)

type fileConfig struct {
	Region          string              `json:"region,omitempty"`
	NodeID          string              `json:"node_id,omitempty"`
	Tags            []string            `json:"tags,omitempty"`
	PHPEnv          map[string]string   `json:"php_env,omitempty"`
	Addr            string              `json:"addr"`
	Driver          string              `json:"driver"` // file | mysql | redis
	DataFile        string              `json:"data_file"`
	MySQLDSN        string              `json:"mysql_dsn"`
	TablePrefix     string              `json:"table_prefix"`
	RedisAddr       string              `json:"redis_addr"`
	RedisPassword   string              `json:"redis_password"`
	RedisDB         int                 `json:"redis_db"`
	RedisPrefix     string              `json:"redis_prefix"`
	Token           string              `json:"token"`
	PHPBin          string              `json:"php_bin"`
	PHPEntry        string              `json:"php_entry"`
	PHPCommand      string              `json:"php_command"`
	PHPWorkDir      string              `json:"php_work_dir"`
	HTTPBaseURL     string              `json:"http_base_url"`
	ScheduleFiles   []string            `json:"schedule_files,omitempty"`
	ScheduleCommand []string            `json:"schedule_command,omitempty"`
	Queues          []store.QueueConfig `json:"queues"`
	Crons           []store.CronSpec    `json:"crons"`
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
	token := flag.String("token", "", "X-Taskd-Token authentication secret")
	allowInsecureNoAuth := flag.Bool(
		"allow-insecure-no-auth",
		false,
		"allow a non-loopback listener without a token (local debugging only)",
	)
	region := flag.String("region", "", "execution region (optional)")
	nodeID := flag.String("node-id", "", "routing node ID (defaults to hostname)")
	tags := flag.String("tags", "", "comma-separated routing tags")
	scheduleFiles := flag.String("schedule-file", "", "comma-separated JSON schedule bundle files or globs")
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
	flag.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "region":
			fc.Region = *region
		case "node-id":
			fc.NodeID = *nodeID
		case "tags":
			fc.Tags = nil
			for _, tag := range strings.Split(*tags, ",") {
				if tag = strings.TrimSpace(tag); tag != "" {
					fc.Tags = append(fc.Tags, tag)
				}
			}
		case "schedule-file":
			for _, sf := range strings.Split(*scheduleFiles, ",") {
				if sf = strings.TrimSpace(sf); sf != "" {
					fc.ScheduleFiles = append(fc.ScheduleFiles, sf)
				}
			}
		}
	})
	if fc.Driver == "" {
		fc.Driver = "file"
	}

	// Environment tokens keep container and service-manager secrets out of CLI args.
	if envToken := strings.TrimSpace(os.Getenv("TASKD_TOKEN")); envToken != "" {
		fc.Token = envToken
	}
	fc.Token = strings.TrimSpace(fc.Token)
	if err := server.ValidateListenAddress(fc.Addr, fc.Token); err != nil {
		if !*allowInsecureNoAuth {
			log.Fatal(err)
		}
		log.Printf("SECURITY WARNING: %v (explicitly allowed for local debugging)", err)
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
	if err := st.EnsureQueue(store.QueueConfig{Name: "serial_default", Concurrency: 1, TimeoutSec: 300, Description: "默认单进程串行队列"}); err != nil {
		log.Fatal(err)
	}
	if err := st.EnsureQueue(store.QueueConfig{Name: "parallel_fast", Concurrency: 4, TimeoutSec: 300, Description: "默认多进程并行队列"}); err != nil {
		log.Fatal(err)
	}
	baseDir := ""
	if *cfgPath != "" {
		baseDir = filepath.Dir(*cfgPath)
	}
	reloadSchedules := func() (int, int, error) {
		loaded, loadErr := schedule.Load(schedule.LoadOptions{
			BaseDir:         baseDir,
			WorkDir:         fc.PHPWorkDir,
			Env:             fc.PHPEnv,
			ScheduleFiles:   fc.ScheduleFiles,
			ScheduleCommand: fc.ScheduleCommand,
			InlineQueues:    fc.Queues,
			InlineCrons:     fc.Crons,
		})
		if loadErr != nil {
			return 0, 0, loadErr
		}
		for _, q := range loaded.Queues {
			if err := st.EnsureQueue(q); err != nil {
				return 0, 0, err
			}
		}
		now := time.Now()
		appliedCrons := 0
		for _, c := range loaded.Crons {
			if expr, err := cron.Parse(c.Expr); err == nil {
				c.NextRunAt = expr.Next(now)
				if err := st.UpsertCron(c); err != nil {
					return 0, 0, err
				}
				appliedCrons++
			} else {
				log.Printf("skip invalid cron %q (%s): %v", c.ID, c.Expr, err)
			}
		}
		return len(loaded.Queues), appliedCrons, nil
	}
	if _, _, err := reloadSchedules(); err != nil {
		log.Fatalf("load schedules: %v", err)
	}

	eng := engine.New(st, engine.Config{
		Region:      fc.Region,
		NodeID:      fc.NodeID,
		Tags:        fc.Tags,
		PHPEnv:      fc.PHPEnv,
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

	sighupCh := make(chan os.Signal, 1)
	signal.Notify(sighupCh, syscall.SIGHUP)
	defer signal.Stop(sighupCh)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-sighupCh:
				qCount, cCount, reloadErr := reloadSchedules()
				if reloadErr != nil {
					log.Printf("[taskd] SIGHUP schedule reload failed: %v", reloadErr)
				} else {
					log.Printf("[taskd] SIGHUP reloaded schedules: queues=%d crons=%d", qCount, cCount)
				}
			}
		}
	}()

	apiServer := server.New(st, eng, fc.Token, fc.Driver)
	apiServer.SetScheduleReloader(reloadSchedules)

	srv := &http.Server{
		Addr:              fc.Addr,
		Handler:           apiServer.Handler(),
		ReadTimeout:       30 * time.Second,
		ReadHeaderTimeout: 10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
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
	// Stop dispatch immediately, independently of the HTTP drain deadline.
	stopped := make(chan struct{})
	go func() { eng.Stop(); close(stopped) }()
	_ = srv.Shutdown(shutCtx)
	<-stopped
	log.Println("taskd stopped cleanly")
}

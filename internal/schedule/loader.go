// Package schedule loads and normalizes declarative queue/cron bundles from
// external JSON files (`schedule_files`) or exporter commands (`schedule_command`),
// supporting both standard CronSpec payloads (such as PHP `Schedule::toJson()`)
// and concise declarative `stages` pipelines.
package schedule

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/plinth-lab/taskd/internal/store"
)

const defaultCommandTimeout = 30 * time.Second

// QueueEntry extends store.QueueConfig with the declarative `mode` ("serial"|"parallel")
// emitted by PHP Schedule exporters.
type QueueEntry struct {
	Name        string `json:"name"`
	Mode        string `json:"mode,omitempty"`
	Concurrency int    `json:"concurrency"`
	TimeoutSec  int    `json:"timeout_sec"`
	Description string `json:"description,omitempty"`
}

// CronEntry extends store.CronSpec with optional declarative `stages` sugar so
// multi-stage serial/parallel pipelines can be written directly in JSON without
// manually repeating `executor: "pipeline"` and `args`.
type CronEntry struct {
	ID           string          `json:"id"`
	Name         string          `json:"name"`
	Expr         string          `json:"expr"`
	Queue        string          `json:"queue"`
	Executor     string          `json:"executor"`
	Handler      string          `json:"handler"`
	Args         []any           `json:"args,omitempty"`
	Stages       []any           `json:"stages,omitempty"`
	PartitionKey string          `json:"partition_key,omitempty"`
	TimeoutSec    int      `json:"timeout_sec"`
	RetryDelays   []int    `json:"retry_delays,omitempty"`
	Enabled       *bool    `json:"enabled,omitempty"`
	TargetRegions []string `json:"target_regions,omitempty"`
	TargetNodes   []string `json:"target_nodes,omitempty"`
	TargetTags    []string `json:"target_tags,omitempty"`
	TargetRegion  string   `json:"target_region,omitempty"`
	TargetNode    string   `json:"target_node,omitempty"`
}

// Bundle is the JSON document format exported by PHP Schedule::toJson() or
// authored directly as a standalone schedule file.
type Bundle struct {
	Description string       `json:"description,omitempty"`
	Queues      []QueueEntry `json:"queues,omitempty"`
	Crons       []CronEntry  `json:"crons,omitempty"`
}

// LoadOptions configures how external schedule files and commands are resolved.
type LoadOptions struct {
	// BaseDir is the directory used to resolve relative paths in ScheduleFiles
	// (typically the directory containing the main config.json).
	BaseDir string
	// WorkDir is the working directory for ScheduleCommand (typically php_work_dir).
	WorkDir string
	// Env overlays extra environment variables (e.g. php_env) for ScheduleCommand.
	Env map[string]string
	// ScheduleFiles lists JSON file paths or filepath.Glob patterns.
	ScheduleFiles []string
	// ScheduleCommand is an optional argv command whose stdout emits a Bundle JSON.
	ScheduleCommand []string
	// CommandTimeout caps ScheduleCommand execution time (defaults to 30s).
	CommandTimeout time.Duration
	// InlineQueues and InlineCrons come from the main config.json and take precedence
	// over external bundles when names/IDs collide.
	InlineQueues []store.QueueConfig
	InlineCrons  []store.CronSpec
}

// Result holds the merged, normalized queues and crons ready to be registered.
type Result struct {
	Queues []store.QueueConfig
	Crons  []store.CronSpec
}

// Load resolves all configured schedule files and optional command output, then
// merges them with inline config queues/crons in deterministic order.
func Load(opts LoadOptions) (Result, error) {
	queueOrder := make([]string, 0)
	queueMap := make(map[string]store.QueueConfig)
	cronOrder := make([]string, 0)
	cronMap := make(map[string]store.CronSpec)

	upsertQueue := func(q store.QueueConfig) {
		name := strings.TrimSpace(q.Name)
		if name == "" {
			return
		}
		q.Name = name
		if q.Concurrency <= 0 {
			q.Concurrency = 1
		}
		if q.TimeoutSec <= 0 {
			q.TimeoutSec = 300
		}
		if _, exists := queueMap[name]; !exists {
			queueOrder = append(queueOrder, name)
		}
		queueMap[name] = q
	}

	upsertCron := func(c store.CronSpec) {
		id := strings.TrimSpace(c.ID)
		if id == "" {
			return
		}
		c.ID = id
		if _, exists := cronMap[id]; !exists {
			cronOrder = append(cronOrder, id)
		}
		cronMap[id] = c
	}

	applyBundle := func(b Bundle) {
		for _, qe := range b.Queues {
			upsertQueue(normalizeQueue(qe))
		}
		for i, ce := range b.Crons {
			upsertCron(normalizeCron(ce, i+1))
		}
	}

	// 1. Load external schedule_files (preserving order; glob matches sorted lexicographically).
	expandedFiles, err := expandScheduleFiles(opts.BaseDir, opts.ScheduleFiles)
	if err != nil {
		return Result{}, err
	}
	for _, path := range expandedFiles {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Result{}, fmt.Errorf("read schedule file %s: %w", path, err)
		}
		bundle, err := ParseBundle(raw)
		if err != nil {
			return Result{}, fmt.Errorf("parse schedule file %s: %w", path, err)
		}
		applyBundle(bundle)
	}

	// 2. Optionally run schedule_command (e.g. ["php", "bin/run", "schedules:export"]).
	if len(opts.ScheduleCommand) > 0 {
		raw, err := runScheduleCommand(opts)
		if err != nil {
			return Result{}, err
		}
		bundle, err := ParseBundle(raw)
		if err != nil {
			return Result{}, fmt.Errorf("parse schedule_command output: %w", err)
		}
		applyBundle(bundle)
	}

	// 3. Apply inline config queues/crons last so explicit config.json entries override bundles.
	for _, q := range opts.InlineQueues {
		upsertQueue(q)
	}
	for _, c := range opts.InlineCrons {
		upsertCron(c)
	}

	res := Result{
		Queues: make([]store.QueueConfig, 0, len(queueOrder)),
		Crons:  make([]store.CronSpec, 0, len(cronOrder)),
	}
	for _, name := range queueOrder {
		res.Queues = append(res.Queues, queueMap[name])
	}
	for _, id := range cronOrder {
		res.Crons = append(res.Crons, cronMap[id])
	}
	return res, nil
}

// ParseBundle decodes a JSON schedule bundle (compatible with PHP Schedule::toJson()).
func ParseBundle(raw []byte) (Bundle, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return Bundle{}, fmt.Errorf("empty schedule JSON payload")
	}
	var b Bundle
	if err := json.Unmarshal(trimmed, &b); err != nil {
		return Bundle{}, err
	}
	return b, nil
}

func expandScheduleFiles(baseDir string, patterns []string) ([]string, error) {
	var files []string
	seen := make(map[string]struct{})
	for _, pattern := range patterns {
		p := strings.TrimSpace(pattern)
		if p == "" {
			continue
		}
		if !filepath.IsAbs(p) && baseDir != "" {
			p = filepath.Join(baseDir, p)
		}
		if strings.ContainsAny(p, "*?[") {
			matches, err := filepath.Glob(p)
			if err != nil {
				return nil, fmt.Errorf("invalid schedule_files pattern %q: %w", pattern, err)
			}
			sort.Strings(matches)
			for _, m := range matches {
				if _, ok := seen[m]; !ok {
					seen[m] = struct{}{}
					files = append(files, m)
				}
			}
			continue
		}
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			files = append(files, p)
		}
	}
	return files, nil
}

func runScheduleCommand(opts LoadOptions) ([]byte, error) {
	argv := opts.ScheduleCommand
	if len(argv) == 0 || strings.TrimSpace(argv[0]) == "" {
		return nil, fmt.Errorf("schedule_command executable is empty")
	}
	timeout := opts.CommandTimeout
	if timeout <= 0 {
		timeout = defaultCommandTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	if opts.WorkDir != "" {
		cmd.Dir = opts.WorkDir
	}
	cmd.Env = sanitizedScheduleEnv(opts.Env)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		errMsg := strings.TrimSpace(stderr.String())
		if errMsg != "" {
			return nil, fmt.Errorf("schedule_command %v failed: %w (stderr: %s)", argv, err, errMsg)
		}
		return nil, fmt.Errorf("schedule_command %v failed: %w", argv, err)
	}
	return stdout.Bytes(), nil
}

func normalizeQueue(qe QueueEntry) store.QueueConfig {
	concurrency := qe.Concurrency
	if strings.EqualFold(strings.TrimSpace(qe.Mode), "serial") {
		concurrency = 1
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	timeoutSec := qe.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = 300
	}
	return store.QueueConfig{
		Name:        strings.TrimSpace(qe.Name),
		Concurrency: concurrency,
		TimeoutSec:  timeoutSec,
		Description: strings.TrimSpace(qe.Description),
	}
}

func normalizeCron(ce CronEntry, seq int) store.CronSpec {
	id := strings.TrimSpace(ce.ID)
	if id == "" {
		id = fmt.Sprintf("schedule_cron_%d", seq)
	}
	name := strings.TrimSpace(ce.Name)
	if name == "" {
		name = id
	}
	enabled := true
	if ce.Enabled != nil {
		enabled = *ce.Enabled
	}
	timeoutSec := ce.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = 300
	}
	executor := strings.TrimSpace(ce.Executor)
	handler := strings.TrimSpace(ce.Handler)
	args := ce.Args
	partitionKey := strings.TrimSpace(ce.PartitionKey)

	// Declarative `stages` sugar compiles directly into the native `pipeline` executor.
	if len(ce.Stages) > 0 {
		executor = "pipeline"
		args = ce.Stages
		if handler == "" {
			handler = fmt.Sprintf("pipeline(%d stages)", len(ce.Stages))
		}
		if partitionKey == "" {
			partitionKey = "cron:" + id
		}
	}

	targetRegions := append([]string(nil), ce.TargetRegions...)
	if r := strings.TrimSpace(ce.TargetRegion); r != "" {
		targetRegions = append(targetRegions, r)
	}
	targetNodes := append([]string(nil), ce.TargetNodes...)
	if n := strings.TrimSpace(ce.TargetNode); n != "" {
		targetNodes = append(targetNodes, n)
	}

	return store.CronSpec{
		TargetRegions: targetRegions,
		TargetNodes:   targetNodes,
		TargetTags:    ce.TargetTags,
		ID:            id,
		Name:          name,
		Expr:          strings.TrimSpace(ce.Expr),
		Queue:         strings.TrimSpace(ce.Queue),
		Executor:      executor,
		Handler:       handler,
		Args:          args,
		PartitionKey:  partitionKey,
		TimeoutSec:    timeoutSec,
		RetryDelays:   ce.RetryDelays,
		Enabled:       enabled,
	}
}

var blockedScheduleEnvKeys = map[string]struct{}{
	"TASKD_TOKEN":          {},
	"TASKD_REDIS_PASSWORD": {},
	"TASKD_MYSQL_DSN":      {},
	"TASKD_HTTP_AUTH_KEY":  {},
	"DECKCORE_TASKD_TOKEN": {},
}

// sanitizedScheduleEnv strips taskd admin credentials before launching schedule_command subprocesses.
func sanitizedScheduleEnv(extra map[string]string) []string {
	parent := os.Environ()
	env := make([]string, 0, len(parent)+len(extra))
	for _, entry := range parent {
		key := entry
		if idx := strings.IndexByte(entry, '='); idx >= 0 {
			key = entry[:idx]
		}
		if _, blocked := blockedScheduleEnvKeys[strings.ToUpper(strings.TrimSpace(key))]; blocked {
			continue
		}
		env = append(env, entry)
	}
	for k, v := range extra {
		if _, blocked := blockedScheduleEnvKeys[strings.ToUpper(strings.TrimSpace(k))]; blocked {
			continue
		}
		env = append(env, k+"="+v)
	}
	return env
}

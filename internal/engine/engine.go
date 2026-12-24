// Package engine schedules jobs and runs isolated, bounded executors with lease-aware completion.
package engine

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/plinth-lab/taskd/internal/cron"
	"github.com/plinth-lab/taskd/internal/store"
)

type Config struct {
	Region              string
	NodeID              string
	Tags                []string
	PHPEnv              map[string]string
	PHPBin              string
	PHPEntry            string // CLI entrypoint script (e.g. artisan, think, bin/console, bin/worker.php)
	PHPCommand          string // optional sub-command before handler (e.g. task:exec)
	PHPWorkDir          string
	HTTPBaseURL         string
	HTTPAuthKey         string
	PollInterval        time.Duration
	LeaseRenewInterval  time.Duration // optional; defaults to 30s
	ShutdownGracePeriod time.Duration // defaults to 10s
	LeaseTTL            time.Duration // optional; defaults to 90s
}

type ExecResult struct {
	Stdout  string
	Stderr  string
	Err     error
	NoRetry bool
}

// Executor runs a single claimed job. Can be replaced in tests.
type Executor interface {
	Execute(ctx context.Context, job *store.Job) ExecResult
}

type Engine struct {
	startedAt time.Time
	store     store.Store
	cfg       Config
	executor  Executor

	mu                   sync.Mutex
	running              bool
	cancel               context.CancelFunc
	executionCtx         context.Context
	executionCancel      context.CancelFunc
	wg                   sync.WaitGroup
	queueWorkers         map[string]bool
	activePartitions     map[string]map[string]bool // queue -> partitionKey -> active
	notifyCh             chan struct{}
	lastTargetCronMinute int64
	lastCronMinute       int64
	isCronLeader         bool
}

func New(st store.Store, cfg Config, customExec Executor) *Engine {
	cfg = copyNodeConfig(cfg)
	if target, ok := st.(store.NodeConfigurer); ok {
		target.SetNodeIdentity(store.NodeIdentity{NodeID: cfg.NodeID, Region: cfg.Region, Tags: cfg.Tags})
	}
	if cfg.PHPBin == "" {
		cfg.PHPBin = "php"
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 200 * time.Millisecond
	}
	if customExec == nil {
		transport := &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 128,
			IdleConnTimeout:     90 * time.Second,
		}
		customExec = &DefaultExecutor{cfg: cfg, client: &http.Client{Transport: transport, CheckRedirect: checkRedirect}}
	}
	return &Engine{
		startedAt:        time.Now(),
		store:            st,
		cfg:              cfg,
		executor:         customExec,
		queueWorkers:     make(map[string]bool),
		activePartitions: make(map[string]map[string]bool),
		notifyCh:         make(chan struct{}, 64),
	}
}

func (e *Engine) Start(parent context.Context) {
	e.mu.Lock()
	if e.running {
		e.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	e.cancel = cancel
	e.executionCtx, e.executionCancel = context.WithCancel(context.Background())
	e.running = true
	e.mu.Unlock()

	e.startHeartbeat(ctx)
	e.syncQueueWorkers(ctx)

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		e.cronLoop(ctx)
	}()

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				e.syncQueueWorkers(ctx)
			}
		}
	}()

	if coord, ok := e.store.(store.StaleJobRecoverer); ok {
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			ticker := time.NewTicker(30 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if coord.RecoverStaleRunningJobs() > 0 {
						e.Notify()
					}
				}
			}
		}()
	}
}

func (e *Engine) IsCronLeader() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.isCronLeader
}

func (e *Engine) NodeID() string {
	return e.cfg.NodeID
}

func (e *Engine) Stop() {
	e.mu.Lock()
	if !e.running {
		e.mu.Unlock()
		return
	}
	cancel := e.cancel
	e.running = false
	e.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	grace := e.cfg.ShutdownGracePeriod
	if grace <= 0 {
		grace = 10 * time.Second
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		e.executionCancel()
		<-done
	}
	e.executionCancel()
}

func (e *Engine) Notify() {
	select {
	case e.notifyCh <- struct{}{}:
	default:
	}
}

func (e *Engine) syncQueueWorkers(ctx context.Context) {
	var names []string
	if lister, ok := e.store.(store.QueueConfigLister); ok {
		cfgs := lister.ListQueueConfigs()
		names = make([]string, 0, len(cfgs))
		for _, q := range cfgs {
			names = append(names, q.Name)
		}
	} else {
		queues := e.store.ListQueues()
		names = make([]string, 0, len(queues))
		for _, q := range queues {
			names = append(names, q.Name)
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, qName := range names {
		if e.queueWorkers[qName] {
			continue
		}
		e.queueWorkers[qName] = true
		if e.activePartitions[qName] == nil {
			e.activePartitions[qName] = make(map[string]bool)
		}
		name := qName
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			e.runQueueDispatcher(ctx, name)
		}()
	}
}

func (e *Engine) runQueueDispatcher(ctx context.Context, queueName string) {
	ticker := time.NewTicker(e.cfg.PollInterval)
	defer ticker.Stop()

	var (
		inflightMu sync.Mutex
		inflight   int
	)

	tryDispatch := func() {
		qCfg, ok := e.store.GetQueue(queueName)
		if !ok || qCfg.Paused {
			return
		}
		maxConc := qCfg.Concurrency
		if maxConc <= 0 {
			maxConc = 1
		}
		for {
			if ctx.Err() != nil {
				return
			}
			inflightMu.Lock()
			if inflight >= maxConc {
				inflightMu.Unlock()
				return
			}
			inflightMu.Unlock()

			e.mu.Lock()
			partCopy := make(map[string]bool, len(e.activePartitions[queueName]))
			for k, v := range e.activePartitions[queueName] {
				if v {
					partCopy[k] = true
				}
			}
			job, err := e.store.ClaimNext(queueName, time.Now(), partCopy)
			if err != nil {
				log.Printf("claim queue=%s: %v", queueName, err)
			}
			if job == nil {
				e.mu.Unlock()
				return
			}
			if job.PartitionKey != "" {
				e.activePartitions[queueName][job.PartitionKey] = true
			}
			e.mu.Unlock()

			inflightMu.Lock()
			inflight++
			inflightMu.Unlock()

			e.wg.Add(1)
			go func(j *store.Job, defaultTimeout int) {
				defer e.wg.Done()
				defer func() {
					if j.PartitionKey != "" {
						e.mu.Lock()
						delete(e.activePartitions[queueName], j.PartitionKey)
						e.mu.Unlock()
					}
					inflightMu.Lock()
					inflight--
					inflightMu.Unlock()
					e.Notify()
				}()
				e.executeJob(e.executionCtx, j, defaultTimeout)
			}(job, qCfg.TimeoutSec)
		}
	}

	for {
		tryDispatch()
		select {
		case <-ctx.Done():
			return
		case <-e.notifyCh:
		case <-ticker.C:
		}
	}
}

func (e *Engine) executeJob(parent context.Context, job *store.Job, defaultTimeout int) {
	timeoutSec := job.TimeoutSec
	if timeoutSec <= 0 {
		timeoutSec = defaultTimeout
	}
	if timeoutSec <= 0 {
		timeoutSec = 300
	}
	ctx, cancel := context.WithTimeout(parent, time.Duration(timeoutSec)*time.Second)
	defer cancel()

	// Periodically renew the distributed execution lease while the job is running.
	// If lease ownership is lost (e.g. network partition / GC pause), immediately cancel
	// execution and skip Complete() so this stale worker cannot overwrite the new owner's state.
	var leaseLost atomic.Bool
	var renew func(time.Duration) error
	if leases, ok := e.store.(store.ClaimLeases); ok {
		renew = func(ttl time.Duration) error { return leases.RenewClaimLease(job, ttl) }
	} else if coord, ok := e.store.(store.ClusterCoordinator); ok {
		renew = func(ttl time.Duration) error { return coord.RenewJobLease(job.ID, ttl) }
	}
	if renew != nil {
		renewInterval := e.cfg.LeaseRenewInterval
		if renewInterval <= 0 {
			renewInterval = 30 * time.Second
		}
		leaseTTL := e.cfg.LeaseTTL
		if leaseTTL <= 0 {
			leaseTTL = 90 * time.Second
		}
		leaseDone := make(chan struct{})
		defer close(leaseDone)
		go func() {
			ticker := time.NewTicker(renewInterval)
			defer ticker.Stop()
			consecutiveErr := 0
			for {
				select {
				case <-leaseDone:
					return
				case <-ctx.Done():
					return
				case <-ticker.C:
					err := renew(leaseTTL)
					if err == nil {
						consecutiveErr = 0
						continue
					}
					if errors.Is(err, store.ErrLeaseLost) {
						log.Printf("[taskd] lease lost for job=%s node=%s; cancelling local execution", job.ID, e.NodeID())
						leaseLost.Store(true)
						cancel()
						return
					}
					consecutiveErr++
					log.Printf("[taskd] lease renew error (%d/3) for job=%s node=%s: %v", consecutiveErr, job.ID, e.NodeID(), err)
					if consecutiveErr >= 3 {
						log.Printf("[taskd] lease renew failed 3 times for job=%s; cancelling local execution to prevent split-brain", job.ID)
						leaseLost.Store(true)
						cancel()
						return
					}
				}
			}
		}()
	}

	res := e.executor.Execute(ctx, job)
	if leaseLost.Load() {
		log.Printf("[taskd] skipping Complete() for job=%s because execution lease was lost", job.ID)
		return
	}
	if parent.Err() != nil {
		var err error
		if leases, ok := e.store.(store.ClaimLeases); ok {
			err = leases.InterruptClaim(job)
		} else {
			err = e.store.Interrupt(job.ID)
		}
		if err != nil {
			log.Printf("release interrupted job=%s: %v", job.ID, err)
		}
		return
	}
	if res.Err == nil && ctx.Err() != nil {
		res.Err = ctx.Err()
	}
	if res.Err == nil {
		e.complete(job, store.StatusSucceeded, res.Stdout, res.Stderr, "", time.Time{})
		return
	}

	errMsg := res.Err.Error()
	// Decide retry vs dead-letter; NoRetry skips retries immediately.
	if !res.NoRetry && job.Attempts <= job.MaxRetries {
		delaySec := e.retryDelayForAttempt(job)
		nextAt := time.Now().Add(time.Duration(delaySec) * time.Second)
		e.complete(job, store.StatusPending, res.Stdout, res.Stderr, errMsg, nextAt)
		return
	}
	e.complete(job, store.StatusDead, res.Stdout, res.Stderr, errMsg, time.Time{})
}

// complete reports storage failures instead of treating an uncommitted result as durable.
func (e *Engine) complete(job *store.Job, status store.JobStatus, stdout, stderr, errMsg string, next time.Time) {
	var err error
	if leases, ok := e.store.(store.ClaimLeases); ok {
		err = leases.CompleteClaim(job, status, stdout, stderr, errMsg, next)
	} else {
		err = e.store.Complete(job.ID, status, stdout, stderr, errMsg, next)
	}
	if err != nil {
		log.Printf("complete job=%s: %v", job.ID, err)
	}
}

func (e *Engine) retryDelayForAttempt(job *store.Job) int {
	idx := job.Attempts - 1
	if idx >= 0 && idx < len(job.RetryDelays) && job.RetryDelays[idx] > 0 {
		return job.RetryDelays[idx]
	}
	// Default exponential backoff: 5s, 15s, 45s...
	d := 5
	for i := 0; i < idx; i++ {
		d *= 3
		if d > 600 {
			d = 600
			break
		}
	}
	return d
}

func (e *Engine) cronLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	coord, hasCoord := e.store.(store.ClusterCoordinator)
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			leader := true
			if hasCoord {
				leader = coord.AcquireCronLeader(ctx, 15*time.Second)
			}
			e.mu.Lock()
			e.isCronLeader = leader
			e.mu.Unlock()
			e.scheduleCronTick(now)
		}
	}
}

func (e *Engine) tickCrons(now time.Time) {
	e.tickCronModes(now, true, true)
}

func (e *Engine) tickCronModes(now time.Time, global, targeted bool) {
	for _, spec := range e.store.ListCrons() {
		if (spec.Affinity().Empty() && !global) || (!spec.Affinity().Empty() && !targeted) {
			continue
		}
		if !spec.Enabled || !e.shouldScheduleCron(spec) {
			continue
		}
		expr, err := cron.Parse(spec.Expr)
		if err != nil {
			continue
		}
		if expr.Matches(now) {
			if _, err := e.TriggerCron(spec, now); err != nil {
				log.Printf("trigger cron=%s: %v", spec.ID, err)
			}
		}
	}
}

func (e *Engine) TriggerCron(spec store.CronSpec, now time.Time) (*store.Job, error) {
	if now.IsZero() {
		now = time.Now()
	}
	if expr, err := cron.Parse(spec.Expr); err == nil {
		spec.LastRunAt = now
		spec.NextRunAt = expr.Next(now)
		if err := e.store.UpsertCron(spec); err != nil {
			return nil, err
		}
	}
	job, err := e.store.Enqueue(&store.Job{
		TargetRegions: append([]string(nil), spec.TargetRegions...),
		TargetNodes:   append([]string(nil), spec.TargetNodes...),
		TargetTags:    append([]string(nil), spec.TargetTags...),
		Queue:         spec.Queue,
		Executor:      spec.Executor,
		Handler:       spec.Handler,
		Args:          spec.Args,
		UniqueKey:     fmt.Sprintf("cron:%s:%d", spec.ID, now.Unix()/60),
		PartitionKey:  spec.PartitionKey,
		TimeoutSec:    spec.TimeoutSec,
		RetryDelays:   spec.RetryDelays,
	})
	if err != nil {
		return nil, err
	}
	e.Notify()
	return job, nil
}

// DefaultExecutor supports php-cli, http, and shell executors with process-group timeout kill.
type DefaultExecutor struct {
	cfg    Config
	client *http.Client
}

func (d *DefaultExecutor) Execute(ctx context.Context, job *store.Job) ExecResult {
	switch job.Executor {
	case "", "php-cli":
		return d.execPHPCLI(ctx, job)
	case "http":
		return d.execHTTP(ctx, job)
	case "shell":
		return d.execShell(ctx, job)
	case "pipeline":
		return d.execPipeline(ctx, job)
	default:
		return ExecResult{Err: fmt.Errorf("unsupported executor %q", job.Executor)}
	}
}

type pipelineStep struct {
	Executor string         `json:"executor"`
	Handler  string         `json:"handler"`
	Args     []any          `json:"args,omitempty"`
	Chain    []pipelineStep `json:"chain,omitempty"`
}

// execPipeline executes stages sequentially; within each stage all branches run in parallel.
// A branch may contain a single step or a sequential `chain` of steps.
func (d *DefaultExecutor) execPipeline(ctx context.Context, job *store.Job) ExecResult {
	raw, err := json.Marshal(job.Args)
	if err != nil {
		return ExecResult{Err: fmt.Errorf("marshal pipeline stages: %w", err)}
	}
	var stages [][]pipelineStep
	if err := json.Unmarshal(raw, &stages); err != nil {
		return ExecResult{Err: fmt.Errorf("invalid pipeline stages: %w", err)}
	}
	if len(stages) == 0 {
		return ExecResult{Err: fmt.Errorf("pipeline has no stages")}
	}

	var allOut strings.Builder
	var allErr strings.Builder

	for stageIdx, branches := range stages {
		if ctx.Err() != nil {
			return ExecResult{Stdout: allOut.String(), Stderr: allErr.String(), Err: ctx.Err()}
		}
		type branchRes struct {
			label   string
			stdout  string
			stderr  string
			err     error
			noRetry bool
		}
		results := make([]branchRes, len(branches))
		var wg sync.WaitGroup
		for bi, br := range branches {
			wg.Add(1)
			go func(idx int, branch pipelineStep) {
				defer wg.Done()
				steps := []pipelineStep{branch}
				if len(branch.Chain) > 0 {
					steps = branch.Chain
				}
				var bOut, bErr strings.Builder
				labels := make([]string, 0, len(steps))
				for si, st := range steps {
					labels = append(labels, st.Handler)
					subJob := &store.Job{
						ID:         fmt.Sprintf("%s_s%d_b%d_%d", job.ID, stageIdx+1, idx+1, si+1),
						Queue:      job.Queue,
						Executor:   st.Executor,
						Handler:    st.Handler,
						Args:       st.Args,
						TimeoutSec: job.TimeoutSec,
					}
					r := d.Execute(ctx, subJob)
					if r.Stdout != "" {
						bOut.WriteString(r.Stdout)
						if !strings.HasSuffix(r.Stdout, "\n") {
							bOut.WriteString("\n")
						}
					}
					if r.Stderr != "" {
						bErr.WriteString(r.Stderr)
						if !strings.HasSuffix(r.Stderr, "\n") {
							bErr.WriteString("\n")
						}
					}
					if r.Err != nil {
						results[idx] = branchRes{
							label:   strings.Join(labels, " -> "),
							stdout:  bOut.String(),
							stderr:  bErr.String(),
							err:     fmt.Errorf("stage %d [%s]: %w", stageIdx+1, st.Handler, r.Err),
							noRetry: r.NoRetry,
						}
						return
					}
				}
				results[idx] = branchRes{
					label:  strings.Join(labels, " -> "),
					stdout: bOut.String(),
					stderr: bErr.String(),
				}
			}(bi, br)
		}
		wg.Wait()

		var stageErrs []string
		noRetry := false
		for _, r := range results {
			noRetry = noRetry || r.noRetry
			if r.stdout != "" {
				fmt.Fprintf(&allOut, "[Stage %d | %s]\n%s", stageIdx+1, r.label, r.stdout)
			}
			if r.stderr != "" {
				fmt.Fprintf(&allErr, "[Stage %d | %s]\n%s", stageIdx+1, r.label, r.stderr)
			}
			if r.err != nil {
				stageErrs = append(stageErrs, r.err.Error())
			}
		}
		if len(stageErrs) > 0 {
			return ExecResult{
				Stdout:  allOut.String(),
				Stderr:  allErr.String(),
				Err:     fmt.Errorf("%s", strings.Join(stageErrs, "; ")),
				NoRetry: noRetry,
			}
		}
	}

	return ExecResult{Stdout: allOut.String(), Stderr: allErr.String()}
}

func (d *DefaultExecutor) execPHPCLI(ctx context.Context, job *store.Job) ExecResult {
	args := job.Args
	if args == nil {
		args = []any{}
	}
	argsJSON, _ := json.Marshal(args)
	argsB64 := base64.StdEncoding.EncodeToString(argsJSON)
	entry := d.cfg.PHPEntry
	if entry == "" {
		entry = "artisan"
	}
	cliArgs := []string{entry}
	if d.cfg.PHPCommand != "" {
		cliArgs = append(cliArgs, d.cfg.PHPCommand)
	}
	cliArgs = append(
		cliArgs,
		job.Handler,
		"--args-base64="+argsB64,
		"--job-id="+job.ID,
	)
	cmd := exec.CommandContext(ctx, d.cfg.PHPBin, cliArgs...)
	cmd.Env = d.childEnvironment()
	if d.cfg.PHPWorkDir != "" {
		cmd.Dir = d.cfg.PHPWorkDir
	}
	return runCommandWithGroupKill(ctx, cmd)
}

func (d *DefaultExecutor) execShell(ctx context.Context, job *store.Job) ExecResult {
	cmd := exec.CommandContext(ctx, "sh", "-c", job.Handler)
	cmd.Env = d.childEnvironment()
	if d.cfg.PHPWorkDir != "" {
		cmd.Dir = d.cfg.PHPWorkDir
	}
	return runCommandWithGroupKill(ctx, cmd)
}

func (d *DefaultExecutor) execHTTP(ctx context.Context, job *store.Job) ExecResult {
	url := job.Handler
	if d.cfg.HTTPBaseURL != "" && len(url) > 0 && url[0] == '/' {
		url = d.cfg.HTTPBaseURL + url
	}
	body, _ := json.Marshal(map[string]any{
		"job_id":  job.ID,
		"queue":   job.Queue,
		"handler": job.Handler,
		"args":    job.Args,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return ExecResult{Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	if d.cfg.HTTPAuthKey != "" {
		req.Header.Set("X-Taskd-Token", d.cfg.HTTPAuthKey)
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return ExecResult{Err: err}
	}
	defer resp.Body.Close()
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 65536))
	if readErr == nil {
		// Drain without retaining more bytes, and verify the complete response reached EOF.
		_, readErr = io.Copy(io.Discard, resp.Body)
	}
	if ctx.Err() != nil {
		readErr = ctx.Err()
	}
	if readErr != nil {
		return ExecResult{Stdout: string(raw), Err: fmt.Errorf("read http response: %w", readErr)}
	}
	if resp.StatusCode >= 400 {
		noRetry := resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnprocessableEntity || resp.Header.Get("X-Taskd-No-Retry") == "1"
		return ExecResult{Stdout: string(raw), Err: fmt.Errorf("http status %d", resp.StatusCode), NoRetry: noRetry}
	}
	return ExecResult{Stdout: string(raw)}
}

// checkRedirect strips management credentials whenever the redirect chain changes origin.
func checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return fmt.Errorf("stopped after 10 redirects")
	}
	for _, previous := range via {
		if !strings.EqualFold(previous.URL.Scheme, req.URL.Scheme) ||
			!strings.EqualFold(previous.URL.Host, req.URL.Host) {
			req.Header.Del("X-Taskd-Token")
			break
		}
	}
	return nil
}

// cappedBuffer retains only the output prefix while acknowledging all bytes to keep pipes draining.
type cappedBuffer struct{ data []byte }

func (b *cappedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	remaining := 32*1024 - len(b.data)
	if remaining > 0 {
		if len(p) > remaining {
			p = p[:remaining]
		}
		b.data = append(b.data, p...)
	}
	return n, nil
}

func (b *cappedBuffer) String() string { return string(b.data) }

func runCommandWithGroupKill(ctx context.Context, cmd *exec.Cmd) ExecResult {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// Configure cancellation before Start: CommandContext must never kill only the leader
	// while its children keep running or hold stdout/stderr pipes open.
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = 3 * time.Second
	var stdout, stderr cappedBuffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	noRetry := false
	if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() == 64 {
		noRetry = true
	}
	return ExecResult{Stdout: stdout.String(), Stderr: stderr.String(), Err: err, NoRetry: noRetry}
}

// Reliability tests use real child processes, HTTP servers and engine dispatch to reproduce failures.
package engine

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/plinth-lab/taskd/internal/store"
)

func defaultExecutor(cfg Config) *DefaultExecutor {
	return New(nil, cfg, nil).executor.(*DefaultExecutor)
}

func TestHTTPResponseFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		size   int
		cancel bool
	}{
		{"short-truncated", 3, false}, {"long-truncated", 70000, false}, {"timeout", 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := newPipeHTTPServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", strconv.Itoa(tc.size+10))
				w.WriteHeader(200)
				_, _ = w.Write([]byte(strings.Repeat("x", tc.size)))
				w.(http.Flusher).Flush()
				if tc.cancel {
					<-r.Context().Done()
				}
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			d := defaultExecutor(Config{})
			d.client.Transport = srv.transport()
			result := d.Execute(ctx, &store.Job{Executor: "http", Handler: srv.URL})
			if result.Err == nil {
				t.Fatal("incomplete response succeeded")
			}
			if len(result.Stdout) > 65536 {
				t.Fatalf("retained %d response bytes", len(result.Stdout))
			}
			if tc.cancel && !errors.Is(result.Err, context.DeadlineExceeded) {
				t.Fatalf("timeout=%v", result.Err)
			}
		})
	}
}

func TestHTTPRedirectCredentials(t *testing.T) {
	var leaked atomic.Bool
	target := newPipeHTTPServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Taskd-Token") != "" {
			leaked.Store(true)
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer target.Close()
	var sameOriginToken atomic.Bool
	source := newPipeHTTPServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			http.Redirect(w, r, "/same", http.StatusTemporaryRedirect)
			return
		}
		sameOriginToken.Store(r.Header.Get("X-Taskd-Token") == "secret")
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	d := defaultExecutor(Config{HTTPAuthKey: "secret"})
	d.client.Transport = source.transportWith(target)
	result := d.Execute(context.Background(), &store.Job{Executor: "http", Handler: source.URL + "/start"})
	if result.Err != nil || leaked.Load() || !sameOriginToken.Load() {
		t.Fatalf("redirect=%v leak=%v sameOrigin=%v", result.Err, leaked.Load(), sameOriginToken.Load())
	}
	// Exercise scheme and hostname changes independently of the transport.
	for _, next := range []string{"https://host:80/a", "http://other:80/a", "http://host:81/a"} {
		previous, _ := http.NewRequest("GET", "http://host:80/a", nil)
		req, _ := http.NewRequest("GET", next, nil)
		req.Header.Set("X-Taskd-Token", "secret")
		if err := checkRedirect(req, []*http.Request{previous}); err != nil {
			t.Fatal(err)
		}
		if req.Header.Get("X-Taskd-Token") != "" {
			t.Fatalf("credential retained on %s", next)
		}
	}
}

func TestCommandBoundedOutputAndExit64(t *testing.T) {
	d := defaultExecutor(Config{})
	result := d.Execute(context.Background(), &store.Job{Executor: "shell", Handler: "head -c 1000000 /dev/zero; head -c 1000000 /dev/zero >&2"})
	if result.Err != nil || len(result.Stdout) != 32768 || len(result.Stderr) != 32768 {
		t.Fatalf("output lengths=%d/%d err=%v", len(result.Stdout), len(result.Stderr), result.Err)
	}
	result = d.Execute(context.Background(), &store.Job{Executor: "shell", Handler: "exit 64"})
	if result.Err == nil || !result.NoRetry {
		t.Fatalf("exit 64 result=%+v", result)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if result = d.Execute(ctx, &store.Job{Executor: "shell", Handler: "sleep 60"}); !errors.Is(result.Err, context.Canceled) {
		t.Fatalf("cancel before start: %v", result.Err)
	}
}

func TestCommandCancellationKillsProcessGroup(t *testing.T) {
	pidPath := filepath.Join(t.TempDir(), "child.pid")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan ExecResult, 1)
	go func() {
		done <- defaultExecutor(Config{}).Execute(ctx, &store.Job{Executor: "shell", Handler: fmt.Sprintf("sleep 60 & child=$!; echo $child > '%s'; wait", pidPath)})
	}()
	var pid int
	waitUntil(t, 2*time.Second, func() bool {
		raw, err := os.ReadFile(pidPath)
		if err != nil {
			return false
		}
		pid, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
		return pid > 0
	}, "child process starts")
	defer syscall.Kill(pid, syscall.SIGKILL)
	cancel()
	select {
	case result := <-done:
		if !errors.Is(result.Err, context.Canceled) {
			t.Fatalf("cancel=%v", result.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("group kill left output pipe blocked")
	}
	waitUntil(t, 2*time.Second, func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }, "descendant killed")
}

func TestPipelineNoRetryIsAggregated(t *testing.T) {
	for _, chained := range []bool{false, true} {
		t.Run(strconv.FormatBool(chained), func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "succeeded")
			success := map[string]any{"executor": "shell", "handler": "echo ok >> '" + marker + "'"}
			fail := map[string]any{"executor": "shell", "handler": "exit 64"}
			branch := fail
			if chained {
				branch = map[string]any{"chain": []any{success, fail}}
			}
			args := []any{[]any{success}, []any{branch, map[string]any{"executor": "shell", "handler": "exit 1"}}}
			st, _ := store.NewFileStore("", 100)
			if err := st.EnsureQueue(store.QueueConfig{Name: "q"}); err != nil {
				t.Fatal(err)
			}
			job, err := st.Enqueue(&store.Job{Queue: "q", Executor: "pipeline", Handler: "pipeline", Args: args, MaxRetries: 3, RetryDelays: []int{1}})
			if err != nil {
				t.Fatal(err)
			}
			eng := New(st, Config{PollInterval: time.Millisecond}, nil)
			eng.Start(context.Background())
			defer eng.Stop()
			waitUntil(t, 3*time.Second, func() bool {
				j, _ := st.GetJob(job.ID)
				return j.Status == store.StatusDead
			}, "pipeline dead without retry")
			got, _ := st.GetJob(job.ID)
			if got.Attempts != 1 {
				t.Fatalf("pipeline attempts=%d", got.Attempts)
			}
			raw, err := os.ReadFile(marker)
			expected := "ok\n"
			if chained {
				expected += "ok\n"
			}
			if err != nil || string(raw) != expected {
				t.Fatalf("successful steps repeated: %q %v", raw, err)
			}
		})
	}
}

func TestShutdownGraceAndInterruptedRetryBudget(t *testing.T) {
	for _, finishes := range []bool{false, true} {
		t.Run(strconv.FormatBool(finishes), func(t *testing.T) {
			st, _ := store.NewFileStore("", 100)
			if err := st.EnsureQueue(store.QueueConfig{Name: "q", Concurrency: 1}); err != nil {
				t.Fatal(err)
			}
			job, err := st.Enqueue(&store.Job{Queue: "q", Handler: "first", MaxRetries: 0})
			if err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{})
			release := make(chan struct{})
			var calls atomic.Int32
			eng := New(st, Config{PollInterval: time.Millisecond, ShutdownGracePeriod: 100 * time.Millisecond}, &funcExecutor{fn: func(ctx context.Context, _ *store.Job) ExecResult {
				calls.Add(1)
				close(started)
				select {
				case <-ctx.Done():
					return ExecResult{Err: ctx.Err()}
				case <-release:
					return ExecResult{Stdout: "finished"}
				}
			}})
			dispatch, cancel := context.WithCancel(context.Background())
			eng.Start(dispatch)
			defer eng.Stop()
			<-started
			second, err := st.Enqueue(&store.Job{Queue: "q", Handler: "second"})
			if err != nil {
				t.Fatal(err)
			}
			cancel()
			if finishes {
				close(release)
			}
			eng.Stop()
			got, _ := st.GetJob(job.ID)
			want := store.StatusPending
			attempts := 0
			if finishes {
				want = store.StatusSucceeded
				attempts = 1
			}
			if got.Status != want || got.Attempts != attempts {
				t.Fatalf("shutdown result=%+v", got)
			}
			pending, _ := st.GetJob(second.ID)
			if calls.Load() != 1 || pending.Status != store.StatusPending || pending.Attempts != 0 {
				t.Fatalf("dispatched after shutdown: %+v calls=%d", pending, calls.Load())
			}
		})
	}
}

func TestPHPCLIProtocol(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "argv.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	args := []any{"中文", 42.0, map[string]any{"quote": "a'b"}}
	result := defaultExecutor(Config{PHPBin: script, PHPEntry: "entry.php", PHPCommand: "task:exec"}).Execute(context.Background(), &store.Job{ID: "job_test", Executor: "php-cli", Handler: "Export/run", Args: args})
	if result.Err != nil {
		t.Fatal(result.Err)
	}
	lines := strings.Split(strings.TrimSpace(result.Stdout), "\n")
	if len(lines) != 5 || lines[0] != "entry.php" || lines[1] != "task:exec" || lines[2] != "Export/run" || lines[4] != "--job-id=job_test" {
		t.Fatalf("argv=%q", lines)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(lines[3], "--args-base64="))
	expected, _ := json.Marshal(args)
	if err != nil || string(decoded) != string(expected) {
		t.Fatalf("args=%s %v", decoded, err)
	}
}

// pipeHTTPServer runs the real HTTP server/transport over net.Pipe, keeping failure tests
// deterministic and runnable in environments that forbid listening on local sockets.
type pipeListener struct {
	incoming chan net.Conn
	done     chan struct{}
	once     sync.Once
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.incoming:
		return c, nil
	case <-l.done:
		return nil, io.EOF
	}
}
func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}
func (l *pipeListener) Addr() net.Addr { return pipeAddr("pipe") }

type pipeAddr string

func (a pipeAddr) Network() string { return "pipe" }
func (a pipeAddr) String() string  { return string(a) }

type pipeHTTPServer struct {
	URL      string
	listener *pipeListener
	server   *http.Server
}

var pipeServerSeq atomic.Int64

func newPipeHTTPServer(handler http.Handler) *pipeHTTPServer {
	l := &pipeListener{incoming: make(chan net.Conn), done: make(chan struct{})}
	s := &pipeHTTPServer{URL: fmt.Sprintf("http://pipe-%d.test", pipeServerSeq.Add(1)), listener: l, server: &http.Server{Handler: handler}}
	go func() { _ = s.server.Serve(l) }()
	return s
}
func (s *pipeHTTPServer) Close()                     { _ = s.server.Close() }
func (s *pipeHTTPServer) transport() *http.Transport { return s.transportWith() }
func (s *pipeHTTPServer) transportWith(others ...*pipeHTTPServer) *http.Transport {
	servers := append([]*pipeHTTPServer{s}, others...)
	return &http.Transport{DialContext: func(ctx context.Context, _, address string) (net.Conn, error) {
		for _, server := range servers {
			if address != strings.TrimPrefix(server.URL, "http://")+":80" {
				continue
			}
			client, remote := net.Pipe()
			select {
			case server.listener.incoming <- remote:
				return client, nil
			case <-ctx.Done():
				_ = client.Close()
				_ = remote.Close()
				return nil, ctx.Err()
			case <-server.listener.done:
				_ = client.Close()
				_ = remote.Close()
				return nil, io.EOF
			}
		}
		return nil, fmt.Errorf("unexpected origin %s", address)
	}}
}

// TestCommandPipeHelper is invoked in a subprocess to create a child that has escaped
// the original process group but still holds the inherited output pipes open.
func TestCommandPipeHelper(t *testing.T) {
	mode := os.Getenv("TASKD_PIPE_HELPER")
	if mode == "" {
		return
	}
	if mode == "child" {
		time.Sleep(30 * time.Second)
		os.Exit(0)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestCommandPipeHelper$")
	child.Env = append(os.Environ(), "TASKD_PIPE_HELPER=child")
	child.Stdout, child.Stderr = os.Stdout, os.Stderr
	child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := child.Start(); err != nil {
		os.Exit(1)
	}
	if err := os.WriteFile(os.Getenv("TASKD_PIPE_PID"), []byte(strconv.Itoa(child.Process.Pid)), 0600); err != nil {
		os.Exit(2)
	}
	os.Exit(0)
}

func TestEscapedChildCannotBlockOutputForever(t *testing.T) {
	pidPath := filepath.Join(t.TempDir(), "escaped.pid")
	t.Setenv("TASKD_PIPE_HELPER", "leader")
	t.Setenv("TASKD_PIPE_PID", pidPath)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	started := time.Now()
	result := runCommandWithGroupKill(ctx, exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCommandPipeHelper$"))
	raw, err := os.ReadFile(pidPath)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Kill(pid, syscall.SIGKILL)
	if !errors.Is(result.Err, exec.ErrWaitDelay) || time.Since(started) > 6*time.Second {
		t.Fatalf("detached output pipes: elapsed=%s err=%v", time.Since(started), result.Err)
	}
}

func TestHTTPCompleteLargeResponseAndNoRetry(t *testing.T) {
	for _, status := range []int{200, 400, 422, 500} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			srv := newPipeHTTPServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(strings.Repeat("a", 100000)))
			}))
			defer srv.Close()
			d := defaultExecutor(Config{})
			d.client.Transport = srv.transport()
			result := d.Execute(context.Background(), &store.Job{Executor: "http", Handler: srv.URL})
			if len(result.Stdout) != 65536 || (result.Err == nil) != (status == 200) || result.NoRetry != (status == 400 || status == 422) {
				t.Fatalf("status=%d result err=%v NoRetry=%v len=%d", status, result.Err, result.NoRetry, len(result.Stdout))
			}
		})
	}
}

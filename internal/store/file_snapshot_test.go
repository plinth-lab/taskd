// Snapshot tests exercise durable reloads, filesystem faults and in-memory transaction rollback.
package store

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

var errDiskFault = errors.New("injected disk fault")

type faultFS struct {
	osSnapshotFS
	stage string
}
type faultFile struct {
	snapshotFile
	stage string
}
type faultDir struct {
	snapshotDir
	stage string
}

func (f faultFS) openDir(p string) (snapshotDir, error) {
	if f.stage == "open" {
		return nil, errDiskFault
	}
	d, err := f.osSnapshotFS.openDir(p)
	return faultDir{d, f.stage}, err
}
func (f faultFS) readFile(p string) ([]byte, error) {
	if f.stage == "read" {
		return nil, errDiskFault
	}
	return f.osSnapshotFS.readFile(p)
}
func (f faultFS) createTemp(d, p string) (snapshotFile, error) {
	if f.stage == "create" {
		return nil, errDiskFault
	}
	file, err := f.osSnapshotFS.createTemp(d, p)
	return faultFile{file, f.stage}, err
}
func (f faultFS) rename(a, b string) error {
	if f.stage == "rename" {
		return errDiskFault
	}
	return f.osSnapshotFS.rename(a, b)
}
func (f faultFile) Write(b []byte) (int, error) {
	if f.stage == "write" {
		return 0, errDiskFault
	}
	return f.snapshotFile.Write(b)
}
func (f faultFile) Sync() error {
	if f.stage == "sync" {
		return errDiskFault
	}
	return f.snapshotFile.Sync()
}
func (f faultFile) Close() error {
	err := f.snapshotFile.Close()
	if f.stage == "close" {
		return errDiskFault
	}
	return err
}
func (f faultDir) Sync() error {
	if f.stage == "dir-sync" {
		return errDiskFault
	}
	return f.snapshotDir.Sync()
}

func newFileFixture(t *testing.T) *FileStore {
	t.Helper()
	s, err := NewFileStore(filepath.Join(t.TempDir(), "state.json"), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureQueue(QueueConfig{Name: "q"}); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSnapshotIOFailuresRollbackEnqueue(t *testing.T) {
	for _, stage := range []string{"open", "read", "create", "write", "sync", "close", "rename", "dir-sync"} {
		t.Run(stage, func(t *testing.T) {
			s := newFileFixture(t)
			before, err := os.ReadFile(s.path)
			if err != nil {
				t.Fatal(err)
			}
			s.fs = faultFS{stage: stage}
			job, err := s.Enqueue(&Job{Queue: "new", Handler: "work"})
			if job != nil || !errors.Is(err, errDiskFault) {
				t.Fatalf("enqueue=%+v err=%v", job, err)
			}
			if s.seq != 0 || len(s.jobs) != 0 || len(s.order) != 0 || len(s.queues) != 1 {
				t.Fatal("failed enqueue mutated memory")
			}
			files, err := filepath.Glob(filepath.Join(filepath.Dir(s.path), ".taskd-*.tmp"))
			if err != nil || len(files) != 0 {
				t.Fatalf("leaked temporary files: %v %v", files, err)
			}
			after, _ := os.ReadFile(s.path)
			if string(after) != string(before) {
				t.Fatal("failed transaction replaced snapshot")
			}
			s.fs = nil
			if _, err := s.Enqueue(&Job{Queue: "q", Handler: "recovered"}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFileMutationsRollback(t *testing.T) {
	tests := map[string]func(*FileStore, string) error{
		"ensure":      func(s *FileStore, _ string) error { return s.EnsureQueue(QueueConfig{Name: "q", Concurrency: 9}) },
		"pause":       func(s *FileStore, _ string) error { return s.SetQueuePaused("q", true) },
		"cron-upsert": func(s *FileStore, _ string) error { return s.UpsertCron(CronSpec{ID: "c", Handler: "new"}) },
		"cron-delete": func(s *FileStore, _ string) error { return s.DeleteCron("c") },
		"claim": func(s *FileStore, _ string) error {
			_, err := s.ClaimNext("q", time.Now(), nil)
			return err
		},
		"complete": func(s *FileStore, id string) error {
			return s.Complete(id, StatusDead, "out", "err", "failed", time.Time{})
		},
		"retry": func(s *FileStore, id string) error {
			_, err := s.RetryNow(id)
			return err
		},
		"interrupt": func(s *FileStore, id string) error { return s.Interrupt(id) },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			s := newFileFixture(t)
			if err := s.UpsertCron(CronSpec{ID: "c", Handler: "old"}); err != nil {
				t.Fatal(err)
			}
			job, err := s.Enqueue(&Job{Queue: "q", Handler: "work"})
			if err != nil {
				t.Fatal(err)
			}
			if name == "interrupt" {
				if _, err = s.ClaimNext("q", time.Now(), nil); err != nil {
					t.Fatal(err)
				}
			}
			beforeJob, _ := s.GetJob(job.ID)
			beforeQueues := s.ListQueues()
			beforeCrons := s.ListCrons()
			s.fs = faultFS{stage: "rename"}
			if err := mutate(s, job.ID); !errors.Is(err, errDiskFault) {
				t.Fatalf("missing persistence error: %v", err)
			}
			afterJob, _ := s.GetJob(job.ID)
			if !reflect.DeepEqual(beforeJob, afterJob) || !reflect.DeepEqual(beforeQueues, s.ListQueues()) || !reflect.DeepEqual(beforeCrons, s.ListCrons()) {
				t.Fatal("transaction did not rollback")
			}
		})
	}
}

func TestFilePruneRollbackAndDurableReload(t *testing.T) {
	s := newFileFixture(t)
	first, err := s.Enqueue(&Job{Queue: "q", UniqueKey: "k", Handler: "old"})
	if err != nil {
		t.Fatal(err)
	}
	dup, err := s.Enqueue(&Job{Queue: "q", UniqueKey: "k", Handler: "ignored"})
	if err != nil || !dup.Duplicate || dup.ID != first.ID {
		t.Fatalf("active dedup: %+v %v", dup, err)
	}
	if err = s.Complete(first.ID, StatusSucceeded, "ok", "", "", time.Time{}); err != nil {
		t.Fatal(err)
	}
	s.fs = faultFS{stage: "rename"}
	if _, err = s.Enqueue(&Job{Queue: "q", UniqueKey: "k", Handler: "new"}); err == nil {
		t.Fatal("expected error")
	}
	if _, ok := s.GetJob(first.ID); !ok {
		t.Fatal("prune was not rolled back")
	}
	s.fs = nil
	next, err := s.Enqueue(&Job{Queue: "q", UniqueKey: "k", Handler: "new"})
	if err != nil || next.Duplicate || next.ID == first.ID {
		t.Fatalf("terminal dedup: %+v %v", next, err)
	}
	claimed, err := s.ClaimNext("q", time.Now(), nil)
	if err != nil || claimed == nil {
		t.Fatalf("claim: %v", err)
	}
	if err = s.Interrupt(claimed.ID); err != nil {
		t.Fatal(err)
	}
	reloaded, err := NewFileStore(s.path, 100)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := reloaded.GetJob(next.ID)
	if !ok || got.Status != StatusPending || got.Attempts != 0 {
		t.Fatalf("durable release: %+v", got)
	}
	if _, err = s.Enqueue(&Job{Queue: "q", Args: []any{make(chan int)}}); err == nil {
		t.Fatal("unsupported JSON must fail")
	}
}

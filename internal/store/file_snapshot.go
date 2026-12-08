// File snapshot persistence uses fsync and atomic rename; the filesystem boundary is injectable
// so tests exercise real transaction rollback at every I/O failure point.
package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type snapshotFile interface {
	Write([]byte) (int, error)
	Sync() error
	Close() error
	Name() string
}

type snapshotDir interface {
	Sync() error
	Close() error
}

type snapshotFS interface {
	readFile(string) ([]byte, error)
	openDir(string) (snapshotDir, error)
	createTemp(string, string) (snapshotFile, error)
	rename(string, string) error
	remove(string) error
}

type osSnapshotFS struct{}

func (osSnapshotFS) readFile(path string) ([]byte, error)     { return os.ReadFile(path) }
func (osSnapshotFS) openDir(path string) (snapshotDir, error) { return os.Open(path) }
func (osSnapshotFS) createTemp(dir, pattern string) (snapshotFile, error) {
	return os.CreateTemp(dir, pattern)
}
func (osSnapshotFS) rename(old, next string) error { return os.Rename(old, next) }
func (osSnapshotFS) remove(path string) error      { return os.Remove(path) }

func (s *FileStore) persistLocked() error {
	if s.path == "" {
		return nil
	}
	jobs := make([]*Job, 0, len(s.order))
	for _, id := range s.order {
		if j, ok := s.jobs[id]; ok {
			jobs = append(jobs, j)
		}
	}
	data, err := json.MarshalIndent(snapshot{Seq: s.seq, Queues: s.queues, Crons: s.crons, Jobs: jobs}, "", "  ")
	if err != nil {
		return err
	}
	fs := s.fs
	if fs == nil {
		fs = osSnapshotFS{}
	}
	dir, err := fs.openDir(filepath.Dir(s.path))
	if err != nil {
		return err
	}
	defer dir.Close()
	previous, readErr := fs.readFile(s.path)
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return readErr
	}
	if err := replaceSnapshot(fs, s.path, data); err != nil {
		return err
	}
	// A failed directory sync happens after rename. Restore the prior file as well as
	// memory so a normal restart cannot resurrect a write that was reported as failed.
	if err := dir.Sync(); err != nil {
		var rollbackErr error
		if errors.Is(readErr, os.ErrNotExist) {
			rollbackErr = fs.remove(s.path)
		} else {
			rollbackErr = replaceSnapshot(fs, s.path, previous)
		}
		if rollbackErr == nil {
			rollbackErr = dir.Sync()
		}
		if rollbackErr != nil {
			return errors.Join(err, fmt.Errorf("snapshot rollback durability: %w", rollbackErr))
		}
		return err
	}
	return nil
}

// replaceSnapshot stages the complete bytes and syncs them before the atomic rename.
func replaceSnapshot(fs snapshotFS, path string, data []byte) error {
	f, err := fs.createTemp(filepath.Dir(path), ".taskd-*.tmp")
	if err != nil {
		return err
	}
	defer fs.remove(f.Name())
	n, err := f.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return fs.rename(f.Name(), path)
}

// commitLocked restores the previous memory state when durable persistence fails.
func (s *FileStore) commitLocked(rollback func()) error {
	if err := s.persistLocked(); err != nil {
		rollback()
		return fmt.Errorf("persist taskd state: %w", err)
	}
	return nil
}

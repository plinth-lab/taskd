// MySQL contract tests inject database/sql driver failures without requiring a production database.
package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
)

type failingSQLDriver struct{}
type failingSQLConn struct{}

func (failingSQLDriver) Open(string) (driver.Conn, error)  { return failingSQLConn{}, nil }
func (failingSQLConn) Prepare(string) (driver.Stmt, error) { return nil, errDiskFault }
func (failingSQLConn) Close() error                        { return nil }
func (failingSQLConn) Begin() (driver.Tx, error)           { return nil, errDiskFault }
func (failingSQLConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, errDiskFault
}
func (failingSQLConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(query, "FROM `taskd_queue`") {
		return &queueSQLRow{}, nil
	}
	return nil, errDiskFault
}

type queueSQLRow struct{ consumed bool }

func (*queueSQLRow) Columns() []string {
	return []string{"name", "concurrency", "timeout_sec", "paused", "description"}
}
func (*queueSQLRow) Close() error { return nil }
func (r *queueSQLRow) Next(values []driver.Value) error {
	if r.consumed {
		return io.EOF
	}
	r.consumed = true
	copy(values, []driver.Value{"q", int64(1), int64(300), int64(0), ""})
	return nil
}

func init() { sql.Register("taskd-failing", failingSQLDriver{}) }

func TestMySQLWritesReturnDatabaseErrors(t *testing.T) {
	db, err := sql.Open("taskd-failing", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st := &MySQLStore{db: db, prefix: "taskd_"}
	for name, write := range map[string]func() error{
		"queue":       func() error { return st.EnsureQueue(QueueConfig{Name: "q"}) },
		"pause":       func() error { return st.SetQueuePaused("q", true) },
		"cron-upsert": func() error { return st.UpsertCron(CronSpec{ID: "c"}) },
		"cron-delete": func() error { return st.DeleteCron("c") },
		"enqueue": func() error {
			j, err := st.Enqueue(&Job{Queue: "q", Handler: "work"})
			if j != nil {
				return fmt.Errorf("failed write returned job %+v", j)
			}
			return err
		},
		"claim": func() error {
			_, err := st.ClaimNext("q", time.Now(), nil)
			return err
		},
		"complete":  func() error { return st.Complete("job", StatusDead, "", "", "failed", time.Time{}) },
		"interrupt": func() error { return st.Interrupt("job") },
	} {
		t.Run(name, func(t *testing.T) {
			if err := write(); !errors.Is(err, errDiskFault) {
				t.Fatalf("lost database error: %v", err)
			}
		})
	}
}

func TestMySQLRejectsUnsafePrefixBeforeConnecting(t *testing.T) {
	for _, prefix := range []string{"x`", "x.y", "x-y", "x; DROP TABLE job", "表_", "x\x00"} {
		st, err := NewMySQLStore("unreachable", prefix)
		if st != nil || err == nil || !strings.Contains(err.Error(), "table_prefix") {
			t.Fatalf("prefix %q: %v", prefix, err)
		}
	}
}

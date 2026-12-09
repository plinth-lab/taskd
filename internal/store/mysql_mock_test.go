// The scripted SQL driver checks database/sql transactions without sockets or a MySQL service.
package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
)

type sqlStep struct {
	kind     string
	contains string
	args     []driver.Value
	rows     [][]driver.Value
	affected int64
	err      error
	check    func([]driver.NamedValue)
}

type sqlScript struct {
	t      *testing.T
	mu     sync.Mutex
	steps  []sqlStep
	handle func(string, string, []driver.NamedValue) sqlStep
}

func (s *sqlScript) take(kind, query string, args []driver.NamedValue) sqlStep {
	if s.handle != nil {
		return s.handle(kind, query, args)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.steps) == 0 {
		s.t.Fatalf("unexpected SQL %s: %s", kind, query)
	}
	step := s.steps[0]
	s.steps = s.steps[1:]
	if kind != step.kind || !strings.Contains(query, step.contains) {
		s.t.Fatalf("SQL got %s %s; want %s containing %q", kind, query, step.kind, step.contains)
	}
	if step.args != nil {
		values := make([]driver.Value, len(args))
		for i, arg := range args {
			values[i] = arg.Value
		}
		if !reflect.DeepEqual(values, step.args) {
			s.t.Fatalf("SQL args got %#v want %#v", values, step.args)
		}
	}
	if step.check != nil {
		step.check(args)
	}
	return step
}

type scriptedConnector struct{ script *sqlScript }

func (c scriptedConnector) Connect(context.Context) (driver.Conn, error) {
	return &scriptedSQLConn{script: c.script}, nil
}
func (c scriptedConnector) Driver() driver.Driver { return scriptedSQLDriver{} }

type scriptedSQLDriver struct{}

func (scriptedSQLDriver) Open(string) (driver.Conn, error) {
	return nil, fmt.Errorf("connector required")
}

type scriptedSQLConn struct{ script *sqlScript }

func (*scriptedSQLConn) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("use context queries")
}
func (*scriptedSQLConn) Close() error { return nil }
func (c *scriptedSQLConn) Begin() (driver.Tx, error) {
	step := c.script.take("begin", "", nil)
	if step.err != nil {
		return nil, step.err
	}
	return &scriptedSQLTx{script: c.script}, nil
}
func (c *scriptedSQLConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	step := c.script.take("exec", query, args)
	return driver.RowsAffected(step.affected), step.err
}
func (c *scriptedSQLConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	step := c.script.take("query", query, args)
	if step.err != nil {
		return nil, step.err
	}
	return &scriptedSQLRows{rows: step.rows}, nil
}

type scriptedSQLTx struct{ script *sqlScript }

func (tx *scriptedSQLTx) Commit() error   { return tx.script.take("commit", "", nil).err }
func (tx *scriptedSQLTx) Rollback() error { return tx.script.take("rollback", "", nil).err }

type scriptedSQLRows struct {
	rows  [][]driver.Value
	index int
}

func (r *scriptedSQLRows) Columns() []string {
	n := 1
	if len(r.rows) > 0 {
		n = len(r.rows[0])
	}
	columns := make([]string, n)
	for i := range columns {
		columns[i] = fmt.Sprint(i)
	}
	return columns
}
func (*scriptedSQLRows) Close() error { return nil }
func (r *scriptedSQLRows) Next(dest []driver.Value) error {
	if r.index == len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.index])
	r.index++
	return nil
}
func newSQLScript(t *testing.T, steps ...sqlStep) *MySQLStore {
	t.Helper()
	script := &sqlScript{t: t, steps: steps}
	db := sql.OpenDB(scriptedConnector{script: script})
	t.Cleanup(func() {
		db.Close()
		script.mu.Lock()
		defer script.mu.Unlock()
		if len(script.steps) != 0 {
			t.Errorf("%d expected SQL operations not executed; next=%+v", len(script.steps), script.steps[0])
		}
	})
	return &MySQLStore{db: db, prefix: "taskd_", nodeID: "node"}
}

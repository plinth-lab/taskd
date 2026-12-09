// Concurrent producers share an in-memory SQL contract with transaction-owned unique reservations.
package store

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// uniqueSQLDatabase models the primary-key transaction lock and committed rows.
// It intentionally implements SQL operations, not store methods, so all reservation,
// duplicate-return and generated-ID behavior runs through production Enqueue.
type uniqueSQLDatabase struct {
	txMu         sync.Mutex
	mu           sync.Mutex
	reservations map[string]string
	jobs         map[string][]driver.Value
}

func (db *uniqueSQLDatabase) handle(kind, query string, args []driver.NamedValue) sqlStep {
	switch kind {
	case "begin":
		db.txMu.Lock()
		return sqlStep{}
	case "commit", "rollback":
		db.txMu.Unlock()
		return sqlStep{}
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	values := make([]driver.Value, len(args))
	for i, arg := range args {
		values[i] = arg.Value
	}
	if kind == "query" && strings.Contains(query, "FROM `taskd_queue`") {
		return sqlStep{rows: [][]driver.Value{{"q", int64(8), int64(60), int64(0), ""}}}
	}
	if kind == "exec" && strings.Contains(query, "INSERT INTO `taskd_active_unique`") {
		key := values[0].(string) + "\x00" + values[1].(string)
		if _, exists := db.reservations[key]; !exists {
			db.reservations[key] = values[2].(string)
		}
		return sqlStep{affected: 1}
	}
	if kind == "query" && strings.Contains(query, "SELECT `job_id`") {
		key := values[0].(string) + "\x00" + values[1].(string)
		if id, ok := db.reservations[key]; ok {
			return sqlStep{rows: [][]driver.Value{{id}}}
		}
		return sqlStep{}
	}
	if kind == "query" && strings.Contains(query, "WHERE `id`=?") {
		row, ok := db.jobs[values[0].(string)]
		if !ok {
			return sqlStep{}
		}
		return sqlStep{rows: [][]driver.Value{row}}
	}
	if kind == "query" && strings.Contains(query, "AND `status` IN ('pending','running')") {
		for _, row := range db.jobs {
			if row[1] == values[0] && row[5] == values[1] && (row[7] == "pending" || row[7] == "running") {
				return sqlStep{rows: [][]driver.Value{row}}
			}
		}
		return sqlStep{}
	}
	if kind == "exec" && strings.Contains(query, "UPDATE `taskd_active_unique`") {
		key := values[1].(string) + "\x00" + values[2].(string)
		db.reservations[key] = values[0].(string)
		return sqlStep{affected: 1}
	}
	if kind == "exec" && strings.Contains(query, "INSERT INTO `taskd_job`") {
		id := values[0].(string)
		if _, exists := db.jobs[id]; exists {
			return sqlStep{err: fmt.Errorf("duplicate primary job ID %s", id)}
		}
		row := mysqlTestJobRow(id, values[7].(string), values[5].(string), values[13].(time.Time))
		row[1] = values[1]
		row[2] = values[2]
		row[3] = values[3]
		row[4] = values[4]
		row[6] = values[6]
		row[8] = values[8]
		row[9] = values[9]
		row[10] = values[10]
		row[11] = values[11]
		row[12] = values[12]
		db.jobs[id] = row
		return sqlStep{affected: 1}
	}
	return sqlStep{err: fmt.Errorf("unexpected %s: %s", kind, query)}
}

func TestMySQLConcurrentNodesEnqueueUniqueAtomically(t *testing.T) {
	state := &uniqueSQLDatabase{reservations: map[string]string{}, jobs: map[string][]driver.Value{}}
	script := &sqlScript{t: t, handle: state.handle}
	db := sql.OpenDB(scriptedConnector{script: script})
	defer db.Close()
	db.SetMaxOpenConns(32)
	stores := []*MySQLStore{
		{db: db, prefix: "taskd_", nodeID: "node-a"},
		{db: db, prefix: "taskd_", nodeID: "node-b"},
	}
	const producers = 80
	start := make(chan struct{})
	results := make(chan *Job, producers)
	failures := make(chan error, producers)
	var wg sync.WaitGroup
	for i := 0; i < producers; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			j, err := stores[index%len(stores)].Enqueue(&Job{Queue: "q", Handler: "work", UniqueKey: "shared"})
			if err != nil {
				failures <- err
				return
			}
			results <- j
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	created, duplicates := 0, 0
	id := ""
	for j := range results {
		if id == "" {
			id = j.ID
		}
		if j.ID != id {
			t.Errorf("unique race created %s and %s", id, j.ID)
		}
		if j.Duplicate {
			duplicates++
		} else {
			created++
		}
	}
	if created != 1 || duplicates != producers-1 || len(state.jobs) != 1 || state.reservations["q\x00shared"] != id {
		t.Fatalf("created=%d duplicates=%d jobs=%d reservation=%q", created, duplicates, len(state.jobs), state.reservations["q\x00shared"])
	}
}

// SQL contracts verify additive upgrades, bound target predicates and persisted metadata.
package store

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestMySQLAffinityMigration(t *testing.T) {
	for _, mode := range []string{"old", "existing", "concurrent", "alter-fails", "metadata-fails"} {
		t.Run(mode, func(t *testing.T) {
			var steps []sqlStep
			failed := false
			for _, table := range []string{"job", "cron"} {
				for _, column := range []string{"target_regions", "target_nodes", "target_tags"} {
					probe := sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_" + table, column}, rows: [][]driver.Value{{int64(0)}}}
					if mode == "existing" {
						probe.rows = [][]driver.Value{{int64(1)}}
					}
					if mode == "metadata-fails" {
						probe.err = errors.New("metadata offline")
					}
					steps = append(steps, probe)
					if mode == "metadata-fails" {
						failed = true
						break
					}
					if mode == "existing" {
						continue
					}
					alter := sqlStep{kind: "exec", contains: "ALTER TABLE `taskd_" + table + "` ADD COLUMN `" + column + "` TEXT NULL"}
					if mode == "concurrent" {
						alter.err = &mysql.MySQLError{Number: 1060}
					}
					if mode == "alter-fails" {
						alter.err = &mysql.MySQLError{Number: 1142}
					}
					steps = append(steps, alter)
					if mode == "alter-fails" {
						failed = true
						break
					}
					if mode == "concurrent" {
						probe.rows = [][]driver.Value{{int64(1)}}
						steps = append(steps, probe)
					}
				}
				if failed {
					break
				}
			}
			err := newSQLScript(t, steps...).ensureAffinityColumns()
			if (err != nil) != failed {
				t.Fatalf("migration err=%v want failure=%v", err, failed)
			}
		})
	}
}

func TestMySQLAffinityClaimBindsIdentity(t *testing.T) {
	now := time.Now()
	row := mysqlTestJobRow("local", "pending", "", now)
	row[20], row[21], row[22] = `["sg"]`, `["sg-1"]`, `["primary"]`
	st := newSQLScript(t,
		sqlStep{kind: "begin"},
		sqlStep{kind: "query", contains: "SELECT `paused`", rows: [][]driver.Value{{false}}},
		sqlStep{kind: "query", contains: "SELECT `partition_key`"},
		sqlStep{kind: "query", contains: "JSON_CONTAINS(`target_tags`, ?)", rows: [][]driver.Value{row}, args: []driver.Value{"q", now, `"sg"`, `"sg-1"`, `"primary"`, `"batch"`}},
		sqlStep{kind: "exec", contains: "SET `status`='running'", affected: 1},
		sqlStep{kind: "commit"},
	)
	st.SetNodeIdentity(NodeIdentity{Region: "sg", NodeID: "sg-1", Tags: []string{"primary", "batch"}})
	job, err := st.ClaimNext("q", now, nil)
	if err != nil || job == nil || !NodeMatchesTarget(st.NodeIdentity(), job.Affinity()) {
		t.Fatalf("job=%+v err=%v", job, err)
	}
}

func TestMySQLAffinityDecodesLegacyAndRejectsCorruption(t *testing.T) {
	now := time.Now()
	for _, raw := range []driver.Value{nil, "", "null", "[]", `["sg"]`, "invalid"} {
		row := mysqlTestJobRow("job", "pending", "", now)
		row[20] = raw
		st := newSQLScript(t, sqlStep{kind: "query", contains: "FROM `taskd_job` WHERE `id`", rows: [][]driver.Value{row}})
		job, ok := st.GetJob("job")
		if raw == "invalid" {
			if ok {
				t.Fatal("corrupt routing constraints widened")
			}
			continue
		}
		if !ok || job == nil {
			t.Fatalf("legacy value=%v not decoded", raw)
		}
		if raw == `["sg"]` && !reflect.DeepEqual(job.TargetRegions, []string{"sg"}) {
			t.Fatalf("affinity=%v", job.Affinity())
		}
	}
}

func TestMySQLCronAffinityRoundTrip(t *testing.T) {
	spec := CronSpec{ID: "cron", Expr: "* * * * *", Queue: "q", Handler: "work", TargetRegions: []string{"sg"}, TargetNodes: []string{"sg-1"}, TargetTags: []string{"primary"}}
	row := []driver.Value{"cron", "", spec.Expr, "q", "", "work", "null", "", int64(0), "null", int64(0), nil, nil, `["sg"]`, `["sg-1"]`, `["primary"]`}
	st := newSQLScript(t,
		sqlStep{kind: "exec", contains: "INSERT INTO `taskd_cron`", check: func(args []driver.NamedValue) {
			if len(args) != 16 || args[13].Value != `["sg"]` || args[14].Value != `["sg-1"]` || args[15].Value != `["primary"]` {
				t.Errorf("cron args=%v", args)
			}
		}},
		sqlStep{kind: "query", contains: "FROM `taskd_cron`", rows: [][]driver.Value{row}},
	)
	if err := st.UpsertCron(spec); err != nil {
		t.Fatal(err)
	}
	got, ok := st.GetCron(spec.ID)
	if !ok || !reflect.DeepEqual(got.Affinity(), spec.Affinity()) {
		t.Fatalf("cron=%+v", got)
	}
	// Nullable old columns preserve unrestricted semantics.
	var regions, nodes, tags []string
	if err := decodeAffinity(sql.NullString{}, sql.NullString{}, sql.NullString{}, &regions, &nodes, &tags); err != nil || regions != nil {
		t.Fatalf("legacy decode=%v", err)
	}
}

func TestMySQLJobEnqueuePersistsAffinity(t *testing.T) {
	st := newSQLScript(t,
		sqlStep{kind: "query", contains: "FROM `taskd_queue`", rows: [][]driver.Value{{"q", int64(1), int64(60), int64(0), ""}}},
		sqlStep{kind: "begin"},
		sqlStep{kind: "exec", contains: "INSERT INTO `taskd_job`", check: func(args []driver.NamedValue) {
			if len(args) != 17 || args[14].Value != `["sg"]` || args[15].Value != `["sg-1"]` || args[16].Value != `["primary"]` {
				t.Errorf("job affinity values=%v", args)
			}
		}},
		sqlStep{kind: "commit"},
	)
	job, err := st.Enqueue(&Job{Queue: "q", Handler: "work", TargetRegions: []string{"sg"}, TargetNodes: []string{"sg-1"}, TargetTags: []string{"primary"}})
	if err != nil || job == nil || job.TargetNodes[0] != "sg-1" {
		t.Fatalf("enqueue=%+v err=%v", job, err)
	}
}

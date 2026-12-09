// MySQL behavior tests cover additive upgrades, selective recovery, transactional uniqueness and fencing.
package store

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestMySQLLeaseMigrationIsAdditiveAndRepeatable(t *testing.T) {
	for _, scenario := range []string{"legacy", "existing", "concurrent", "failure"} {
		t.Run(scenario, func(t *testing.T) {
			steps := []sqlStep{}
			for _, name := range []string{"lease_owner", "lease_token", "lease_until"} {
				count := int64(0)
				if scenario == "existing" {
					count = 1
				}
				steps = append(steps, sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_job", name}, rows: [][]driver.Value{{count}}})
				if count == 1 {
					continue
				}
				step := sqlStep{kind: "exec", contains: "ADD COLUMN `" + name + "`"}
				if scenario == "concurrent" {
					step.err = &mysql.MySQLError{Number: 1060}
				}
				if scenario == "failure" {
					step.err = errDiskFault
				}
				steps = append(steps, step)
				if scenario == "concurrent" {
					steps = append(steps, sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_job", name}, rows: [][]driver.Value{{int64(1)}}})
				}
				if scenario == "failure" {
					break
				}
			}
			st := newSQLScript(t, steps...)
			err := st.ensureLeaseColumns()
			if scenario == "failure" {
				if !errors.Is(err, errDiskFault) {
					t.Fatal(err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMySQLRecoveryOnlyUpdatesExpiredOrLegacyLeases(t *testing.T) {
	st := newSQLScript(t, sqlStep{kind: "exec", contains: "WHERE `status`='running' AND (`lease_until` IS NULL OR `lease_until`<=NOW(6))", affected: 2})
	count, err := st.recoverExpired()
	if err != nil || count != 2 {
		t.Fatalf("count=%d err=%v", count, err)
	}
}

func mysqlFinishSteps(token, owner string, valid bool, unique string) []sqlStep {
	steps := []sqlStep{
		{kind: "begin"},
		{kind: "query", contains: "SELECT `queue`,`unique_key`", rows: [][]driver.Value{{"q", unique}}},
	}
	if unique != "" {
		steps = append(steps, sqlStep{kind: "query", contains: "active_unique", rows: [][]driver.Value{{"job"}}})
	}
	return append(steps, sqlStep{kind: "query", contains: "WHERE `id`=? FOR UPDATE", args: []driver.Value{"job"}, rows: [][]driver.Value{{owner, token, valid, time.Now().Add(-time.Second), "running"}}})
}

func TestMySQLStaleExecutionCannotCompleteInterruptOrRenew(t *testing.T) {
	for _, op := range []string{"complete", "interrupt", "renew"} {
		for _, reason := range []string{"token", "owner", "expired"} {
			t.Run(op+"/"+reason, func(t *testing.T) {
				token, owner, valid := "old", "node", true
				switch reason {
				case "token":
					token = "replacement"
				case "owner":
					owner = "peer"
				case "expired":
					valid = false
				}
				var steps []sqlStep
				if op == "renew" {
					steps = []sqlStep{{kind: "exec", contains: "AND `lease_owner`=? AND `lease_token`=? AND `lease_until`>NOW(6)", affected: 0, args: []driver.Value{int64(time.Minute.Microseconds()), "job", "node", "old"}}}
				} else {
					steps = mysqlFinishSteps(token, owner, valid, "u")
					steps = append(steps, sqlStep{kind: "rollback"})
				}
				st := newSQLScript(t, steps...)
				claim := &Job{ID: "job", leaseToken: "old"}
				var err error
				switch op {
				case "complete":
					err = st.CompleteClaim(claim, StatusSucceeded, "stale", "", "", time.Time{})
				case "interrupt":
					err = st.InterruptClaim(claim)
				case "renew":
					err = st.RenewClaimLease(claim, time.Minute)
				}
				if !errors.Is(err, ErrLeaseLost) {
					t.Fatalf("stale operation accepted: %v", err)
				}
			})
		}
	}
}

func TestMySQLValidFinishReleasesOnlyOwnReservation(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, status := range []JobStatus{StatusSucceeded, StatusDead, StatusPending} {
			t.Run(fmt.Sprintf("legacy=%v/%s", legacy, status), func(t *testing.T) {
				token := "current"
				if legacy {
					token = ""
				}
				steps := mysqlFinishSteps(token, "node", true, "u")
				steps = append(steps, sqlStep{kind: "exec", contains: "AND `lease_token` <=> ? AND (`lease_token` IS NULL OR `lease_token`='' OR `lease_until`>NOW(6))", affected: 1, check: func(args []driver.NamedValue) {
					if args[0].Value != string(status) || args[len(args)-2].Value != "job" || args[len(args)-1].Value != token {
						t.Fatalf("bad fenced finish args: %v", args)
					}
				}})
				if status != StatusPending {
					steps = append(steps, sqlStep{kind: "exec", contains: "DELETE FROM `taskd_active_unique`", args: []driver.Value{"q", "u", "job"}, affected: 1})
				}
				steps = append(steps, sqlStep{kind: "commit"})
				st := newSQLScript(t, steps...)
				if err := st.CompleteClaim(&Job{ID: "job", leaseToken: token}, status, "done", "", "", time.Time{}); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestMySQLExpiryBetweenCheckAndWriteRollsBack(t *testing.T) {
	steps := mysqlFinishSteps("token", "node", true, "u")
	steps = append(steps, sqlStep{kind: "exec", contains: "AND `lease_token` <=> ?", affected: 0}, sqlStep{kind: "rollback"})
	st := newSQLScript(t, steps...)
	if err := st.CompleteClaim(&Job{ID: "job", leaseToken: "token"}, StatusSucceeded, "", "", "", time.Time{}); !errors.Is(err, ErrLeaseLost) {
		t.Fatal(err)
	}
}

func TestMySQLInterruptKeepsAttemptBudgetAndReservation(t *testing.T) {
	steps := mysqlFinishSteps("token", "node", true, "u")
	steps = append(steps, sqlStep{kind: "exec", contains: "`attempts`=GREATEST(`attempts`-1,0)", affected: 1}, sqlStep{kind: "commit"})
	st := newSQLScript(t, steps...)
	if err := st.InterruptClaim(&Job{ID: "job", leaseToken: "token"}); err != nil {
		t.Fatal(err)
	}
}

func TestMySQLClaimWritesTokenAndLease(t *testing.T) {
	now := time.Now()
	row := mysqlTestJobRow("job", "pending", "", now)
	st := newSQLScript(t,
		sqlStep{kind: "begin"},
		sqlStep{kind: "query", contains: "SELECT `paused`", rows: [][]driver.Value{{false}}},
		sqlStep{kind: "query", contains: "SELECT `partition_key`", rows: [][]driver.Value{{"busy"}}},
		sqlStep{kind: "query", contains: "ORDER BY `seq_id` LIMIT 1 FOR UPDATE", rows: [][]driver.Value{row}, args: []driver.Value{"q", now, "busy", `""`, `""`}},
		sqlStep{kind: "exec", contains: "`lease_until`=DATE_ADD(NOW(6), INTERVAL ? MICROSECOND)", affected: 1, check: func(args []driver.NamedValue) {
			if args[2].Value != "node" || args[3].Value == "" || args[4].Value != int64(defaultJobLeaseTTL.Microseconds()) {
				t.Fatalf("invalid lease args %v", args)
			}
		}},
		sqlStep{kind: "commit"},
	)
	j, err := st.ClaimNext("q", now, nil)
	if err != nil || j == nil || j.leaseToken == "" || j.Attempts != 1 || st.localLeaseToken("job") != j.leaseToken {
		t.Fatalf("claim=%+v %v", j, err)
	}
}

func mysqlTestJobRow(id, status, unique string, now time.Time) []driver.Value {
	return []driver.Value{id, "q", "shell", "work", "[]", unique, "", status, int64(0), int64(0), "[]", int64(60), now, now, nil, nil, int64(0), "", "", "", nil, nil, nil}
}

func TestMySQLUniqueReservationAndJobRollbackTogether(t *testing.T) {
	for _, failure := range []string{"reserve", "insert", "commit"} {
		t.Run(failure, func(t *testing.T) {
			steps := []sqlStep{
				{kind: "query", contains: "FROM `taskd_queue`", rows: [][]driver.Value{{"q", int64(1), int64(60), int64(0), ""}}},
				{kind: "begin"},
				{kind: "exec", contains: "INSERT INTO `taskd_active_unique`", affected: 1},
			}
			if failure == "reserve" {
				steps[len(steps)-1].err = errDiskFault
			} else {
				steps = append(steps,
					sqlStep{kind: "query", contains: "SELECT `job_id`", rows: [][]driver.Value{{"candidate"}}},
					sqlStep{kind: "query", contains: "AND `status` IN ('pending','running')"},
					sqlStep{kind: "exec", contains: "UPDATE `taskd_active_unique`", affected: 1},
					sqlStep{kind: "exec", contains: "INSERT INTO `taskd_job`", affected: 1},
				)
				if failure == "insert" {
					steps[len(steps)-1].err = errDiskFault
				}
			}
			if failure == "commit" {
				steps = append(steps, sqlStep{kind: "commit", err: errDiskFault})
			} else {
				steps = append(steps, sqlStep{kind: "rollback"})
			}
			st := newSQLScript(t, steps...)
			j, err := st.Enqueue(&Job{ID: "candidate", Queue: "q", UniqueKey: "u"})
			if j != nil || !errors.Is(err, errDiskFault) {
				t.Fatalf("job=%+v err=%v", j, err)
			}
		})
	}
}

func TestMySQLUniqueReservationReturnsExistingActiveJob(t *testing.T) {
	now := time.Now()
	st := newSQLScript(t,
		sqlStep{kind: "query", contains: "FROM `taskd_queue`", rows: [][]driver.Value{{"q", int64(1), int64(60), int64(0), ""}}},
		sqlStep{kind: "begin"},
		sqlStep{kind: "exec", contains: "ON DUPLICATE KEY UPDATE `job_id`=`job_id`"},
		sqlStep{kind: "query", contains: "SELECT `job_id`", rows: [][]driver.Value{{"existing"}}},
		sqlStep{kind: "query", contains: "WHERE `id`=? FOR UPDATE", args: []driver.Value{"existing"}, rows: [][]driver.Value{mysqlTestJobRow("existing", "running", "u", now)}},
		sqlStep{kind: "commit"},
	)
	j, err := st.Enqueue(&Job{ID: "candidate", Queue: "q", UniqueKey: "u"})
	if err != nil || j == nil || j.ID != "existing" || !j.Duplicate {
		t.Fatalf("duplicate=%+v %v", j, err)
	}
}

func TestMySQLInitSchemaPreservesOldTablesAndCreatesUniqueTable(t *testing.T) {
	st := newSQLScript(t,
		sqlStep{kind: "exec", contains: "CREATE TABLE IF NOT EXISTS `taskd_queue`"},
		sqlStep{kind: "exec", contains: "CREATE TABLE IF NOT EXISTS `taskd_cron`"},
		sqlStep{kind: "exec", contains: "CREATE TABLE IF NOT EXISTS `taskd_job`"},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_job", "target_regions"}, rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_job", "target_nodes"}, rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_job", "target_tags"}, rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_cron", "target_regions"}, rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_cron", "target_nodes"}, rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_cron", "target_tags"}, rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_job", "lease_owner"}, rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_job", "lease_token"}, rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.COLUMNS", args: []driver.Value{"taskd_job", "lease_until"}, rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.STATISTICS", rows: [][]driver.Value{{int64(1)}}},
		sqlStep{kind: "exec", contains: "PRIMARY KEY (`queue_name`, `unique_key`)"},
	)
	if err := st.initSchema(); err != nil {
		t.Fatal(err)
	}
}

func TestMySQLReservationAdoptsLegacyActiveJob(t *testing.T) {
	now := time.Now()
	st := newSQLScript(t,
		sqlStep{kind: "query", contains: "FROM `taskd_queue`", rows: [][]driver.Value{{"q", int64(1), int64(60), int64(0), ""}}},
		sqlStep{kind: "begin"},
		sqlStep{kind: "exec", contains: "INSERT INTO `taskd_active_unique`", affected: 1},
		sqlStep{kind: "query", contains: "SELECT `job_id`", rows: [][]driver.Value{{"candidate"}}},
		sqlStep{kind: "query", contains: "AND `status` IN ('pending','running')", rows: [][]driver.Value{mysqlTestJobRow("legacy", "pending", "u", now)}},
		sqlStep{kind: "exec", contains: "UPDATE `taskd_active_unique`", args: []driver.Value{"legacy", "q", "u"}, affected: 1},
		sqlStep{kind: "commit"},
	)
	j, err := st.Enqueue(&Job{ID: "candidate", Queue: "q", UniqueKey: "u"})
	if err != nil || j == nil || j.ID != "legacy" || !j.Duplicate {
		t.Fatalf("legacy duplicate=%+v %v", j, err)
	}
}

func TestMySQLRecoveryIndexMigrationToleratesConcurrentStartup(t *testing.T) {
	for _, concurrent := range []bool{false, true} {
		t.Run(fmt.Sprint(concurrent), func(t *testing.T) {
			steps := []sqlStep{{kind: "query", contains: "INFORMATION_SCHEMA.STATISTICS", rows: [][]driver.Value{{int64(0)}}},
				{kind: "exec", contains: "ADD INDEX `idx_status_lease` (`status`,`lease_until`), ALGORITHM=INPLACE, LOCK=NONE"}}
			if concurrent {
				steps[1].err = &mysql.MySQLError{Number: 1061}
				steps = append(steps, sqlStep{kind: "query", contains: "INFORMATION_SCHEMA.STATISTICS", rows: [][]driver.Value{{int64(1)}}})
			}
			if err := newSQLScript(t, steps...).ensureRecoveryIndex(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

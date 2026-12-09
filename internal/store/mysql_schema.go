// MySQL schema upgrades are additive and tolerate concurrent 5.7/8.0 node startup.
package store

import (
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
)

func (s *MySQLStore) initSchema() error {
	ddls := []string{
		"CREATE TABLE IF NOT EXISTS `" + s.tbl("queue") + "` (" +
			"`name` VARCHAR(100) NOT NULL PRIMARY KEY," +
			"`concurrency` INT NOT NULL DEFAULT 1," +
			"`timeout_sec` INT NOT NULL DEFAULT 300," +
			"`paused` TINYINT(1) NOT NULL DEFAULT 0," +
			"`description` VARCHAR(255) NOT NULL DEFAULT ''," +
			"`updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
		"CREATE TABLE IF NOT EXISTS `" + s.tbl("cron") + "` (" +
			"`id` VARCHAR(100) NOT NULL PRIMARY KEY," +
			"`name` VARCHAR(160) NOT NULL DEFAULT ''," +
			"`expr` VARCHAR(80) NOT NULL," +
			"`queue` VARCHAR(100) NOT NULL," +
			"`executor` VARCHAR(32) NOT NULL DEFAULT 'php-cli'," +
			"`handler` VARCHAR(255) NOT NULL," +
			"`args_json` TEXT," +
			"`partition_key` VARCHAR(120) NOT NULL DEFAULT ''," +
			"`timeout_sec` INT NOT NULL DEFAULT 0," +
			"`retry_delays_json` VARCHAR(255) NOT NULL DEFAULT '[]'," +
			"`enabled` TINYINT(1) NOT NULL DEFAULT 1," +
			"`last_run_at` DATETIME NULL," +
			"`next_run_at` DATETIME NULL," +
			"`updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
		"CREATE TABLE IF NOT EXISTS `" + s.tbl("job") + "` (" +
			"`seq_id` BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY," +
			"`id` VARCHAR(80) NOT NULL UNIQUE," +
			"`queue` VARCHAR(100) NOT NULL," +
			"`executor` VARCHAR(32) NOT NULL DEFAULT 'php-cli'," +
			"`handler` VARCHAR(255) NOT NULL," +
			"`args_json` MEDIUMTEXT," +
			"`unique_key` VARCHAR(160) NOT NULL DEFAULT ''," +
			"`partition_key` VARCHAR(120) NOT NULL DEFAULT ''," +
			"`status` VARCHAR(20) NOT NULL DEFAULT 'pending'," +
			"`attempts` INT NOT NULL DEFAULT 0," +
			"`max_retries` INT NOT NULL DEFAULT 0," +
			"`retry_delays_json` VARCHAR(255) NOT NULL DEFAULT '[]'," +
			"`timeout_sec` INT NOT NULL DEFAULT 0," +
			"`run_at` DATETIME NOT NULL," +
			"`created_at` DATETIME NOT NULL," +
			"`started_at` DATETIME NULL," +
			"`finished_at` DATETIME NULL," +
			"`duration_ms` BIGINT NOT NULL DEFAULT 0," +
			"`stdout` MEDIUMTEXT," +
			"`stderr` MEDIUMTEXT," +
			"`error` TEXT," +
			"KEY `idx_queue_status_run` (`queue`, `status`, `run_at`, `seq_id`)," +
			"KEY `idx_queue_unique` (`queue`, `unique_key`, `status`)" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
	}
	for _, ddl := range ddls {
		if _, err := s.db.Exec(ddl); err != nil {
			return fmt.Errorf("init mysql schema: %w", err)
		}
	}
	if err := s.ensureAffinityColumns(); err != nil {
		return err
	}
	if err := s.ensureLeaseColumns(); err != nil {
		return err
	}
	if err := s.ensureRecoveryIndex(); err != nil {
		return err
	}
	_, err := s.db.Exec("CREATE TABLE IF NOT EXISTS `" + s.tbl("active_unique") + "` (" +
		"`queue_name` VARCHAR(100) NOT NULL," +
		"`unique_key` VARCHAR(160) NOT NULL," +
		"`job_id` VARCHAR(80) NOT NULL," +
		"PRIMARY KEY (`queue_name`, `unique_key`)" +
		") ENGINE=InnoDB ROW_FORMAT=DYNAMIC DEFAULT CHARSET=utf8mb4")
	if err != nil {
		return fmt.Errorf("init mysql active unique: %w", err)
	}
	// Existing active jobs are adopted lazily by reserveUnique while holding the
	// reservation lock. This avoids a startup-wide job scan and inverse lock order
	// against live producers/completions on already running nodes.
	return nil
}

// ensureLeaseColumns checks metadata before ALTER; error 1060 is safe only after
// verifying that another starting node really added the expected column.
func (s *MySQLStore) ensureLeaseColumns() error {
	columns := []struct{ name, definition string }{
		{"lease_owner", "VARCHAR(160) NULL"},
		{"lease_token", "VARCHAR(64) NULL"},
		{"lease_until", "DATETIME(6) NULL"},
	}
	for _, column := range columns {
		exists, err := s.hasJobColumn(column.name)
		if err != nil {
			return err
		}
		if exists {
			continue
		}
		_, err = s.db.Exec("ALTER TABLE `" + s.tbl("job") + "` ADD COLUMN `" + column.name + "` " + column.definition)
		if err == nil {
			continue
		}
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1060 {
			if exists, checkErr := s.hasJobColumn(column.name); checkErr == nil && exists {
				continue
			}
		}
		return fmt.Errorf("migrate mysql %s: %w", column.name, err)
	}
	return nil
}

func (s *MySQLStore) hasJobColumn(name string) (bool, error) {
	var count int
	err := s.db.QueryRow("SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME=?", s.tbl("job"), name).Scan(&count)
	return count > 0, err
}

// Recovery visits only running lease ranges rather than scanning terminal history
// on every node heartbeat. Online index creation keeps old-table writes available.
func (s *MySQLStore) ensureRecoveryIndex() error {
	exists := func() (bool, error) {
		var count int
		err := s.db.QueryRow("SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND INDEX_NAME=?", s.tbl("job"), "idx_status_lease").Scan(&count)
		return count > 0, err
	}
	if present, err := exists(); err != nil || present {
		return err
	}
	_, err := s.db.Exec("ALTER TABLE `" + s.tbl("job") + "` ADD INDEX `idx_status_lease` (`status`,`lease_until`), ALGORITHM=INPLACE, LOCK=NONE")
	if err == nil {
		return nil
	}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1061 {
		if present, checkErr := exists(); checkErr == nil && present {
			return nil
		}
	}
	return fmt.Errorf("migrate mysql recovery index: %w", err)
}

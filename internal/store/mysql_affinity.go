// MySQL affinity uses additive nullable text columns and MySQL 5.7 JSON functions.
package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
)

func jsonStrings(values []string) string {
	if len(values) == 0 {
		return "[]"
	}
	raw, _ := json.Marshal(values)
	return string(raw)
}

func decodeAffinity(regions, nodes, tags sql.NullString, outRegions, outNodes, outTags *[]string) error {
	for i, value := range []sql.NullString{regions, nodes, tags} {
		if !value.Valid || value.String == "" {
			continue
		}
		if err := json.Unmarshal([]byte(value.String), []*[]string{outRegions, outNodes, outTags}[i]); err != nil {
			// Corrupt constraints must fail closed, never silently widen execution placement.
			return fmt.Errorf("invalid stored affinity: %w", err)
		}
	}
	return nil
}

func (s *MySQLStore) ensureAffinityColumns() error {
	for _, table := range []string{"job", "cron"} {
		for _, column := range []string{"target_regions", "target_nodes", "target_tags"} {
			exists := func() (bool, error) {
				var count int
				err := s.db.QueryRow("SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME=?", s.tbl(table), column).Scan(&count)
				return count > 0, err
			}
			present, err := exists()
			if err != nil {
				return err
			}
			if present {
				continue
			}
			_, err = s.db.Exec("ALTER TABLE `" + s.tbl(table) + "` ADD COLUMN `" + column + "` TEXT NULL")
			if err == nil {
				continue
			}
			var mysqlErr *mysql.MySQLError
			if errors.As(err, &mysqlErr) && mysqlErr.Number == 1060 {
				// Concurrent node startup may win the ALTER; confirm metadata before accepting it.
				if present, checkErr := exists(); checkErr == nil && present {
					continue
				}
			}
			return fmt.Errorf("migrate mysql %s.%s: %w", table, column, err)
		}
	}
	return nil
}

func mysqlAffinityFilter(node NodeIdentity) (string, []any) {
	var filter strings.Builder
	var args []any
	for _, dimension := range []struct {
		column string
		values []string
	}{
		{"target_regions", []string{node.Region}},
		{"target_nodes", []string{node.NodeID}},
		{"target_tags", node.Tags},
	} {
		col := "`" + dimension.column + "`"
		filter.WriteString(" AND (" + col + " IS NULL OR " + col + "='' OR " + col + "='null' OR JSON_LENGTH(" + col + ")=0")
		for _, value := range dimension.values {
			raw, _ := json.Marshal(value)
			filter.WriteString(" OR JSON_CONTAINS(" + col + ", ?)")
			args = append(args, string(raw))
		}
		filter.WriteString(")")
	}
	return filter.String(), args
}

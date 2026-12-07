package mysql

import (
	"context"
	"database/sql"
	"regexp"
	"strings"
	"sync"
)

// MariaDB runs this adapter (adapter type "mariadb", or a mysql:// DSN that
// reaches a MariaDB server: the server is what decides, #100). Where it
// differs from MySQL 8:
//
//   - information_schema.COLUMNS.COLUMN_DEFAULT quotes a literal ('x'),
//     so an unquoted default that isn't NULL, a number or
//     CURRENT_TIMESTAMP is an expression (nextval(`db`.`seq`), uuid()),
//     which MariaDB doesn't mark DEFAULT_GENERATED as MySQL does.
//   - JSON is LONGTEXT with a CHECK (json_valid(`col`)), so the column is
//     reported as json when that check is there.
//   - UUID (10.7+), INET4 (10.10+) and INET6 (10.5+) are types of their
//     own, mapped by each target (inet on PostgreSQL).
//   - Sequences (10.3+) are tables of type SEQUENCE, left out like views.

var mariaDBCache sync.Map // *sql.DB -> bool

// isMariaDB reports whether db is a MariaDB server, asking once per pool.
func isMariaDB(ctx context.Context, db *sql.DB) bool {
	if v, ok := mariaDBCache.Load(db); ok {
		return v.(bool)
	}
	var version string
	if err := db.QueryRowContext(ctx, `SELECT VERSION()`).Scan(&version); err != nil {
		return false // asked again next time
	}
	maria := strings.Contains(strings.ToLower(version), "mariadb")
	mariaDBCache.Store(db, maria)
	return maria
}

// forgetServer drops db from isMariaDB's cache when it is closed.
func forgetServer(db *sql.DB) {
	mariaDBCache.Delete(db)
}

var jsonValidRe = regexp.MustCompile("^\\s*json_valid\\(`((?:[^`]|``)+)`\\)\\s*$")

// mariaDBJSONColumns returns the columns of table that a CHECK
// (json_valid(`col`)) constraint makes MariaDB's JSON.
func mariaDBJSONColumns(ctx context.Context, db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT check_clause FROM information_schema.check_constraints
		WHERE constraint_schema = DATABASE() AND table_name = ?`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols := map[string]bool{}
	for rows.Next() {
		var clause string
		if err := rows.Scan(&clause); err != nil {
			return nil, err
		}
		if m := jsonValidRe.FindStringSubmatch(clause); m != nil {
			cols[strings.ReplaceAll(m[1], "``", "`")] = true
		}
	}
	return cols, rows.Err()
}

// displayVersion drops the "5.5.5-" MariaDB puts before its version for
// clients of the MySQL replication protocol of old.
func displayVersion(v string) string {
	if rest, ok := strings.CutPrefix(v, "5.5.5-"); ok && strings.Contains(strings.ToLower(rest), "mariadb") {
		return rest
	}
	return v
}

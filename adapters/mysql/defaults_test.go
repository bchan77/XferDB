package mysql

import (
	"strings"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TestMySQLDefaultSQL feeds mysqlDefaultSQL what information_schema reports
// (as seen on MySQL 26.7) and checks the result is SQL that can follow
// DEFAULT.
func TestMySQLDefaultSQL(t *testing.T) {
	for _, c := range []struct {
		def, extra, colType string
		want                string // "" means no default
	}{
		{"new", "", "varchar(20)", "'new'"},
		{`it's a \ b`, "", "varchar(20)", `'it''s a \\ b'`},
		{"0", "", "int", "0"},
		{"-1", "", "int", "-1"},
		{"9.99", "", "decimal(10,2)", "9.99"},
		{"1", "", "tinyint(1)", "1"},
		{"10", "", "varchar(5)", "'10'"}, // a string column's digits stay a string
		{"b'1'", "", "bit(1)", "b'1'"},
		{"b", "", "enum('a','b')", "'b'"},
		{"NULL", "", "varchar(5)", ""},
		{"CURRENT_TIMESTAMP(6)", "DEFAULT_GENERATED", "datetime(6)", "CURRENT_TIMESTAMP(6)"},
		{"CURRENT_TIMESTAMP", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP", "timestamp", "CURRENT_TIMESTAMP"},
		{"CURRENT_TIMESTAMP", "", "timestamp", "CURRENT_TIMESTAMP"}, // MySQL 5.7
		{"curdate()", "DEFAULT_GENERATED", "date", "(curdate())"},
		{"uuid()", "DEFAULT_GENERATED", "char(36)", "(uuid())"},
		{`_utf8mb4\'it\\\'s \\\\ x\'`, "DEFAULT_GENERATED", "text", `(_utf8mb4'it\'s \\ x')`},
		{`concat(_utf8mb4\'a\',_utf8mb4\'b\')`, "DEFAULT_GENERATED", "text", `(concat(_utf8mb4'a',_utf8mb4'b'))`},
		{"'quoted'", "", "varchar(20)", "'quoted'"}, // MariaDB quotes literals itself
	} {
		got, ok := mysqlDefaultSQL(c.def, c.extra, c.colType, false)
		if !ok {
			got = ""
		}
		if got != c.want {
			t.Errorf("mysqlDefaultSQL(%q, %q, %q) = %q, want %q", c.def, c.extra, c.colType, got, c.want)
		}
	}
}

// TestMariaDBDefaultSQL feeds mysqlDefaultSQL what MariaDB 11.4's
// information_schema reports: literals quoted, NULL as text, expressions
// unquoted and never marked DEFAULT_GENERATED (#100).
func TestMariaDBDefaultSQL(t *testing.T) {
	for _, c := range []struct {
		def, colType string
		want         string // "" means no default
	}{
		{`'it''s a \\ b'`, "varchar(20)", `'it''s a \\ b'`},
		{"-1", "int(11)", "-1"},
		{"9.99", "decimal(5,2)", "9.99"},
		{"'2024-01-01'", "date", "'2024-01-01'"},
		{"'10'", "varchar(5)", "'10'"},
		{"'NULL'", "varchar(5)", "'NULL'"},
		{"NULL", "varchar(5)", ""},
		{"b'1'", "bit(1)", "b'1'"},
		{"current_timestamp()", "datetime", "current_timestamp()"},
		{"current_timestamp(6)", "datetime(6)", "current_timestamp(6)"},
		{"uuid()", "char(36)", "(uuid())"},
		{"curdate()", "date", "(curdate())"},
		{"(1 + 2)", "int(11)", "((1 + 2))"},
		{"concat('a','b')", "text", "(concat('a','b'))"},
		// A sequence isn't copied: no default.
		{"nextval(`src`.`order_seq`)", "bigint(20)", ""},
		{"NEXT VALUE FOR `order_seq`", "bigint(20)", ""},
		{"lastval(`s`)", "bigint(20)", ""},
	} {
		got, ok := mysqlDefaultSQL(c.def, "", c.colType, true)
		if !ok {
			got = ""
		}
		if got != c.want {
			t.Errorf("mysqlDefaultSQL(%q, %q, maria) = %q, want %q", c.def, c.colType, got, c.want)
		}
	}
}

func TestDisplayVersion(t *testing.T) {
	for in, want := range map[string]string{
		"5.5.5-10.11.6-MariaDB":   "10.11.6-MariaDB",
		"11.4.14-MariaDB-ubu2404": "11.4.14-MariaDB-ubu2404",
		"8.4.3":                   "8.4.3",
		"5.5.5-log":               "5.5.5-log",
	} {
		if got := displayVersion(in); got != want {
			t.Errorf("displayVersion(%q) = %q, want %q", in, got, want)
		}
	}
}

// A mariadb:// URL is a URL, like mysql://, not the driver's own DSN form
// (#100).
func TestBuildDSNMariaDBURL(t *testing.T) {
	for _, dsn := range []string{"mariadb://u:p@db.example:3307/src", "mysql://u:p@db.example:3307/src"} {
		got := buildDSN(adapters.ConnectionConfig{DSN: dsn})
		if want := "u:p@tcp(db.example:3307)/src?parseTime=true"; got != want {
			t.Errorf("buildDSN(%q) = %q, want %q", dsn, got, want)
		}
	}
}

// On MariaDB, LOAD DATA reads UUID/INET4/INET6 columns into variables and
// converts them from text; elsewhere the list is plain (#100).
func TestLoadDataColumnsMariaDB(t *testing.T) {
	cols := []adapters.ColumnDef{{Name: "id", Type: "int"}, {Name: "u", Type: "uuid"}, {Name: "ip", Type: "INET6"}}
	list, set := loadDataColumns(cols, true)
	if got := strings.Join(list, ", "); got != "`id`, @xferdb_c1, @xferdb_c2" {
		t.Errorf("MariaDB list = %s", got)
	}
	if want := " SET `u` = CONVERT(@xferdb_c1 USING utf8mb4), `ip` = CONVERT(@xferdb_c2 USING utf8mb4)"; set != want {
		t.Errorf("MariaDB SET = %q, want %q", set, want)
	}
	list, set = loadDataColumns(cols, false)
	if got := strings.Join(list, ", "); got != "`id`, `u`, `ip`" || set != "" {
		t.Errorf("MySQL: %s %q", got, set)
	}
}

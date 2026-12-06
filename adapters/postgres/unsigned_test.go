package postgres

import "testing"

// Every MySQL/MariaDB unsigned integer maps to a type that holds its
// largest value (#249).
func TestMapUnsignedToPostgres(t *testing.T) {
	for in, want := range map[string]string{
		"tinyint unsigned":          "smallint",
		"tinyint(3) unsigned":       "smallint",
		"tinyint(1) unsigned":       "boolean",
		"smallint unsigned":         "integer",
		"smallint(5) unsigned":      "integer",
		"mediumint unsigned":        "integer",
		"int unsigned":              "bigint",
		"int(10) unsigned":          "bigint",
		"int(10) unsigned zerofill": "bigint",
		"INT UNSIGNED":              "bigint",
		"bigint unsigned":           "numeric(20)",
		"bigint(20) unsigned":       "numeric(20)",
		// Signed types are as before.
		"int":        "integer",
		"bigint(20)": "bigint",
		"tinyint(1)": "boolean",
		// Not an integer: the signed type holds every value.
		"decimal(10,2) unsigned":       "decimal(10,2)",
		"double unsigned":              "double precision",
		"float(7,2) unsigned zerofill": "real",
	} {
		if got := mapTypeToPostgres(in); got != want {
			t.Errorf("mapTypeToPostgres(%q) = %q, want %q", in, got, want)
		}
	}
}

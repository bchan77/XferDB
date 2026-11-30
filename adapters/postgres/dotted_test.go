package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TestDottedNamesRefused covers #177: XferDB names a table outside the
// connection's schema "schema.table", so a table or schema whose own name
// has a dot was read as another table. public."orders.2024" made the whole
// migration fail (schema "orders" does not exist), and next to a schema
// orders holding "2024" the migration copied orders."2024" in its place and
// validation passed. A source now refuses such tables, in ListTables (the
// migration) and CheckPermissions (preflight), naming them; the target
// leaves them out of its listing. Runs on its own database of the
// XFERDB_TEST_TARGET_DSN server (a postgres:// URL), since a dotted name
// anywhere in a database fails every all-schemas source on it.
func TestDottedNamesRefused(t *testing.T) {
	dsn := os.Getenv("XFERDB_TEST_TARGET_DSN")
	if dsn == "" {
		t.Skip("XFERDB_TEST_TARGET_DSN not set; skipping live postgres integration test")
	}
	if !strings.HasPrefix(dsn, "postgres") || !strings.Contains(dsn, "://") {
		t.Skip("XFERDB_TEST_TARGET_DSN must be a postgres:// URL for this test")
	}
	ctx := context.Background()
	name := fmt.Sprintf("xferdb_dotted_%d", time.Now().UnixNano()%1e9)
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Skipf("can't create a database for the test: %v", err)
	}
	t.Cleanup(func() {
		admin.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)") //nolint:errcheck
	})
	dbDSN := databaseURL(dsn, name)
	db, err := sql.Open("postgres", dbDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	source := func(schema string) adapters.SourceAdapter {
		t.Helper()
		s := NewSource()
		if err := s.Connect(ctx, adapters.ConnectionConfig{Type: "postgres", DSN: dbDSN, Schema: schema}); err != nil {
			t.Fatalf("connect source: %v", err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	names := func(tables []adapters.TableSchema) []string {
		var out []string
		for _, tb := range tables {
			out = append(out, tb.Name)
		}
		return out
	}
	// refused checks that ListTables and preflight refuse exactly want.
	refused := func(s adapters.SourceAdapter, want ...string) {
		t.Helper()
		tables, err := s.ListTables(ctx)
		var dn *DottedNamesError
		if !errors.As(err, &dn) {
			t.Fatalf("ListTables = %v, %v; want a DottedNamesError", names(tables), err)
		}
		if strings.Join(dn.Tables, " ") != strings.Join(want, " ") {
			t.Errorf("refused %v, want %v", dn.Tables, want)
		}
		check, err := s.CheckPermissions(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(check.Errors) != 1 || !strings.Contains(check.Errors[0], want[0]) {
			t.Errorf("preflight errors = %q, want one naming %s", check.Errors, want[0])
		}
	}
	listed := func(s adapters.SourceAdapter, want ...string) {
		t.Helper()
		tables, err := s.ListTables(ctx)
		if err != nil {
			t.Fatalf("ListTables: %v", err)
		}
		if got := strings.Join(names(tables), " "); got != strings.Join(want, " ") {
			t.Errorf("ListTables = %s, want %s", got, strings.Join(want, " "))
		}
		check, err := s.CheckPermissions(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(check.Errors) != 0 {
			t.Errorf("preflight errors = %q, want none", check.Errors)
		}
	}

	// Case 1 of the issue: a dotted table in the own schema.
	exec(`CREATE TABLE "orders.2024" (id int PRIMARY KEY, total numeric(10,2))`)
	exec(`CREATE TABLE plain (id int PRIMARY KEY, v text)`)
	refused(source(""), `"public"."orders.2024"`)
	refused(source("public"), `"public"."orders.2024"`)

	// Case 2: a schema named like the part before the dot. orders."2024" is
	// a fine name on its own, but the dotted table is still refused.
	exec(`CREATE SCHEMA orders`)
	exec(`CREATE TABLE orders."2024" (id int PRIMARY KEY, total numeric(10,2))`)
	refused(source(""), `"public"."orders.2024"`)

	// The target leaves the dotted table out rather than failing: tables
	// that aren't migrated shouldn't stop a migration into this database.
	tgt := NewTarget()
	if err := tgt.Connect(ctx, adapters.ConnectionConfig{Type: "postgres", DSN: dbDSN}); err != nil {
		t.Fatal(err)
	}
	defer tgt.Close()
	tgtTables, err := tgt.ListTables(ctx)
	if err != nil {
		t.Fatalf("target ListTables: %v", err)
	}
	if got := strings.Join(names(tgtTables), " "); got != "plain orders.2024" {
		t.Errorf("target ListTables = %s, want plain orders.2024", got)
	}

	// Renamed, the rest migrates: orders.2024 now means orders."2024".
	exec(`ALTER TABLE "orders.2024" RENAME TO orders_2024`)
	listed(source(""), "orders_2024", "plain", "orders.2024")

	// A dotted schema: refused when its tables are named "schema.table",
	// fine as the connection's own schema, whose tables are named bare.
	exec(`CREATE SCHEMA "my.app"`)
	exec(`CREATE TABLE "my.app".t (id int PRIMARY KEY)`)
	refused(source(""), `"my.app"."t"`)
	listed(source("my.app"), "t")
	// ... but not a dotted table in it.
	exec(`CREATE TABLE "my.app"."t.x" (id int PRIMARY KEY)`)
	refused(source("my.app"), `"my.app"."t.x"`)
}

// databaseURL returns the postgres:// URL dsn pointed at database name.
func databaseURL(dsn, name string) string {
	i := strings.Index(dsn, "://")
	j := strings.IndexByte(dsn[i+3:], '/')
	if j < 0 {
		return dsn + "/" + name
	}
	rest := dsn[i+3+j+1:]
	query := ""
	if q := strings.IndexByte(rest, '?'); q >= 0 {
		query = rest[q:]
	}
	return dsn[:i+3+j+1] + name + query
}

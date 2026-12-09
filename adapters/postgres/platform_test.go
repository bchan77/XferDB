package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TestPlatformSchemasLeftOut covers #317: a metric_helpers schema, as the
// Spilo/KubeBlocks images make in every database, is no data to migrate. A
// whole-database connection lists neither its tables nor its objects, and
// doesn't offer it as a schema holding tables; one whose own schema is
// metric_helpers migrates it. On its own database of the
// XFERDB_TEST_TARGET_DSN server (a postgres:// URL).
func TestPlatformSchemasLeftOut(t *testing.T) {
	dsn := os.Getenv("XFERDB_TEST_TARGET_DSN")
	if dsn == "" || !strings.HasPrefix(dsn, "postgres") || !strings.Contains(dsn, "://") {
		t.Skip("XFERDB_TEST_TARGET_DSN (a postgres:// URL) not set; skipping live platform schemas test")
	}
	ctx := context.Background()
	name := fmt.Sprintf("xferdb_plat_%d", time.Now().UnixNano()%1e9)
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Skipf("can't create a database for the test: %v", err)
	}
	t.Cleanup(func() { admin.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)") }) //nolint:errcheck
	dbDSN := databaseURL(dsn, name)
	db, err := sql.Open("postgres", dbDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, stmt := range []string{
		`CREATE TABLE orders (id int PRIMARY KEY)`,
		`CREATE SCHEMA metric_helpers`,
		`CREATE TABLE metric_helpers.helper_state (k text PRIMARY KEY)`,
		`CREATE VIEW metric_helpers.table_bloat AS SELECT relname FROM pg_class`,
		`CREATE FUNCTION metric_helpers.bloat() RETURNS int LANGUAGE sql AS 'SELECT 1'`,
		`CREATE SCHEMA user_management`,
		`CREATE FUNCTION user_management.create_user(text) RETURNS void LANGUAGE sql AS ''`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	connect := func(schema string) adapters.SourceAdapter {
		t.Helper()
		src := NewSource()
		if err := src.Connect(ctx, adapters.ConnectionConfig{Type: "postgres", DSN: dbDSN, Schema: schema}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { src.Close() })
		return src
	}
	tableNames := func(src adapters.SourceAdapter) []string {
		t.Helper()
		tables, err := src.ListTables(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, tb := range tables {
			names = append(names, tb.Name)
		}
		return names
	}

	all := connect("")
	if got := tableNames(all); !reflect.DeepEqual(got, []string{"orders"}) {
		t.Errorf("tables = %v, want [orders]", got)
	}
	inv, err := all.(adapters.InventoryLister).Inventory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for kind, names := range inv.Objects {
		for _, n := range names {
			if strings.HasPrefix(n, "metric_helpers") || strings.HasPrefix(n, "user_management") {
				t.Errorf("inventory %s lists %s", kind, n)
			}
		}
	}
	others, err := schemasWithTables(ctx, all.(*Source).db)
	if err != nil {
		t.Fatal(err)
	}
	if len(others) != 0 {
		t.Errorf("schemas with tables = %v, want none", others)
	}

	own := connect("metric_helpers")
	if got := tableNames(own); !reflect.DeepEqual(got, []string{"helper_state"}) {
		t.Errorf("own schema metric_helpers: tables = %v, want [helper_state]", got)
	}
}

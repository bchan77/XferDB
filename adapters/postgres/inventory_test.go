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

// TestInventory lists a database holding one of each kind of object, in
// all-schemas mode and with Schema set, on its own database of the
// XFERDB_TEST_TARGET_DSN server (a postgres:// URL). An extension's own
// objects (pgcrypto's functions) and a table's row type stay out.
func TestInventory(t *testing.T) {
	dsn := os.Getenv("XFERDB_TEST_TARGET_DSN")
	if dsn == "" || !strings.HasPrefix(dsn, "postgres") || !strings.Contains(dsn, "://") {
		t.Skip("XFERDB_TEST_TARGET_DSN (a postgres:// URL) not set; skipping live postgres inventory test")
	}
	ctx := context.Background()
	name := fmt.Sprintf("xferdb_inv_%d", time.Now().UnixNano()%1e9)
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
		`CREATE EXTENSION IF NOT EXISTS pgcrypto`,
		`CREATE TYPE mood AS ENUM ('happy', 'sad')`,
		`CREATE DOMAIN posint AS int CHECK (VALUE > 0)`,
		`CREATE TABLE customers (id serial PRIMARY KEY, email text UNIQUE)`,
		`CREATE TABLE orders (id int PRIMARY KEY, customer_id int REFERENCES customers (id), total int CHECK (total >= 0))`,
		`CREATE INDEX orders_customer_idx ON orders (customer_id)`,
		`CREATE TABLE nokey (a int)`,
		`CREATE SEQUENCE invoice_no`,
		`CREATE VIEW order_totals AS SELECT customer_id, sum(total) AS t FROM orders GROUP BY 1`,
		`CREATE MATERIALIZED VIEW big AS SELECT * FROM order_totals`,
		`CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'`,
		`CREATE PROCEDURE cleanup() LANGUAGE sql AS 'SELECT 1'`,
		`CREATE TRIGGER orders_touch BEFORE INSERT ON orders FOR EACH ROW EXECUTE FUNCTION touch()`,
		`CREATE SCHEMA sales`,
		`CREATE TABLE sales.regions (id int PRIMARY KEY)`,
		`CREATE VIEW sales.region_ids AS SELECT id FROM sales.regions`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	inventoryOf := func(schema string) map[string][]string {
		t.Helper()
		src := NewSource()
		if err := src.Connect(ctx, adapters.ConnectionConfig{Type: "postgres", DSN: dbDSN, Schema: schema}); err != nil {
			t.Fatal(err)
		}
		defer src.Close()
		inv, err := src.(adapters.InventoryLister).Inventory(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return inv.Objects
	}
	want := map[string][]string{
		adapters.KindSchema:           {"public", "sales"},
		adapters.KindTable:            {"customers", "nokey", "orders", "sales.regions"},
		adapters.KindView:             {"order_totals", "sales.region_ids"},
		adapters.KindMaterializedView: {"big"},
		adapters.KindSequence:         {"customers_id_seq", "invoice_no"},
		adapters.KindPrimaryKey:       {"customers", "orders", "sales.regions"},
		adapters.KindIndex:            {"customers.customers_email_key", "orders.orders_customer_idx"},
		adapters.KindForeignKey:       {"orders.orders_customer_id_fkey"},
		adapters.KindCheck:            {"orders.orders_total_check"},
		adapters.KindTrigger:          {"orders.orders_touch"},
		adapters.KindFunction:         {"touch"},
		adapters.KindProcedure:        {"cleanup"},
		adapters.KindType:             {"mood", "posint"},
		adapters.KindExtension:        {"pgcrypto"},
	}
	got := inventoryOf("")
	for kind, names := range want {
		if !reflect.DeepEqual(got[kind], names) {
			t.Errorf("%s = %v, want %v", kind, got[kind], names)
		}
	}
	// With Schema set, only that schema, its names bare.
	sales := inventoryOf("sales")
	if !reflect.DeepEqual(sales[adapters.KindTable], []string{"regions"}) ||
		!reflect.DeepEqual(sales[adapters.KindView], []string{"region_ids"}) ||
		!reflect.DeepEqual(sales[adapters.KindSchema], []string{"sales"}) ||
		len(sales[adapters.KindFunction]) != 0 {
		t.Errorf("Schema sales: %v", sales)
	}
}

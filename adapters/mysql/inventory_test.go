package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	driver "github.com/go-sql-driver/mysql"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TestInventory lists a database holding one of each kind of object MySQL
// has, on a database of its own on the XFERDB_TEST_TARGET_DSN server.
func TestInventory(t *testing.T) {
	dsn := os.Getenv("XFERDB_TEST_TARGET_DSN")
	if dsn == "" {
		t.Skip("XFERDB_TEST_TARGET_DSN not set; skipping live MySQL inventory test")
	}
	cfg, err := driver.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	name := fmt.Sprintf("xferdb_inv_%d", time.Now().UnixNano()%1e9)
	cfg.DBName = ""
	admin, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Skipf("can't create a database for the test: %v", err)
	}
	t.Cleanup(func() { admin.Exec("DROP DATABASE IF EXISTS " + name) }) //nolint:errcheck
	cfg.DBName = name
	cfg.MultiStatements = false
	dbDSN := cfg.FormatDSN()
	db, err := sql.Open("mysql", dbDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, stmt := range []string{
		`CREATE TABLE customers (id int PRIMARY KEY, email varchar(100) UNIQUE)`,
		`CREATE TABLE orders (id int PRIMARY KEY, customer_id int, total int,
			CONSTRAINT orders_customer_fk FOREIGN KEY (customer_id) REFERENCES customers (id),
			CONSTRAINT orders_total_check CHECK (total >= 0))`,
		`CREATE TABLE nokey (a int)`,
		`CREATE VIEW order_totals AS SELECT customer_id, sum(total) AS t FROM orders GROUP BY customer_id`,
		`CREATE FUNCTION add1(i int) RETURNS int DETERMINISTIC RETURN i + 1`,
		`CREATE PROCEDURE cleanup() SELECT 1`,
		`CREATE TRIGGER orders_touch BEFORE INSERT ON orders FOR EACH ROW SET NEW.total = NEW.total`,
		`CREATE EVENT nightly ON SCHEDULE EVERY 1 DAY DISABLE DO SELECT 1`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", strings.SplitN(stmt, "\n", 2)[0], err)
		}
	}
	src := NewSource()
	if err := src.Connect(ctx, adapters.ConnectionConfig{Type: "mysql", DSN: dbDSN}); err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	inv, err := src.(adapters.InventoryLister).Inventory(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{
		adapters.KindTable:      {"customers", "nokey", "orders"},
		adapters.KindView:       {"order_totals"},
		adapters.KindPrimaryKey: {"customers", "orders"},
		// The foreign key's own index comes with it.
		adapters.KindIndex:      {"customers.email", "orders.orders_customer_fk"},
		adapters.KindForeignKey: {"orders.orders_customer_fk"},
		adapters.KindCheck:      {"orders.orders_total_check"},
		adapters.KindTrigger:    {"orders.orders_touch"},
		adapters.KindFunction:   {"add1"},
		adapters.KindProcedure:  {"cleanup"},
		adapters.KindEvent:      {"nightly"},
	}
	for kind, names := range want {
		if !reflect.DeepEqual(inv.Objects[kind], names) {
			t.Errorf("%s = %v, want %v", kind, inv.Objects[kind], names)
		}
	}
	if _, ok := inv.Objects[adapters.KindSequence]; ok {
		t.Error("MySQL has no sequences: the kind should be absent, not empty")
	}
}

package mysql

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TestDropAndTruncateReferencedTable covers #192: a rerun with recreate
// schema or truncate failed on a table another table's foreign key
// references (DROP: error 3730, TRUNCATE: error 1701). DropTable and
// TruncateTable now run with foreign key checks off, on a connection of
// their own, and must leave the pool's connections checking them.
//
// Requires a live MySQL; set XFERDB_TEST_TARGET_DSN (e.g.
// "root@tcp(127.0.0.1:3306)/xferdb_test"). Skipped otherwise.
func TestDropAndTruncateReferencedTable(t *testing.T) {
	dsn := os.Getenv("XFERDB_TEST_TARGET_DSN")
	if dsn == "" {
		t.Skip("XFERDB_TEST_TARGET_DSN not set; skipping live MySQL integration test")
	}
	ctx := context.Background()
	suffix := time.Now().UnixNano()
	parent := fmt.Sprintf("xferdb_fk_parent_%d", suffix)
	child := fmt.Sprintf("xferdb_fk_child_%d", suffix)

	tgt := &Target{schemas: make(map[string]*adapters.TableSchema)}
	if err := tgt.Connect(ctx, adapters.ConnectionConfig{Type: "mysql", DSN: dsn}); err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer tgt.Close()
	t.Cleanup(func() {
		tgt.DropTable(ctx, child)  //nolint:errcheck
		tgt.DropTable(ctx, parent) //nolint:errcheck
	})

	exec := func(q string) {
		t.Helper()
		if _, err := tgt.db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	setup := func() {
		t.Helper()
		exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY)", quote(parent)))
		exec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY, parent_id INT, FOREIGN KEY (parent_id) REFERENCES %s (id))",
			quote(child), quote(parent)))
		exec(fmt.Sprintf("INSERT IGNORE INTO %s VALUES (1), (2)", quote(parent)))
		exec(fmt.Sprintf("INSERT IGNORE INTO %s VALUES (1, 1), (2, 2)", quote(child)))
	}
	// checksOn fails unless every pooled connection still has
	// foreign_key_checks on.
	checksOn := func() {
		t.Helper()
		// Several at once, so the pool hands out the connection the
		// drop or truncate used, too.
		conns := make([]interface{ Close() error }, 0, 4)
		for i := 0; i < 4; i++ {
			c, err := tgt.db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			conns = append(conns, c)
			var on int
			if err := c.QueryRowContext(ctx, "SELECT @@SESSION.foreign_key_checks").Scan(&on); err != nil {
				t.Fatal(err)
			}
			if on != 1 {
				t.Errorf("a pooled connection has foreign_key_checks = %d, want 1", on)
			}
		}
		for _, c := range conns {
			c.Close()
		}
	}

	setup()
	if err := tgt.TruncateTable(ctx, parent); err != nil {
		t.Fatalf("truncate referenced table: %v", err)
	}
	checksOn()
	if err := tgt.TruncateTable(ctx, child); err != nil {
		t.Fatalf("truncate referencing table: %v", err)
	}

	setup()
	if err := tgt.DropTable(ctx, parent); err != nil {
		t.Fatalf("drop referenced table: %v", err)
	}
	checksOn()
	if err := tgt.DropTable(ctx, child); err != nil {
		t.Fatalf("drop referencing table: %v", err)
	}
}

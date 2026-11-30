package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// TestRerunWithForeignKeysLive covers #192 and its meeting with #203: a
// rerun into a target that already holds the tables and the foreign key
// between them. Recreate schema failed to drop the referenced table on
// MySQL (3730); truncate failed to empty it on MySQL (1701) and PostgreSQL
// (0A000), and, with the child table now copied first (it is the larger),
// would have had its rows refused (1452). Each rerun must complete, copy
// every row and leave the foreign key in place. Needs XFERDB_TEST_PAIRS_PG
// and XFERDB_TEST_PAIRS_MYSQL, as TestColumnDefaultsLive.
func TestRerunWithForeignKeysLive(t *testing.T) {
	pgAddr, myAddr := os.Getenv("XFERDB_TEST_PAIRS_PG"), os.Getenv("XFERDB_TEST_PAIRS_MYSQL")
	if pgAddr == "" || myAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG / XFERDB_TEST_PAIRS_MYSQL not set; skipping live foreign key rerun test")
	}
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, myAddr)

	for _, sn := range []string{"postgres", "mysql", "sqlite"} {
		for _, tn := range []string{"postgres", "mysql"} {
			t.Run(sn+"_to_"+tn, func(t *testing.T) {
				name := fmt.Sprintf("fkrr_%s_%s_%d", sn[:2], tn[:2], time.Now().UnixNano()%1e6)
				src, scfg := open(sn, name+"_s")
				defer src.Close()
				execDB(t, src, `CREATE TABLE customers (id int PRIMARY KEY, name varchar(20))`)
				execDB(t, src, `CREATE TABLE orders (id int PRIMARY KEY, customer_id int, total int,
					CONSTRAINT orders_customer_fk FOREIGN KEY (customer_id) REFERENCES customers (id))`)
				for i := 1; i <= 20; i++ {
					execDB(t, src, fmt.Sprintf(`INSERT INTO customers VALUES (%d, 'c%d')`, i, i))
				}
				for i := 1; i <= 100; i++ {
					execDB(t, src, fmt.Sprintf(`INSERT INTO orders VALUES (%d, %d, %d)`, i, i%20+1, i))
				}
				tgt, tcfg := open(tn, name+"_t")
				defer tgt.Close()

				meta, err := state.Open(filepath.Join(dir, name+".state"))
				if err != nil {
					t.Fatal(err)
				}
				defer meta.Close()
				ctx := context.Background()
				p := &adapters.Project{ID: name, Name: name, SourceConfig: scfg, TargetConfig: tcfg, CreatedAt: time.Now()}
				if err := meta.CreateProject(ctx, p); err != nil {
					t.Fatal(err)
				}
				for i, tc := range []adapters.TransferConfig{
					{TableWorkers: 1},                 // first run: creates the foreign key
					{TableWorkers: 1, Truncate: true}, // orders (the larger) copied first
					{TableWorkers: 2, Truncate: true},
					{TableWorkers: 1, RecreateSchema: true}, // drops customers while orders references it
				} {
					tc.Validation = "off"
					p.TransferConfig = tc
					mig := &adapters.Migration{ID: fmt.Sprintf("%s_%d", name, i), ProjectID: p.ID, Status: adapters.StatusPending, CreatedAt: time.Now()}
					if err := meta.CreateMigration(ctx, mig); err != nil {
						t.Fatal(err)
					}
					if err := New(mig.ID, p, meta).Run(ctx); err != nil {
						t.Fatalf("run %d (%+v): %v", i+1, tc, err)
					}
					var customers, orders, fks int
					if err := tgt.QueryRow(`SELECT (SELECT COUNT(*) FROM customers), (SELECT COUNT(*) FROM orders)`).Scan(&customers, &orders); err != nil {
						t.Fatal(err)
					}
					if customers != 20 || orders != 100 {
						t.Errorf("run %d: %d customers and %d orders, want 20 and 100", i+1, customers, orders)
					}
					q := `SELECT COUNT(*) FROM information_schema.table_constraints
						WHERE constraint_type = 'FOREIGN KEY' AND table_name = 'orders' AND table_schema = current_schema()`
					if tn == "mysql" {
						q = `SELECT COUNT(*) FROM information_schema.table_constraints
							WHERE constraint_type = 'FOREIGN KEY' AND table_name = 'orders' AND table_schema = DATABASE()`
					}
					if err := tgt.QueryRow(q).Scan(&fks); err != nil {
						t.Fatal(err)
					}
					if fks != 1 {
						t.Errorf("run %d: orders has %d foreign keys on the target, want 1", i+1, fks)
					}
				}
			})
		}
	}
}

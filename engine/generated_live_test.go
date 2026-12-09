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

// TestGeneratedColumnsLive migrates a PostgreSQL table with stored
// generated columns (#305). A PostgreSQL target gets them as generated
// columns again, whichever path made the schema (pg_dump by default when
// the host has it; the adapters with an exclusion) and with INSERT or COPY
// (--bulk-copy); the copied rows read the same and a new row's value is
// computed. MySQL and SQLite targets get plain columns holding the copied
// values. Needs XFERDB_TEST_PAIRS_PG (XFERDB_TEST_PAIRS_MYSQL adds MySQL).
func TestGeneratedColumnsLive(t *testing.T) {
	pgAddr, myAddr := os.Getenv("XFERDB_TEST_PAIRS_PG"), os.Getenv("XFERDB_TEST_PAIRS_MYSQL")
	if pgAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG not set; skipping live generated-column test")
	}
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, myAddr)
	type run struct {
		target        string
		exclude, bulk bool
	}
	runs := []run{{"postgres", false, false}, {"postgres", true, false}, {"postgres", false, true}, {"postgres", true, true}, {"sqlite", false, false}}
	if myAddr != "" {
		runs = append(runs, run{"mysql", false, false})
	}
	for _, r := range runs {
		t.Run(fmt.Sprintf("%s_exclude=%v_bulk=%v", r.target, r.exclude, r.bulk), func(t *testing.T) {
			ctx := context.Background()
			name := fmt.Sprintf("gen_%s_%d", r.target[:2], time.Now().UnixNano()%1e7)
			src, scfg := open("postgres", name+"_s")
			defer src.Close()
			for _, s := range []string{
				`CREATE SCHEMA sales`,
				`CREATE TABLE sales.orders (
					id int PRIMARY KEY, subtotal numeric(10,2) NOT NULL, tax numeric(10,2) NOT NULL DEFAULT 0,
					total numeric(10,2) GENERATED ALWAYS AS (subtotal + tax) STORED,
					full_name text, first_name text GENERATED ALWAYS AS (split_part(full_name, ' ', 1)) STORED,
					junk text)`,
				`INSERT INTO sales.orders (id, subtotal, tax, full_name) SELECT g, g * 10, g, 'Ann Lee ' || g FROM generate_series(1, 2500) g`,
			} {
				execDB(t, src, s)
			}
			tgt, tcfg := open(r.target, name+"_t")
			defer tgt.Close()

			meta, err := state.Open(filepath.Join(dir, name+".state"))
			if err != nil {
				t.Fatal(err)
			}
			defer meta.Close()
			p := &adapters.Project{ID: name, Name: name, SourceConfig: scfg, TargetConfig: tcfg, CreatedAt: time.Now()}
			p.TransferConfig.RecreateSchema = true
			p.TransferConfig.BulkCopy = r.bulk
			if r.exclude {
				p.TransferConfig.ExcludeColumns = map[string][]string{"sales.orders": {"junk"}}
			}
			if err := meta.CreateProject(ctx, p); err != nil {
				t.Fatal(err)
			}
			mig := &adapters.Migration{ID: name, ProjectID: p.ID, Status: adapters.StatusPending, CreatedAt: time.Now()}
			if err := meta.CreateMigration(ctx, mig); err != nil {
				t.Fatal(err)
			}
			if err := New(mig.ID, p, meta).Run(ctx); err != nil {
				t.Fatalf("migration: %v", err)
			}

			table := "sales.orders"
			switch r.target {
			case "mysql":
				table = "`sales.orders`"
			case "sqlite":
				table = `"sales.orders"`
			}
			q := `SELECT count(*), sum(total), min(first_name), max(first_name) FROM ` + table
			var n int
			var sum float64
			var lo, hi string
			if err := tgt.QueryRow(q).Scan(&n, &sum, &lo, &hi); err != nil {
				t.Fatal(err)
			}
			if n != 2500 || sum != 34388750 || lo != "Ann" || hi != "Ann" {
				t.Errorf("target: %d rows, sum(total) %v, first_name %q..%q; want 2500, 34388750, Ann", n, sum, lo, hi)
			}
			if r.target != "postgres" {
				return
			}
			var gen string
			if err := tgt.QueryRow(`SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'sales.orders'::regclass AND attgenerated = 's'`).Scan(&gen); err != nil || gen != "total,first_name" {
				t.Errorf("generated columns on the target: %q, %v; want total,first_name", gen, err)
			}
			execDB(t, tgt, `INSERT INTO sales.orders (id, subtotal, tax, full_name) VALUES (9999, 5, 1.5, 'Bo Diaz')`)
			var total float64
			var first string
			if err := tgt.QueryRow(`SELECT total, first_name FROM sales.orders WHERE id = 9999`).Scan(&total, &first); err != nil || total != 6.5 || first != "Bo" {
				t.Errorf("new row: total %v, first_name %q, %v; want 6.5, Bo", total, first, err)
			}
		})
	}
}

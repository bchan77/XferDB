package engine

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// TestPartitionedForeignKeysLive migrates PostgreSQL foreign keys that
// PostgreSQL clones per partition (#318): a partitioned table's own
// (single and composite column), and one referencing a partitioned table.
// With the adapters' schema (an exclusion) the source used to read them
// with each column repeated once per partition (42830); both schema paths
// must give the target the source's root-level foreign keys, once each.
// The pg_dump path leaves out the key referencing a partitioned table,
// which fails there for another reason (#320). Needs XFERDB_TEST_PAIRS_PG.
func TestPartitionedForeignKeysLive(t *testing.T) {
	pgAddr := os.Getenv("XFERDB_TEST_PAIRS_PG")
	if pgAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG not set; skipping live partitioned foreign-key test")
	}
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, "")
	for _, exclude := range []bool{false, true} {
		t.Run(fmt.Sprintf("exclude=%v", exclude), func(t *testing.T) {
			ctx := context.Background()
			name := fmt.Sprintf("pfk_%d", time.Now().UnixNano()%1e7)
			src, scfg := open("postgres", name+"_s")
			defer src.Close()
			for _, s := range []string{
				`CREATE SCHEMA inv`,
				`CREATE TABLE inv.products (id bigint PRIMARY KEY, junk text)`,
				`CREATE TABLE inv.bins (wh int, code text, PRIMARY KEY (wh, code))`,
				`CREATE TABLE inv.moves (id bigint, at date NOT NULL, product_id bigint NOT NULL REFERENCES inv.products ON DELETE CASCADE,
					wh int, code text, PRIMARY KEY (id, at), FOREIGN KEY (wh, code) REFERENCES inv.bins) PARTITION BY RANGE (at)`,
				`CREATE TABLE inv.moves_2024 PARTITION OF inv.moves FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')`,
				`CREATE TABLE inv.moves_2025 PARTITION OF inv.moves FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')`,
				`CREATE TABLE inv.moves_rest PARTITION OF inv.moves DEFAULT`,
				`CREATE TABLE inv.move_notes (id int PRIMARY KEY, move_id bigint, move_at date)`,
				`INSERT INTO inv.products SELECT g FROM generate_series(1, 100) g`,
				`INSERT INTO inv.bins SELECT g % 3, 'B' || g FROM generate_series(1, 30) g`,
				`INSERT INTO inv.moves SELECT g, date '2024-06-01' + g, g % 100 + 1, (g % 30 + 1) % 3, 'B' || (g % 30 + 1) FROM generate_series(1, 900) g`,
				`INSERT INTO inv.move_notes SELECT g, g, date '2024-06-01' + g FROM generate_series(1, 300) g`,
			} {
				execDB(t, src, s)
			}
			if exclude {
				execDB(t, src, `ALTER TABLE inv.move_notes ADD FOREIGN KEY (move_id, move_at) REFERENCES inv.moves (id, at)`)
			}
			tgt, tcfg := open("postgres", name+"_t")
			defer tgt.Close()
			meta, err := state.Open(filepath.Join(dir, name+".state"))
			if err != nil {
				t.Fatal(err)
			}
			defer meta.Close()
			p := &adapters.Project{ID: name, Name: name, SourceConfig: scfg, TargetConfig: tcfg, CreatedAt: time.Now()}
			p.TransferConfig.RecreateSchema = true
			if exclude {
				p.TransferConfig.ExcludeColumns = map[string][]string{"inv.products": {"junk"}}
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
			q := `SELECT conrelid::regclass::text || ' ' || conname || ' ' || pg_get_constraintdef(oid)
				FROM pg_constraint WHERE contype = 'f' AND conparentid = 0 ORDER BY 1`
			fks := func(db *sql.DB) []string {
				rows, err := db.Query(q)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				var out []string
				for rows.Next() {
					var s string
					if err := rows.Scan(&s); err != nil {
						t.Fatal(err)
					}
					out = append(out, s)
				}
				return out
			}
			want, got := fks(src), fks(tgt)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("foreign keys on the target:\n  %v\nwant\n  %v", got, want)
			}
		})
	}
}

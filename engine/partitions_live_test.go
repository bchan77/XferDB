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

// TestPartitionedTablesLive migrates PostgreSQL partitioned tables (range
// with a default partition, hash, list; #310) to PostgreSQL, with pg_dump's
// schema (the target keeps the partitions; needs pg_dump on the host) and
// the adapters' (one plain table), with INSERT and COPY. Each table is
// migrated once, through its root: the target has every row once, and the
// partitions aren't listed. Needs XFERDB_TEST_PAIRS_PG.
func TestPartitionedTablesLive(t *testing.T) {
	pgAddr := os.Getenv("XFERDB_TEST_PAIRS_PG")
	if pgAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG not set; skipping live partitioned-table test")
	}
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, "")
	for _, c := range []struct{ exclude, bulk bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		t.Run(fmt.Sprintf("exclude=%v_bulk=%v", c.exclude, c.bulk), func(t *testing.T) {
			ctx := context.Background()
			name := fmt.Sprintf("part_%d", time.Now().UnixNano()%1e7)
			src, scfg := open("postgres", name+"_s")
			defer src.Close()
			for _, s := range []string{
				`CREATE SCHEMA audit`,
				`CREATE TABLE audit.moves (id bigint, at date NOT NULL, qty int, junk text, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)`,
				`CREATE TABLE audit.moves_2024 PARTITION OF audit.moves FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')`,
				`CREATE TABLE audit.moves_2025 PARTITION OF audit.moves FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')
					PARTITION BY HASH (id)`, // a sub-partitioned partition
				`CREATE TABLE audit.moves_2025_a PARTITION OF audit.moves_2025 FOR VALUES WITH (modulus 2, remainder 0)`,
				`CREATE TABLE audit.moves_2025_b PARTITION OF audit.moves_2025 FOR VALUES WITH (modulus 2, remainder 1)`,
				`CREATE TABLE audit.moves_other PARTITION OF audit.moves DEFAULT`,
				`CREATE INDEX moves_qty ON audit.moves (qty)`,
				`INSERT INTO audit.moves (id, at, qty) SELECT g, date '2023-12-01' + (g % 900), g % 7 FROM generate_series(1, 3000) g`,
				`CREATE TABLE audit.logins (id int PRIMARY KEY, who text, junk text) PARTITION BY HASH (id)`,
				`CREATE TABLE audit.logins_0 PARTITION OF audit.logins FOR VALUES WITH (modulus 2, remainder 0)`,
				`CREATE TABLE audit.logins_1 PARTITION OF audit.logins FOR VALUES WITH (modulus 2, remainder 1)`,
				`INSERT INTO audit.logins SELECT g, 'u' || g FROM generate_series(1, 1500) g`,
				`CREATE TABLE audit.pays (id int, kind text, junk text, PRIMARY KEY (id, kind)) PARTITION BY LIST (kind)`,
				`CREATE TABLE audit.pays_card PARTITION OF audit.pays FOR VALUES IN ('card')`,
				`CREATE TABLE audit.pays_rest PARTITION OF audit.pays DEFAULT`,
				`INSERT INTO audit.pays SELECT g, (ARRAY['card','bank','cash'])[g % 3 + 1] FROM generate_series(1, 900) g`,
				`ANALYZE`,
			} {
				execDB(t, src, s)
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
			p.TransferConfig.BulkCopy = c.bulk
			if c.exclude {
				p.TransferConfig.ExcludeColumns = map[string][]string{"audit.moves": {"junk"}}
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
			tables, err := meta.GetTableProgress(ctx, mig.ID)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, mt := range tables {
				names = append(names, mt.TableName)
			}
			if len(names) != 3 {
				t.Errorf("migrated tables %v, want the three roots", names)
			}
			for _, tc := range []struct {
				table string
				rows  int64
			}{{"audit.moves", 3000}, {"audit.logins", 1500}, {"audit.pays", 900}} {
				var n, distinct int64
				if err := tgt.QueryRow(`SELECT count(*), count(DISTINCT id) FROM `+tc.table).Scan(&n, &distinct); err != nil {
					t.Fatal(err)
				}
				if n != tc.rows || distinct != tc.rows {
					t.Errorf("%s on the target: %d rows, %d distinct ids; want %d", tc.table, n, distinct, tc.rows)
				}
			}
			var parts int
			if err := tgt.QueryRow(`SELECT count(*) FROM pg_class WHERE relispartition AND relkind IN ('r', 'p')`).Scan(&parts); err != nil {
				t.Fatal(err)
			}
			// pg_dump keeps the 9 partitions; the adapters make one plain
			// table per root (an exclusion turns pg_dump off for the run).
			if want := map[bool]int{false: 9, true: 0}[c.exclude]; parts != want {
				t.Errorf("%d partitions on the target, want %d", parts, want)
			}
		})
	}
}

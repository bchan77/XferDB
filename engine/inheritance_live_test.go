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

// TestInheritanceLive migrates a PostgreSQL table that others INHERITS from
// (#313) to PostgreSQL, with pg_dump's schema (the target keeps the
// inheritance; needs pg_dump on the host) and the adapters' (plain tables),
// with INSERT and COPY. The parent's own rows are copied into the parent
// and each child's into the child, once: the source reads the parent with
// ONLY. Needs XFERDB_TEST_PAIRS_PG.
func TestInheritanceLive(t *testing.T) {
	pgAddr := os.Getenv("XFERDB_TEST_PAIRS_PG")
	if pgAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG not set; skipping live inheritance test")
	}
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, "")
	for _, c := range []struct{ exclude, bulk bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		t.Run(fmt.Sprintf("exclude=%v_bulk=%v", c.exclude, c.bulk), func(t *testing.T) {
			ctx := context.Background()
			name := fmt.Sprintf("inh_%d", time.Now().UnixNano()%1e7)
			src, scfg := open("postgres", name+"_s")
			defer src.Close()
			for _, s := range []string{
				`CREATE SCHEMA audit`,
				`CREATE TABLE audit.event_base (id bigint PRIMARY KEY, at timestamptz NOT NULL DEFAULT now(), note text, junk text)`,
				`CREATE TABLE audit.security_events (severity int) INHERITS (audit.event_base)`,
				`CREATE TABLE audit.system_events () INHERITS (audit.event_base)`,
				`ALTER TABLE audit.security_events ADD PRIMARY KEY (id)`,
				`ALTER TABLE audit.system_events ADD PRIMARY KEY (id)`,
				`INSERT INTO audit.event_base (id, note) SELECT g, 'base' FROM generate_series(1, 50) g`,
				`INSERT INTO audit.security_events (id, note, severity) SELECT g, 'sec', g % 5 FROM generate_series(1001, 1600) g`,
				`INSERT INTO audit.system_events (id, note) SELECT g, 'sys' FROM generate_series(5001, 5400) g`,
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
				p.TransferConfig.ExcludeColumns = map[string][]string{"audit.event_base": {"junk"}}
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
			for _, tc := range []struct {
				table, note string
				rows        int64
			}{{"audit.event_base", "base", 50}, {"audit.security_events", "sec", 600}, {"audit.system_events", "sys", 400}} {
				var n, other int64
				if err := tgt.QueryRow(`SELECT count(*), count(*) FILTER (WHERE note <> $1) FROM ONLY `+tc.table, tc.note).Scan(&n, &other); err != nil {
					t.Fatal(err)
				}
				if n != tc.rows || other != 0 {
					t.Errorf("%s on the target holds %d rows (%d of another table's); want %d of its own", tc.table, n, other, tc.rows)
				}
			}
			if !c.exclude {
				var all int64
				if err := tgt.QueryRow(`SELECT count(*) FROM audit.event_base`).Scan(&all); err != nil || all != 1050 {
					t.Errorf("event_base with its children: %d rows, %v; want 1050 as on the source", all, err)
				}
			}
		})
	}
}

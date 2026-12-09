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

// TestIdentityAlwaysLive migrates a PostgreSQL table keyed by a GENERATED
// ALWAYS identity column (#306) to PostgreSQL, with pg_dump's schema (the
// column stays ALWAYS; the host needs pg_dump) and the adapters' (it
// becomes BY DEFAULT), with INSERT and COPY. The source's keys are kept and
// a new row on the target gets the next one. Needs XFERDB_TEST_PAIRS_PG.
func TestIdentityAlwaysLive(t *testing.T) {
	pgAddr := os.Getenv("XFERDB_TEST_PAIRS_PG")
	if pgAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG not set; skipping live identity-always test")
	}
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, "")
	for _, c := range []struct{ exclude, bulk bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		t.Run(fmt.Sprintf("exclude=%v_bulk=%v", c.exclude, c.bulk), func(t *testing.T) {
			ctx := context.Background()
			name := fmt.Sprintf("idal_%d", time.Now().UnixNano()%1e7)
			src, scfg := open("postgres", name+"_s")
			defer src.Close()
			for _, s := range []string{
				`CREATE SCHEMA audit`,
				`CREATE TABLE audit.ddl_log (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, command text, junk text)`,
				`INSERT INTO audit.ddl_log (command) SELECT 'cmd ' || g FROM generate_series(1, 1200) g`,
				`DELETE FROM audit.ddl_log WHERE id % 3 = 0`, // keys with gaps: 800 rows up to 1199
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
				p.TransferConfig.ExcludeColumns = map[string][]string{"audit.ddl_log": {"junk"}}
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
			q := `SELECT count(*), sum(id), max(id) FROM audit.ddl_log`
			var sn, ssum, smax, tn, tsum, tmax int64
			if err := src.QueryRow(q).Scan(&sn, &ssum, &smax); err != nil {
				t.Fatal(err)
			}
			if err := tgt.QueryRow(q).Scan(&tn, &tsum, &tmax); err != nil {
				t.Fatal(err)
			}
			if tn != sn || tsum != ssum {
				t.Errorf("target %d rows, sum(id) %d; source %d, %d", tn, tsum, sn, ssum)
			}
			var id int64
			if err := tgt.QueryRow(`INSERT INTO audit.ddl_log (command) VALUES ('new') RETURNING id`).Scan(&id); err != nil || id <= 1200 {
				t.Errorf("a new row got id %d, %v; want one past the source's 1200", id, err)
			}
		})
	}
}

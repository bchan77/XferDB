package engine

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// TestIndexMethodsLive migrates a PostgreSQL table with gist, gin, brin,
// hash, partial, expression, INCLUDE and operator-class indexes, some
// needing an extension (pg_trgm, btree_gist), when the adapters make the
// schema (#311; forced by a column exclusion). A PostgreSQL target gets
// each index as the source defines it, with a renamed column renamed in
// it too; a SQLite target still gets plain indexes. Needs
// XFERDB_TEST_PAIRS_PG.
func TestIndexMethodsLive(t *testing.T) {
	pgAddr := os.Getenv("XFERDB_TEST_PAIRS_PG")
	if pgAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG not set; skipping live index-method test")
	}
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, "")
	for _, c := range []struct {
		target string
		rename bool
	}{{"postgres", false}, {"postgres", true}, {"sqlite", false}} {
		t.Run(fmt.Sprintf("%s_rename=%v", c.target, c.rename), func(t *testing.T) {
			ctx := context.Background()
			name := fmt.Sprintf("ixm_%d", time.Now().UnixNano()%1e7)
			src, scfg := open("postgres", name+"_s")
			defer src.Close()
			for _, s := range []string{
				`CREATE EXTENSION pg_trgm`,
				`CREATE EXTENSION btree_gist`,
				`CREATE TABLE places (id bigint PRIMARY KEY, owner_id bigint NOT NULL, email text NOT NULL, name text,
					location point, attrs jsonb, doc tsvector, valid daterange, at date, sku text, active boolean, junk text)`,
				`CREATE INDEX places_location_gist ON places USING gist (location)`,
				`CREATE INDEX places_attrs_gin ON places USING gin (attrs jsonb_path_ops)`,
				`CREATE INDEX places_doc_gin ON places USING gin (doc)`,
				`CREATE INDEX places_name_trgm ON places USING gin (name gin_trgm_ops)`,
				`CREATE INDEX places_at_brin ON places USING brin (at)`,
				`CREATE INDEX places_sku_hash ON places USING hash (sku)`,
				`CREATE INDEX places_active_name ON places (name) WHERE active`,
				`CREATE UNIQUE INDEX places_email_lower ON places (lower(email))`,
				`CREATE INDEX places_owner_incl ON places (owner_id) INCLUDE (name)`,
				`CREATE INDEX places_owner_valid ON places USING gist (owner_id, valid)`,
				`INSERT INTO places SELECT g, g % 50, 'U' || g || '@x.org', 'place ' || g, point(g, g), jsonb_build_object('k', g % 7),
					to_tsvector('english', 'shop number ' || g), daterange(date '2025-01-01' + g, date '2025-01-01' + g + 3),
					date '2025-01-01' + g % 365, 'SKU' || g, g % 2 = 0, 'j' FROM generate_series(1, 2000) g`,
			} {
				execDB(t, src, s)
			}
			tgt, tcfg := open(c.target, name+"_t")
			defer tgt.Close()
			meta, err := state.Open(filepath.Join(dir, name+".state"))
			if err != nil {
				t.Fatal(err)
			}
			defer meta.Close()
			p := &adapters.Project{ID: name, Name: name, SourceConfig: scfg, TargetConfig: tcfg, CreatedAt: time.Now()}
			p.TransferConfig.RecreateSchema = true
			p.TransferConfig.ExcludeColumns = map[string][]string{"places": {"junk"}}
			if c.rename {
				p.TransferConfig.RenameColumns = map[string]map[string]string{"places": {"email": "email_address", "name": "title"}}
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
			if c.target != "postgres" {
				var n int
				if err := tgt.QueryRow(`SELECT count(*) FROM places`).Scan(&n); err != nil || n != 2000 {
					t.Errorf("sqlite target: %d rows, %v", n, err)
				}
				return
			}
			q := `SELECT indexrelid::regclass::text, regexp_replace(pg_get_indexdef(indexrelid), '^.* USING ', 'USING ')
				FROM pg_index WHERE indrelid = 'places'::regclass AND NOT indisprimary ORDER BY 1`
			read := func(q string, db *sql.DB) map[string]string {
				rows, err := db.Query(q)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				out := map[string]string{}
				for rows.Next() {
					var n, d string
					if err := rows.Scan(&n, &d); err != nil {
						t.Fatal(err)
					}
					out[n] = d
				}
				return out
			}
			want, got := read(q, src), read(q, tgt)
			if len(got) != len(want) {
				t.Errorf("target has %d indexes, source %d: %v", len(got), len(want), got)
			}
			for n, d := range want {
				if c.rename {
					d = strings.NewReplacer("lower(email)", "lower(email_address)", "(name)", "(title)", "(name gin_trgm_ops)", "(title gin_trgm_ops)").Replace(d)
				}
				if got[n] != d {
					t.Errorf("index %s on the target:\n  %s\nwant\n  %s", n, got[n], d)
				}
			}
			var n int
			if err := tgt.QueryRow(`SELECT count(*) FROM places`).Scan(&n); err != nil || n != 2000 {
				t.Errorf("target: %d rows, %v", n, err)
			}
		})
	}
}

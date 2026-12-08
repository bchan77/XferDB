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

// TestUserTypesLive migrates PostgreSQL tables whose columns use
// user-defined types (#304): domains (one over an enum, with checks and a
// default), enums (and an array of one), a composite holding a domain, a
// range and its multirange, in a schema of their own and in the source's
// own. With an exclusion, so the adapters (not pg_dump) make the schema.
// Needs XFERDB_TEST_PAIRS_PG.
func TestUserTypesLive(t *testing.T) {
	pgAddr := os.Getenv("XFERDB_TEST_PAIRS_PG")
	if pgAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG not set; skipping live user-type test")
	}
	ctx := context.Background()
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, "")
	name := fmt.Sprintf("utypes_%d", time.Now().UnixNano()%1e6)
	src, scfg := open("postgres", name+"_s")
	defer src.Close()
	var multirange bool
	if err := src.QueryRow(`SELECT current_setting('server_version_num')::int >= 140000`).Scan(&multirange); err != nil {
		t.Fatal(err)
	}
	stmts := []string{
		`CREATE SCHEMA core`,
		`CREATE TYPE core.status AS ENUM ('new', 'it''s done')`,
		`CREATE DOMAIN core.code AS char(2) CHECK (VALUE ~ '^[A-Z]{2}$')`,
		`CREATE DOMAIN core.open_status AS core.status DEFAULT 'new' NOT NULL CHECK (VALUE <> 'it''s done')`,
		`CREATE TYPE core.address AS (line text, country core.code)`,
		`CREATE TYPE band AS RANGE (SUBTYPE = numeric)`,
		`CREATE TABLE core.things (
			id int PRIMARY KEY, country core.code, status core.open_status,
			history core.status[], addr core.address, price band, junk text)`,
		`INSERT INTO core.things VALUES
			(1, 'NZ', 'new', '{new,"it''s done"}', ROW('1 Main St', 'NZ'), '[1.5,9)', 'x'),
			(2, NULL, DEFAULT, NULL, NULL, NULL, 'y')`,
	}
	if multirange {
		stmts = append(stmts, `ALTER TABLE core.things ADD COLUMN bands band_multirange`, `UPDATE core.things SET bands = '{[1,2),[5,6)}' WHERE id = 1`)
	}
	for _, s := range stmts {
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
	p.TransferConfig.ExcludeColumns = map[string][]string{"core.things": {"junk"}}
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

	cols := `country, status, history, addr, price`
	if multirange {
		cols += `, bands`
	}
	q := `SELECT string_agg(concat_ws('|', id, ` + cols + `), ';' ORDER BY id) FROM core.things`
	var want, got string
	if err := src.QueryRow(q).Scan(&want); err != nil {
		t.Fatal(err)
	}
	if err := tgt.QueryRow(q).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("target rows %q, want %q", got, want)
	}
	// The types are the source's: the column types, the domain's checks
	// and default.
	var colTypes string
	if err := tgt.QueryRow(`SELECT string_agg(format_type(atttypid, atttypmod), ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'core.things'::regclass AND attnum > 0 AND NOT attisdropped`).Scan(&colTypes); err != nil {
		t.Fatal(err)
	}
	wantTypes := "integer,core.code,core.open_status,core.status[],core.address,band"
	if multirange {
		wantTypes += ",band_multirange"
	}
	if colTypes != wantTypes {
		t.Errorf("target column types %s, want %s", colTypes, wantTypes)
	}
	if _, err := tgt.Exec(`INSERT INTO core.things (id, country) VALUES (3, 'nz')`); err == nil {
		t.Error("the target's core.code domain took 'nz': its CHECK is missing")
	}
	execDB(t, tgt, `INSERT INTO core.things (id) VALUES (4)`)
	var status string
	if err := tgt.QueryRow(`SELECT status FROM core.things WHERE id = 4`).Scan(&status); err != nil || status != "new" {
		t.Errorf("the open_status domain's default gave %q, %v; want new", status, err)
	}

	// A second run finds the types there and keeps them.
	mig2 := &adapters.Migration{ID: name + "b", ProjectID: p.ID, Status: adapters.StatusPending, CreatedAt: time.Now()}
	if err := meta.CreateMigration(ctx, mig2); err != nil {
		t.Fatal(err)
	}
	p.TransferConfig.RecreateSchema = true
	if err := New(mig2.ID, p, meta).Run(ctx); err != nil {
		t.Fatalf("second migration: %v", err)
	}
}

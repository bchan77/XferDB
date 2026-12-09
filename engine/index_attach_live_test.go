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

// TestIndexAttachLive migrates, through pg_dump, a partitioned table whose
// key and unique index another table's foreign key references (#320).
// pg_dump's post-data attaches each partition's index to the root's
// (INDEX ATTACH), and the root's stays invalid until all are attached: the
// attaches were left out, so the foreign key failed with 42830. Every index
// must be valid on the target, and the foreign keys there. Needs
// XFERDB_TEST_PAIRS_PG.
func TestIndexAttachLive(t *testing.T) {
	pgAddr := os.Getenv("XFERDB_TEST_PAIRS_PG")
	if pgAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG not set; skipping live index attach test")
	}
	ctx := context.Background()
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, "")
	name := fmt.Sprintf("iat_%d", time.Now().UnixNano()%1e7)
	src, scfg := open("postgres", name+"_s")
	defer src.Close()
	for _, s := range []string{
		`CREATE SCHEMA "Inv Ledger"`,
		`CREATE TABLE "Inv Ledger".moves (id bigint, at date NOT NULL, ref text NOT NULL, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)`,
		`CREATE UNIQUE INDEX "Moves By Ref" ON "Inv Ledger".moves (ref, at)`,
		`CREATE TABLE "Inv Ledger".moves_2024 PARTITION OF "Inv Ledger".moves FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')`,
		`CREATE TABLE "Inv Ledger".moves_rest PARTITION OF "Inv Ledger".moves DEFAULT`,
		`CREATE TABLE "Inv Ledger".notes (id int PRIMARY KEY, move_id bigint, move_at date, ref text,
			FOREIGN KEY (move_id, move_at) REFERENCES "Inv Ledger".moves (id, at),
			FOREIGN KEY (ref, move_at) REFERENCES "Inv Ledger".moves (ref, at))`,
		`INSERT INTO "Inv Ledger".moves SELECT g, date '2024-06-01' + g, 'r' || g FROM generate_series(1, 600) g`,
		`INSERT INTO "Inv Ledger".notes SELECT g, g, date '2024-06-01' + g, 'r' || g FROM generate_series(1, 200) g`,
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
	var invalid, fks int
	if err := tgt.QueryRow(`SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'Inv Ledger' AND NOT i.indisvalid`).Scan(&invalid); err != nil {
		t.Fatal(err)
	}
	if invalid != 0 {
		t.Errorf("%d invalid indexes on the target; want every partition's index attached", invalid)
	}
	// Each foreign key to a partitioned table has a clone per partition,
	// conparentid naming the one declared.
	if err := tgt.QueryRow(`SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND conparentid = 0
		AND conrelid = '"Inv Ledger".notes'::regclass`).Scan(&fks); err != nil {
		t.Fatal(err)
	}
	if fks != 2 {
		t.Errorf("%d foreign keys on notes, want 2", fks)
	}
}

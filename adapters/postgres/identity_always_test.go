package postgres

import (
	"context"
	"os"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// A GENERATED ALWAYS identity column (as pg_dump makes it from such a
// source, #306) takes the source's keys from a batch and from a live
// apply's upsert, and an applied update whose new row repeats the key
// doesn't touch it. Needs XFERDB_TEST_TARGET_DSN.
func TestIdentityAlwaysWrites(t *testing.T) {
	dsn := os.Getenv("XFERDB_TEST_TARGET_DSN")
	if dsn == "" {
		t.Skip("XFERDB_TEST_TARGET_DSN not set; skipping live postgres integration test")
	}
	ctx := context.Background()
	tgt := NewTarget()
	if err := tgt.Connect(ctx, adapters.ConnectionConfig{Type: "postgres", DSN: dsn}); err != nil {
		t.Fatal(err)
	}
	defer tgt.Close()
	db := tgt.(*Target).db
	for _, s := range []string{
		`DROP TABLE IF EXISTS ident_always`,
		`CREATE TABLE ident_always (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v text)`,
	} {
		if _, err := db.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	defer db.Exec(`DROP TABLE IF EXISTS ident_always`)

	if err := tgt.WriteBatch(ctx, "ident_always", &adapters.Batch{Size: 2, Records: []map[string]interface{}{
		{"id": int64(10), "v": "a"}, {"id": int64(20), "v": "b"},
	}}); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	ap := tgt.(adapters.ChangeApplier)
	if err := ap.PrepareChangeState(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err := ap.BeginChanges(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Upsert(ctx, "ident_always", []map[string]interface{}{{"id": int64(30), "v": "c"}}); err != nil {
		t.Fatalf("apply upsert: %v", err)
	}
	n, err := tx.Update(ctx, "ident_always", []adapters.RowUpdate{{
		Key: map[string]interface{}{"id": int64(20)}, Set: map[string]interface{}{"id": int64(20), "v": "B"},
	}})
	if err != nil || n != 1 {
		t.Fatalf("apply update: %d rows, %v", n, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var got string
	if err := db.QueryRow(`SELECT string_agg(id || '=' || v, ',' ORDER BY id) FROM ident_always`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "10=a,20=B,30=c" {
		t.Errorf("rows %q, want 10=a,20=B,30=c", got)
	}
}

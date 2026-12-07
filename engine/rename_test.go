package engine

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
	"gitea.homelab.local/nextdevops/XferDB/validate"
)

func renameConfig() adapters.TransferConfig {
	return adapters.TransferConfig{
		BatchSize: 2, TableWorkers: 2,
		RenameTables:  map[string]string{"users": "customers"},
		RenameColumns: map[string]map[string]string{"users": {"email": "mail", "ssn": "tax_id"}, "orders": {"user_email": "customer_mail"}},
	}
}

// Renames (#106): the target gets the new table and column names, with the
// foreign key, unique index and CHECK following them, and validation pairs
// the renamed table and columns, so the run passes.
func TestRenames(t *testing.T) {
	cfg := renameConfig()
	cfg.Transforms = map[string]map[string]string{"users": {"note": "default:none"}}
	runErr, tgtPath, val := runTransformed(t, cfg, validate.LevelL3)
	if runErr != nil {
		t.Fatal(runErr)
	}
	for _, v := range val {
		if !strings.Contains(v, ":pass:") {
			t.Errorf("validation: %s", v)
		}
	}
	tgt, err := sql.Open("sqlite3", tgtPath)
	if err != nil {
		t.Fatal(err)
	}
	defer tgt.Close()
	rows, err := tgt.Query(`SELECT name, sql FROM sqlite_master WHERE type = 'table' ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	ddl := map[string]string{}
	for rows.Next() {
		var n, s string
		rows.Scan(&n, &s)
		ddl[n] = s
	}
	rows.Close()
	if _, ok := ddl["users"]; ok || ddl["customers"] == "" || ddl["orders"] == "" {
		t.Fatalf("target tables: %v", ddl)
	}
	for _, want := range []string{"mail", "tax_id"} {
		if !strings.Contains(ddl["customers"], want) {
			t.Errorf("customers has no %s: %s", want, ddl["customers"])
		}
	}
	var mail, note string
	if err := tgt.QueryRow(`SELECT mail, note FROM customers WHERE id = 2`).Scan(&mail, &note); err != nil || mail != "b@x" || note != "none" {
		t.Errorf("customers row 2: %q %q %v", mail, note, err)
	}
	var fkTable, fkTo string
	if err := tgt.QueryRow(`SELECT "table", "to" FROM pragma_foreign_key_list('orders')`).Scan(&fkTable, &fkTo); err != nil || fkTable != "customers" || fkTo != "mail" {
		t.Errorf("orders' foreign key: %s(%s) %v", fkTable, fkTo, err)
	}
	var n int
	if err := tgt.QueryRow(`SELECT count(*) FROM orders WHERE customer_mail IS NOT NULL`).Scan(&n); err != nil || n != 2 {
		t.Errorf("orders.customer_mail: %d %v", n, err)
	}
	// The renamed unique index holds on the renamed column.
	if _, err := tgt.Exec(`INSERT INTO customers (id, mail) VALUES (9, 'a@x')`); err == nil {
		t.Error("a duplicate mail was accepted: the unique index wasn't made on the renamed column")
	}
}

// L3 finds a changed row of a renamed table by its key, reading the target
// under its new names.
func TestRenamesRowDiff(t *testing.T) {
	cfg := renameConfig()
	runErr, tgtPath, _ := runTransformed(t, cfg, validate.LevelL2)
	if runErr != nil {
		t.Fatal(runErr)
	}
	tgt, err := sql.Open("sqlite3", tgtPath)
	if err != nil {
		t.Fatal(err)
	}
	defer tgt.Close()
	if _, err := tgt.Exec(`UPDATE customers SET tax_id = '999' WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	srcPath := strings.TrimSuffix(tgtPath, "tgt.db") + "src.db"
	p := &adapters.Project{ID: "p1",
		SourceConfig:   adapters.ConnectionConfig{Type: "sqlite", DSN: srcPath},
		TargetConfig:   adapters.ConnectionConfig{Type: "sqlite", DSN: tgtPath},
		TransferConfig: cfg, CreatedAt: time.Now()}
	var got []state.ValidationTable
	if err := validate.Run(context.Background(), validate.Request{Project: p, Tables: []string{"users"}, Level: validate.LevelL3},
		func(r state.ValidationTable) { got = append(got, r) }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Result != state.ValidationFail || got[0].DiffMismatch != 1 || len(got[0].Diffs) != 1 || got[0].Diffs[0].Columns[0] != "ssn" {
		t.Fatalf("validation: %+v", got)
	}
}

func TestRenamesRefused(t *testing.T) {
	cfg := adapters.TransferConfig{RenameTables: map[string]string{"users": "orders"}}
	if err, _, _ := runTransformed(t, cfg, validate.LevelL1); err == nil || !strings.Contains(err.Error(), "would both be orders") {
		t.Errorf("rename onto another table: %v", err)
	}
	cfg = adapters.TransferConfig{ExcludeColumns: map[string][]string{"users": {"ssn"}}, RenameColumns: map[string]map[string]string{"users": {"ssn": "x"}}}
	if err, _, _ := runTransformed(t, cfg, validate.LevelL1); err == nil || !strings.Contains(err.Error(), "no such column among those copied") {
		t.Errorf("rename an excluded column: %v", err)
	}
	if err := CheckLive(renameConfig()); err == nil {
		t.Error("CheckLive accepted renames")
	}
}

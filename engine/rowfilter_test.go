package engine

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
	"gitea.homelab.local/nextdevops/XferDB/validate"
)

// runFiltered migrates sqlite tables items (100 rows, integer key) and
// logs (no key, 30 rows) with cfg, then validates at L2.
func runFiltered(t *testing.T, cfg adapters.TransferConfig) (runErr error, tgtPath string, val []string) {
	t.Helper()
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "src.db")
	tgtPath = filepath.Join(dir, "tgt.db")
	src, err := sql.Open("sqlite3", srcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	for _, stmt := range []string{
		`CREATE TABLE items (id INTEGER PRIMARY KEY, kind TEXT)`,
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 100)
		 INSERT INTO items SELECT i, CASE WHEN i % 4 = 0 THEN 'keep' ELSE 'drop' END FROM n`,
		`CREATE TABLE logs (msg TEXT, lvl INTEGER)`,
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 30)
		 INSERT INTO logs SELECT 'm' || i, i % 3 FROM n`,
	} {
		if _, err := src.Exec(stmt); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	meta, err := state.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meta.Close() })
	p := &adapters.Project{
		ID: "p1", Name: "rows",
		SourceConfig:   adapters.ConnectionConfig{Type: "sqlite", DSN: srcPath},
		TargetConfig:   adapters.ConnectionConfig{Type: "sqlite", DSN: tgtPath},
		TransferConfig: cfg, CreatedAt: time.Now(),
	}
	ctx := context.Background()
	if err := meta.CreateProject(ctx, p); err != nil {
		t.Fatal(err)
	}
	mig := &adapters.Migration{ID: "m1", ProjectID: p.ID, Status: adapters.StatusPending, CreatedAt: time.Now()}
	if err := meta.CreateMigration(ctx, mig); err != nil {
		t.Fatal(err)
	}
	if runErr = New(mig.ID, p, meta).Run(ctx); runErr != nil {
		return runErr, tgtPath, nil
	}
	err = validate.Run(ctx, validate.Request{Project: p, Tables: []string{"items", "logs"}, Level: validate.LevelL2},
		func(r state.ValidationTable) { val = append(val, r.TableName+":"+string(r.Result)+":"+r.Detail) })
	if err != nil {
		t.Fatal(err)
	}
	return nil, tgtPath, val
}

// Only the rows a table's filter matches are copied (#106), on every copy
// path, and validation compares those rows only.
func TestRowFilters(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  adapters.TransferConfig
	}{
		{"sequential", adapters.TransferConfig{BatchSize: 7}},
		{"pipelined", adapters.TransferConfig{BatchSize: 7, AsyncPipeline: true}},
		{"pk segments", adapters.TransferConfig{BatchSize: 3, SegmentWorkers: 3}},
		{"offset segments", adapters.TransferConfig{BatchSize: 3, SegmentWorkers: 3, OffsetFallback: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.cfg.RowFilters = map[string]string{"ITEMS": "WHERE kind = 'keep' AND id > 20", "logs": "lvl = 1"}
			err, tgtPath, val := runFiltered(t, c.cfg)
			if err != nil {
				t.Fatal(err)
			}
			tgt, err := sql.Open("sqlite3", tgtPath)
			if err != nil {
				t.Fatal(err)
			}
			defer tgt.Close()
			var items, bad, logs int
			tgt.QueryRow(`SELECT count(*), count(*) FILTER (WHERE kind <> 'keep' OR id <= 20) FROM items`).Scan(&items, &bad) //nolint:errcheck
			tgt.QueryRow(`SELECT count(*) FROM logs WHERE lvl = 1`).Scan(&logs)                                               //nolint:errcheck
			var allLogs int
			tgt.QueryRow(`SELECT count(*) FROM logs`).Scan(&allLogs) //nolint:errcheck
			if items != 20 || bad != 0 || logs != 10 || allLogs != 10 {
				t.Errorf("target items %d (%d unmatched), logs %d of %d; want 20, 0, 10 of 10", items, bad, logs, allLogs)
			}
			for _, v := range val {
				if !strings.Contains(v, ":pass:") {
					t.Errorf("validation %s", v)
				}
			}
			if len(val) != 2 {
				t.Errorf("validation results %v", val)
			}
		})
	}
}

// A filter the source refuses, or that names no table, fails the run
// before it copies.
func TestRowFiltersRefused(t *testing.T) {
	for _, c := range []struct {
		filters map[string]string
		want    string
	}{
		{map[string]string{"nope": "1 = 1"}, "tables not found in this migration: nope"},
		{map[string]string{"items": "no_such_col = 1"}, "row filter for items"},
		{map[string]string{"items": "1 = 1; DELETE FROM items"}, "semicolon"},
	} {
		err, _, _ := runFiltered(t, adapters.TransferConfig{RowFilters: c.filters})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%v: got %v, want %q", c.filters, err, c.want)
		}
	}
	if err := CheckLive(adapters.TransferConfig{RowFilters: map[string]string{"items": "1 = 1"}}); err == nil {
		t.Error("CheckLive allowed row_filters")
	}
}

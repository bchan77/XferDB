package api

import (
	"database/sql"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"

	"gitea.homelab.local/nextdevops/XferDB/state"
	"gitea.homelab.local/nextdevops/XferDB/summary"
)

// TestMigrationSummary runs a SQLite -> SQLite migration of one of two
// tables and reads GET /migrations/:id/summary: the run's numbers, and,
// once the comparison taken when the run ends is in, the source and target
// object by object. The table left out counts as not selected, not
// missing; the view and trigger, which XferDB doesn't copy, are missing;
// the index it does copy is there. POST takes the comparison again.
func TestMigrationSummary(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "src.db")
	src, err := sql.Open("sqlite3", srcPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)`,
		`CREATE INDEX items_name_idx ON items (name)`,
		`CREATE TABLE skipped (id INTEGER PRIMARY KEY)`,
		`CREATE VIEW named_items AS SELECT * FROM items WHERE name IS NOT NULL`,
		`CREATE TRIGGER items_touch AFTER INSERT ON items BEGIN SELECT 1; END`,
		`INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, NULL)`,
	} {
		if _, err := src.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	src.Close()
	db, err := state.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	srv := httptest.NewServer(NewServer(db, slog.New(slog.DiscardHandler)).Handler())
	defer srv.Close()
	var p struct {
		ID string `json:"id"`
	}
	post(t, srv.URL+"/api/v1/projects", map[string]any{
		"name":          "summary",
		"source_config": map[string]any{"type": "sqlite", "dsn": srcPath},
		"target_config": map[string]any{"type": "sqlite", "dsn": filepath.Join(dir, "tgt.db")},
	}, http.StatusCreated, &p)

	migID, _ := startMigration(t, srv, p.ID, map[string]any{"tables": []string{"items"}, "validation": "off"})
	var s summary.Migration
	waitFor(t, "the summary's comparison", func() bool {
		s = summary.Migration{}
		get(t, srv.URL+"/api/v1/migrations/"+migID+"/summary", &s)
		return s.Objects != nil
	})
	if s.Status != "completed" || s.Tables.Selected != 1 || s.Tables.Completed != 1 || s.RowsTransferred != 3 {
		t.Errorf("run: status %s, tables %+v, rows %d; want completed, 1 of 1, 3", s.Status, s.Tables, s.RowsTransferred)
	}
	if s.Objects.SourceType != "sqlite" || s.Objects.SourceError != "" || s.Objects.TargetError != "" {
		t.Fatalf("objects: %+v", s.Objects)
	}
	objs := map[string]summary.Object{}
	for _, o := range s.Objects.Objects {
		objs[o.Kind] = o
	}
	check := func(kind string, source, target, missing, notSelected int) {
		t.Helper()
		o, ok := objs[kind]
		if !ok {
			t.Fatalf("%s: no row", kind)
		}
		if o.Source == nil || *o.Source != source || o.Target == nil || *o.Target != target || o.Missing != missing || o.NotSelected != notSelected {
			t.Errorf("%s: source %v target %v missing %d not selected %d; want %d %d %d %d",
				kind, deref(o.Source), deref(o.Target), o.Missing, o.NotSelected, source, target, missing, notSelected)
		}
	}
	check("table", 2, 1, 0, 1)
	check("primary_key", 2, 1, 0, 1)
	check("index", 1, 1, 0, 0)
	check("view", 1, 0, 1, 0)
	check("trigger", 1, 0, 1, 0)
	if o := objs["view"]; o.Copied || len(o.MissingNames) != 1 || o.MissingNames[0] != "named_items" {
		t.Errorf("view: copied %v, missing %v; want not copied, [named_items]", o.Copied, o.MissingNames)
	}

	// Taken again, after the view is made on the target.
	tgt, err := sql.Open("sqlite3", filepath.Join(dir, "tgt.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tgt.Exec(`CREATE VIEW named_items AS SELECT * FROM items WHERE name IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
	tgt.Close()
	var again summary.Migration
	post(t, srv.URL+"/api/v1/migrations/"+migID+"/summary", nil, http.StatusOK, &again)
	for _, o := range again.Objects.Objects {
		if o.Kind == "view" && o.Missing != 0 {
			t.Errorf("after refresh: %d view(s) missing, want 0", o.Missing)
		}
	}
	if !again.Objects.CapturedAt.After(s.Objects.CapturedAt) && !again.Objects.CapturedAt.Equal(s.Objects.CapturedAt) {
		t.Error("refresh didn't take a new comparison")
	}

	// A migration's summary goes with it.
	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/api/v1/migrations/"+migID, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if b, err := db.GetMigrationSummary(t.Context(), migID); err != nil || b != nil {
		t.Errorf("after delete: summary %q, %v; want none", b, err)
	}
}

func deref(p *int) int {
	if p == nil {
		return -1
	}
	return *p
}

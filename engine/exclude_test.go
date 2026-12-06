package engine

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// runExclude migrates a sqlite users table with cfg and returns the run's
// error and the target's path.
func runExclude(t *testing.T, cfg adapters.TransferConfig) (error, string) {
	t.Helper()
	dir := t.TempDir()
	srcPath, tgtPath := filepath.Join(dir, "src.db"), filepath.Join(dir, "tgt.db")
	src, err := sql.Open("sqlite3", srcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	for _, stmt := range []string{
		`CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, ssn TEXT, note TEXT)`,
		`CREATE INDEX users_ssn ON users (ssn)`,
		`CREATE INDEX users_email ON users (email)`,
		`INSERT INTO users VALUES (1, 'a@x', '111', 'n1'), (2, 'b@x', '222', 'n2'), (3, 'c@x', '333', 'n3')`,
	} {
		if _, err := src.Exec(stmt); err != nil {
			t.Fatalf("seed: %v\n%s", err, stmt)
		}
	}
	meta, err := state.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { meta.Close() })
	p := &adapters.Project{
		ID: "p1", Name: "exclude",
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
	return New(mig.ID, p, meta).Run(ctx), tgtPath
}

// Excluded columns (#106) are neither created on the target nor written,
// and an index on one is left out; every copy path drops them.
func TestExcludeColumns(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  adapters.TransferConfig
	}{
		{"sequential", adapters.TransferConfig{BatchSize: 2}},
		{"pipelined", adapters.TransferConfig{BatchSize: 2, AsyncPipeline: true}},
		{"segments", adapters.TransferConfig{BatchSize: 1, SegmentWorkers: 2}},
		{"offset segments", adapters.TransferConfig{BatchSize: 1, SegmentWorkers: 2, OffsetFallback: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.cfg.ExcludeColumns = map[string][]string{"USERS": {"ssn", "Note"}}
			err, tgtPath := runExclude(t, c.cfg)
			if err != nil {
				t.Fatal(err)
			}
			tgt, err := sql.Open("sqlite3", tgtPath)
			if err != nil {
				t.Fatal(err)
			}
			defer tgt.Close()
			rows, err := tgt.Query(`SELECT name FROM pragma_table_info('users') ORDER BY cid`)
			if err != nil {
				t.Fatal(err)
			}
			var cols []string
			for rows.Next() {
				var n string
				rows.Scan(&n) //nolint:errcheck
				cols = append(cols, n)
			}
			rows.Close()
			if strings.Join(cols, ",") != "id,email" {
				t.Errorf("target columns %v, want id,email", cols)
			}
			var n int
			var emails string
			if err := tgt.QueryRow(`SELECT count(*), group_concat(email, ',') FROM (SELECT email FROM users ORDER BY id)`).Scan(&n, &emails); err != nil {
				t.Fatal(err)
			}
			if n != 3 || emails != "a@x,b@x,c@x" {
				t.Errorf("target rows %d %q", n, emails)
			}
			var idx string
			if err := tgt.QueryRow(`SELECT group_concat(name, ',') FROM sqlite_master WHERE type = 'index' AND tbl_name = 'users' AND sql IS NOT NULL`).Scan(&idx); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(idx, "users_ssn") {
				t.Errorf("index on an excluded column was created: %s", idx)
			}
		})
	}
}

// A name that matches nothing fails the migration before it copies.
func TestExcludeColumnsUnknown(t *testing.T) {
	for _, c := range []struct {
		exclude map[string][]string
		want    string
	}{
		{map[string][]string{"nope": {"x"}}, "tables not found in this migration: nope"},
		{map[string][]string{"users": {"x"}}, "users.x: no such column"},
		{map[string][]string{"users": {"id"}}, "primary key"},
	} {
		err, _ := runExclude(t, adapters.TransferConfig{ExcludeColumns: c.exclude})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%v: got %v, want %q", c.exclude, err, c.want)
		}
	}
	if err := CheckLive(adapters.TransferConfig{ExcludeColumns: map[string][]string{"users": {"ssn"}}}); err == nil {
		t.Error("CheckLive allowed exclude_columns")
	}
}

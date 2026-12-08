package engine

import (
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"database/sql"
	"encoding/hex"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
	"gitea.homelab.local/nextdevops/XferDB/validate"
)

// runTransformed migrates a sqlite users/orders pair with cfg, then
// validates it at level, and returns the run's error, the target's path and
// the validation results ("table:result:detail").
func runTransformed(t *testing.T, cfg adapters.TransferConfig, level string) (runErr error, tgtPath string, val []string) {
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
		`CREATE TABLE users (id INTEGER PRIMARY KEY, email VARCHAR(20) UNIQUE, ssn TEXT, note TEXT, score INTEGER, CHECK (length(ssn) = 3))`,
		`CREATE TABLE orders (id INTEGER PRIMARY KEY, user_email VARCHAR(20) REFERENCES users (email), qty INTEGER)`,
		`INSERT INTO users VALUES (1, 'a@x', '111', 'n1', 5), (2, 'b@x', '222', NULL, NULL), (3, 'c@x', NULL, NULL, 7), (4, NULL, '444', 'n4', NULL)`,
		`INSERT INTO orders VALUES (10, 'a@x', 1), (11, 'b@x', 2), (12, NULL, 3)`,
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
		ID: "p1", Name: "transform",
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
	if err := New(mig.ID, p, meta).Run(ctx); err != nil {
		return err, tgtPath, nil
	}
	err = validate.Run(ctx, validate.Request{Project: p, Tables: []string{"orders", "users"}, Level: level},
		func(r state.ValidationTable) { val = append(val, r.TableName+":"+string(r.Result)+":"+r.Detail) })
	if err != nil {
		t.Fatal(err)
	}
	return nil, tgtPath, val
}

func hashOf(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// Value transforms (#106) are applied on every copy path, and validation
// applies them to the source before comparing, so the run passes.
func TestTransforms(t *testing.T) {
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
			c.cfg.Transforms = map[string]map[string]string{
				"USERS":  {"Email": "sha256", "ssn": "null", "note": "default:unknown", "score": "default:0"},
				"orders": {"user_email": "sha512"}, // #278
			}
			err, tgtPath, val := runTransformed(t, c.cfg, validate.LevelL2)
			if err != nil {
				t.Fatal(err)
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
			rows, err := tgt.Query(`SELECT coalesce(email, '-'), coalesce(ssn, '-'), note, score FROM users ORDER BY id`)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for rows.Next() {
				var e, s, n string
				var sc int
				if err := rows.Scan(&e, &s, &n, &sc); err != nil {
					t.Fatal(err)
				}
				got = append(got, strings.Join([]string{e, s, n, string(rune('0' + sc))}, "|"))
			}
			rows.Close()
			want := []string{
				hashOf("a@x") + "|-|n1|5",
				hashOf("b@x") + "|-|unknown|0",
				hashOf("c@x") + "|-|unknown|7",
				"-|-|n4|0",
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("target users:\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			var oe string
			if err := tgt.QueryRow(`SELECT user_email FROM orders WHERE id = 10`).Scan(&oe); err != nil {
				t.Fatal(err)
			}
			if sum := sha512.Sum512([]byte("a@x")); oe != hex.EncodeToString(sum[:]) {
				t.Errorf("orders.user_email = %q", oe)
			}
			var ddl string
			if err := tgt.QueryRow(`SELECT group_concat(sql, ';') FROM sqlite_master WHERE tbl_name IN ('users', 'orders') AND sql IS NOT NULL`).Scan(&ddl); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(strings.ToUpper(ddl), "REFERENCES") || strings.Contains(ddl, "length(ssn)") {
				t.Errorf("a foreign key or check on a transformed column was created:\n%s", ddl)
			}
		})
	}
}

// A changed value is still caught: validating with a different rule than
// the copy used fails the table, and L3 points at the rows.
func TestTransformsValidationCatchesDifference(t *testing.T) {
	cfg := adapters.TransferConfig{BatchSize: 10, Transforms: map[string]map[string]string{"users": {"note": "default:unknown"}}}
	err, tgtPath, _ := runTransformed(t, cfg, validate.LevelL2)
	if err != nil {
		t.Fatal(err)
	}
	tgt, err := sql.Open("sqlite3", tgtPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tgt.Exec(`UPDATE users SET note = 'other' WHERE id = 3`); err != nil {
		t.Fatal(err)
	}
	tgt.Close()
	srcPath := filepath.Join(filepath.Dir(tgtPath), "src.db")
	p := &adapters.Project{
		SourceConfig:   adapters.ConnectionConfig{Type: "sqlite", DSN: srcPath},
		TargetConfig:   adapters.ConnectionConfig{Type: "sqlite", DSN: tgtPath},
		TransferConfig: cfg,
	}
	var got []state.ValidationTable
	if err := validate.Run(context.Background(), validate.Request{Project: p, Tables: []string{"users"}, Level: validate.LevelL3},
		func(r state.ValidationTable) { got = append(got, r) }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Result != state.ValidationFail || got[0].DiffMismatch != 1 {
		t.Fatalf("got %+v, want one failing table with one mismatched row", got)
	}
}

// A rule that can't apply fails the migration before it copies.
func TestTransformsRefused(t *testing.T) {
	for _, c := range []struct {
		cfg  adapters.TransferConfig
		want string
	}{
		{adapters.TransferConfig{Transforms: map[string]map[string]string{"nope": {"x": "null"}}}, "tables not found in this migration: nope"},
		{adapters.TransferConfig{Transforms: map[string]map[string]string{"users": {"x": "null"}}}, "users.x: no such column"},
		{adapters.TransferConfig{Transforms: map[string]map[string]string{"users": {"id": "null"}}}, "primary key"},
		{adapters.TransferConfig{Transforms: map[string]map[string]string{"users": {"score": "sha256"}}}, "needs a text column"},
		{adapters.TransferConfig{Transforms: map[string]map[string]string{"users": {"email": "set:x"}}}, "unique index"},
		{adapters.TransferConfig{Transforms: map[string]map[string]string{"users": {"note": "upper"}}}, "unknown rule"},
		{adapters.TransferConfig{ExcludeColumns: map[string][]string{"users": {"note"}}, Transforms: map[string]map[string]string{"users": {"note": "null"}}}, "excluded"},
	} {
		err, _, _ := runTransformed(t, c.cfg, validate.LevelL2)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%v: got %v, want %q", c.cfg.Transforms, err, c.want)
		}
	}
	if err := CheckLive(adapters.TransferConfig{Transforms: map[string]map[string]string{"users": {"ssn": "null"}}}); err == nil {
		t.Error("CheckLive allowed transforms")
	}
}

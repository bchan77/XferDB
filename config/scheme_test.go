package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func loadYAML(t *testing.T, body string) (*Loader, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "xferdb.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

// #258: postgresql:// is libpq's own scheme, and type: postgresql passed
// validation but had no adapter registered under that name.
func TestLoad_PostgresqlAliases(t *testing.T) {
	l, err := loadYAML(t, `projects:
  - name: a
    source: {dsn: "postgresql://u:p@db:5432/src"}
    target: {type: postgresql, host: db, database: tgt}
  - name: b
    source: {type: sqlite3, dsn: /tmp/x.db}
    target: {dsn: "POSTGRESQL://u:p@db:5432/tgt"}
`)
	if err != nil {
		t.Fatal(err)
	}
	a, b := l.FindProject("a"), l.FindProject("b")
	for name, got := range map[string]string{
		"a.source": a.Source.Type, "a.target": a.Target.Type,
		"b.source": b.Source.Type, "b.target": b.Target.Type,
	} {
		want := "postgres"
		if name == "b.source" {
			want = "sqlite"
		}
		if got != want {
			t.Errorf("%s type = %q, want %q", name, got, want)
		}
	}
}

// #258: an unknown scheme used to load as type "" and fail only at
// preflight, as `unsupported source adapter ""`.
func TestLoad_UnknownSchemeFailsAtLoad(t *testing.T) {
	_, err := loadYAML(t, `projects:
  - name: c
    source: {dsn: "postgres://u:secret@db:5432/src"}
    target: {dsn: "postgress://u:secret@db:5432/tgt"}
`)
	if err == nil {
		t.Fatal("want an error for scheme postgress")
	}
	msg := err.Error()
	for _, want := range []string{`projects[0].target.dsn`, `unknown scheme "postgress"`, "mongodb, mysql, oracle, postgres, sqlite, yugabyte"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q lacks %q", msg, want)
		}
	}
	if strings.Contains(msg, "secret") {
		t.Errorf("error repeats the DSN's password: %q", msg)
	}
}

func TestLoad_NativeDSNWithoutTypeFailsAtLoad(t *testing.T) {
	_, err := loadYAML(t, `projects:
  - name: d
    source: {dsn: "root:secret@tcp(db:3306)/src"}
    target: {dsn: "postgres://u:p@db:5432/tgt"}
`)
	if err == nil || !strings.Contains(err.Error(), "projects[0].source.dsn: no URL scheme") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("err = %v", err)
	}
	// With the type given, the native form is fine.
	if _, err := loadYAML(t, `projects:
  - name: d
    source: {type: mysql, dsn: "root:secret@tcp(db:3306)/src"}
    target: {dsn: "postgres://u:p@db:5432/tgt"}
`); err != nil {
		t.Fatal(err)
	}
}

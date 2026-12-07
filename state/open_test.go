package state

import (
	"os"
	"path/filepath"
	"testing"
)

// The state DB runs in WAL mode with synchronous=NORMAL (#274): each
// commit appends to the log instead of syncing the rollback journal and
// the file several times, which dominated migrations on slow-fsync disks.
func TestOpenUsesWALAndNormalSync(t *testing.T) {
	m, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	var mode string
	if err := m.db.Get(&mode, "PRAGMA journal_mode"); err != nil {
		t.Fatal(err)
	}
	if mode != "wal" {
		t.Errorf("journal_mode = %q, want wal", mode)
	}
	var sync int
	if err := m.db.Get(&sync, "PRAGMA synchronous"); err != nil {
		t.Fatal(err)
	}
	if sync != 1 { // NORMAL
		t.Errorf("synchronous = %d, want 1 (NORMAL)", sync)
	}
}

// A path is a file: URI's path, so characters that end it or start an
// escape must still name the file given, and data must survive a reopen.
func TestOpenPathWithURICharacters(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "a dir?x=1#frag%20")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "state.db")
	m, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.db.Exec("CREATE TABLE probe (v TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.db.Exec("INSERT INTO probe VALUES ('kept')"); err != nil {
		t.Fatal(err)
	}
	m.Close()

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("state file not at the given path: %v", err)
	}
	m, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	var v string
	if err := m.db.Get(&v, "SELECT v FROM probe"); err != nil || v != "kept" {
		t.Fatalf("after reopen: v=%q err=%v", v, err)
	}
}

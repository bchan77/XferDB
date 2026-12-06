package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestReadStatusStoppedReason(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, RoleCapture+".error"), []byte("connection reset\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := ReadStatus(context.Background(), dir, RoleCapture)
	if !errors.Is(err, ErrNotRunning) || errors.Is(err, ErrPermanent) {
		t.Fatalf("transient stop: %v (permanent %v)", err, errors.Is(err, ErrPermanent))
	}
	if want := "worker not running: connection reset"; err.Error() != want {
		t.Fatalf("error = %q, want %q", err, want)
	}

	if err := os.WriteFile(filepath.Join(dir, RoleCapture+".permanent"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = ReadStatus(context.Background(), dir, RoleCapture)
	if !errors.Is(err, ErrNotRunning) || !errors.Is(err, ErrPermanent) {
		t.Fatalf("permanent stop: %v (permanent %v)", err, errors.Is(err, ErrPermanent))
	}
}

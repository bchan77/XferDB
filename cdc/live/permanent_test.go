package live

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/cdc/worker"
)

type countingLauncher struct{ starts int }

func (l *countingLauncher) Start(dir, role string) error                     { l.starts++; return nil }
func (l *countingLauncher) Stop(ctx context.Context, dir, role string) error { return nil }

// A worker that stopped on a permanent error isn't restarted: ensure says
// so, for the migration to fail (#228). A transient stop is restarted.
func TestEnsureDoesNotRestartPermanentFailure(t *testing.T) {
	for _, permanent := range []bool{false, true} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, worker.RoleCapture+".error"), []byte("t: LogMiner can't decode changes to this table"), 0o600); err != nil {
			t.Fatal(err)
		}
		if permanent {
			if err := os.WriteFile(filepath.Join(dir, worker.RoleCapture+".permanent"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		l := &countingLauncher{}
		m := &Manager{Launcher: l}
		r := &run{dir: dir, backoff: map[string]*backoff{}}
		_, reason, perm := m.ensure(context.Background(), r, worker.RoleCapture, true, slog.New(slog.DiscardHandler))
		if perm != permanent {
			t.Errorf("permanent=%v: ensure reported permanent %v", permanent, perm)
		}
		if reason == "" {
			t.Errorf("permanent=%v: no reason", permanent)
		}
		if want := map[bool]int{false: 1, true: 0}[permanent]; l.starts != want {
			t.Errorf("permanent=%v: %d restart(s), want %d", permanent, l.starts, want)
		}
	}
}

package live

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/cdc"
	"gitea.homelab.local/nextdevops/XferDB/cdc/worker"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// timeSource is a ChangeSource whose positions are decimal numbers, as
// MongoDB's are cluster times, and that keeps nothing for the stream.
type timeSource struct{ cdc.ChangeSource }

func (timeSource) ParsePosition(s string) (cdc.Position, error) {
	if _, err := strconv.Atoi(s); err != nil {
		return nil, err
	}
	return cdc.Position(s), nil
}
func (timeSource) FormatPosition(p cdc.Position) string { return string(p) }
func (timeSource) Behind(from, to cdc.Position) int64 {
	a, _ := strconv.Atoi(string(from))
	b, _ := strconv.Atoi(string(to))
	return int64(b - a)
}
func (timeSource) RetentionAt(context.Context, cdc.Position) (cdc.Retention, error) {
	return cdc.Retention{}, nil
}

// Capture down, the stream is checked from where capture would resume: the
// later of the queue's last change and its confirmed file, not where the
// stream began (#240).
func TestResumePosition(t *testing.T) {
	m := &Manager{}
	src := timeSource{}
	stream := &state.CDCStream{StartPos: "100"}
	dir := t.TempDir()
	resume := func(st *Status) string {
		t.Helper()
		p, err := m.resumePosition(src, st, stream, dir)
		if err != nil {
			t.Fatal(err)
		}
		return string(p)
	}
	down := &Status{}
	if got := resume(down); got != "100" {
		t.Fatalf("nothing queued or confirmed: %q, want the start", got)
	}
	q, err := cdc.OpenWriter(worker.QueueDir(dir), 0)
	if err != nil {
		t.Fatal(err)
	}
	q.Append(&cdc.Change{Table: "t", Op: cdc.OpInsert, Pos: cdc.Position("300")})
	q.Sync()
	q.Close()
	if got := resume(down); got != "300" {
		t.Fatalf("queued: %q, want 300", got)
	}
	if err := os.WriteFile(worker.ConfirmedFile(dir), []byte("500"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := resume(down); got != "500" {
		t.Fatalf("confirmed later: %q, want 500", got)
	}
	if err := os.WriteFile(worker.ConfirmedFile(dir), []byte("200"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := resume(down); got != "300" {
		t.Fatalf("confirmed earlier: %q, want the queued 300", got)
	}
	running := &Status{Capture: &cdc.CaptureStatus{ConfirmedPos: "700", QueuedPos: "650"}}
	if got := resume(running); got != "700" {
		t.Fatalf("running: %q, want its confirmed 700", got)
	}
	os.RemoveAll(filepath.Join(dir, "queue"))
	os.Remove(worker.ConfirmedFile(dir))
	if got := resume(down); got != "100" {
		t.Fatalf("all gone: %q, want the start", got)
	}
}

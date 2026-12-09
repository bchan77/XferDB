package handlers

import (
	"context"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TestSummaryPending: a migration without a saved comparison says whether
// one is coming (#285): not for a run this server isn't capturing (one a
// restart interrupted), yes while it is.
func TestSummaryPending(t *testing.T) {
	_, db, cleanup := newTestHandler(t)
	defer cleanup()
	ctx := context.Background()
	if err := db.CreateProject(ctx, &adapters.Project{ID: "p", Name: "p"}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateMigration(ctx, &adapters.Migration{ID: "m", ProjectID: "p", Status: adapters.StatusFailed, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	pending := func() *bool {
		t.Helper()
		s, err := BuildSummary(ctx, db, "m")
		if err != nil {
			t.Fatal(err)
		}
		return s.ObjectsPending
	}
	if p := pending(); p == nil || *p {
		t.Fatalf("no capture running: objects_pending = %v, want false", p)
	}
	markSummaryPending("m")
	if p := pending(); p == nil || !*p {
		t.Fatalf("capture running: objects_pending = %v, want true", p)
	}
	if err := db.SaveMigrationSummary(ctx, "m", []byte(`{"source_type":"sqlite"}`), time.Now()); err != nil {
		t.Fatal(err)
	}
	if s, _ := BuildSummary(ctx, db, "m"); s.Objects == nil || s.ObjectsPending != nil {
		t.Fatalf("saved: objects %v, objects_pending %v; want objects and no flag", s.Objects, s.ObjectsPending)
	}
	clearSummaryPending("m")
}

package state

import (
	"context"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Only completed snapshot migrations of the project that copied rows count,
// newest first, up to the limit.
func TestRecentThroughputs(t *testing.T) {
	db, cleanup := openTestDB(t)
	defer cleanup()
	ctx := context.Background()
	for _, id := range []string{"p", "other"} {
		if err := db.CreateProject(ctx, &adapters.Project{ID: id, Name: id}); err != nil {
			t.Fatal(err)
		}
	}
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	add := func(id, project, status, mode string, startMin, mins int, rows ...int64) {
		t.Helper()
		start := base.Add(time.Duration(startMin) * time.Minute)
		end := start.Add(time.Duration(mins) * time.Minute)
		if _, err := db.db.ExecContext(ctx,
			`INSERT INTO migrations (id, project_id, status, mode, started_at, completed_at) VALUES (?, ?, ?, ?, ?, ?)`,
			id, project, status, mode, start, end); err != nil {
			t.Fatal(err)
		}
		for i, n := range rows {
			if _, err := db.db.ExecContext(ctx,
				`INSERT INTO migration_tables (migration_id, table_name, status, rows_total, rows_transferred) VALUES (?, ?, 'completed', ?, ?)`,
				id, string(rune('a'+i)), n, n); err != nil {
				t.Fatal(err)
			}
		}
	}
	add("old", "p", "completed", "snapshot", 0, 10, 600)
	add("mid", "p", "completed", "snapshot", 100, 2, 100, 20)
	add("new", "p", "completed", "snapshot", 200, 1, 60)
	add("failed", "p", "failed", "snapshot", 300, 1, 999)
	add("live", "p", "completed", "live", 400, 1, 999)
	add("empty", "p", "completed", "snapshot", 500, 1)
	add("theirs", "other", "completed", "snapshot", 600, 1, 999)

	got, err := db.RecentThroughputs(ctx, "p", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].MigrationID != "new" || got[1].MigrationID != "mid" {
		t.Fatalf("got %+v, want new then mid", got)
	}
	if got[1].Rows != 120 || got[1].Duration != 2*time.Minute {
		t.Errorf("mid = %+v, want 120 rows in 2m", got[1])
	}
	all, _ := db.RecentThroughputs(ctx, "p", 10)
	if len(all) != 3 {
		t.Errorf("limit 10: %d runs, want 3", len(all))
	}
}

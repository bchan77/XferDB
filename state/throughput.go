package state

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// RunThroughput is what one finished snapshot migration copied and how long
// it took, from its start to its end (schema, copy, indexes and constraints).
type RunThroughput struct {
	MigrationID string
	Rows        int64
	Duration    time.Duration
}

// RecentThroughputs returns the project's last limit completed snapshot
// migrations that copied rows, newest first, for a pre-migration estimate
// (#104) to time the next one by.
func (m *MetaDB) RecentThroughputs(ctx context.Context, projectID string, limit int) ([]RunThroughput, error) {
	var rows []struct {
		ID          string        `db:"id"`
		StartedAt   sql.NullTime  `db:"started_at"`
		CompletedAt sql.NullTime  `db:"completed_at"`
		Rows        sql.NullInt64 `db:"rows"`
	}
	err := m.db.SelectContext(ctx, &rows, `
		SELECT m.id, m.started_at, m.completed_at,
		       (SELECT SUM(t.rows_transferred) FROM migration_tables t WHERE t.migration_id = m.id) AS rows
		FROM migrations m
		WHERE m.project_id = ? AND m.status = 'completed' AND m.mode = 'snapshot'
		  AND m.started_at IS NOT NULL AND m.completed_at IS NOT NULL
		ORDER BY m.completed_at DESC`, projectID)
	if err != nil {
		return nil, fmt.Errorf("recent throughputs: %w", err)
	}
	var out []RunThroughput
	for _, r := range rows {
		if !r.StartedAt.Valid || !r.CompletedAt.Valid || !r.Rows.Valid || r.Rows.Int64 <= 0 {
			continue
		}
		d := r.CompletedAt.Time.Sub(r.StartedAt.Time)
		if d <= 0 {
			continue
		}
		out = append(out, RunThroughput{MigrationID: r.ID, Rows: r.Rows.Int64, Duration: d})
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

package state

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// SaveMigrationSummary stores a migration's object comparison (the summary
// package's Inventories, as JSON), replacing an earlier capture.
func (m *MetaDB) SaveMigrationSummary(ctx context.Context, migrationID string, inventories []byte, at time.Time) error {
	_, err := m.db.ExecContext(ctx, `
		INSERT INTO migration_summaries (migration_id, inventories, captured_at) VALUES (?, ?, ?)
		ON CONFLICT (migration_id) DO UPDATE SET inventories = excluded.inventories, captured_at = excluded.captured_at`,
		migrationID, string(inventories), at.UTC())
	return err
}

// GetMigrationSummary returns a migration's stored object comparison, or
// nil when none was captured.
func (m *MetaDB) GetMigrationSummary(ctx context.Context, migrationID string) ([]byte, error) {
	var s string
	err := m.db.QueryRowContext(ctx, `SELECT inventories FROM migration_summaries WHERE migration_id = ?`, migrationID).Scan(&s)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return []byte(s), nil
}

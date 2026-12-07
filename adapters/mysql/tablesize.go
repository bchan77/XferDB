package mysql

import (
	"context"
	"database/sql"
	"fmt"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TableSize reads a table's rows and bytes from information_schema.TABLES
// instead of counting it (#104). InnoDB's TABLE_ROWS is an estimate, and
// MySQL 8 caches it (information_schema_stats_expiry), so a table loaded
// since can still show 0 rows or the size it had when first sized. The
// query runs with information_schema_stats_expiry = 0 on a connection of its
// own, set back before it returns to the pool, so it reads the current
// statistics (MariaDB has no such variable and doesn't cache them). A count
// still at 0 is reported as unknown and the caller counts, which costs
// nothing on a table that really is empty.
func (s *Source) TableSize(ctx context.Context, table string) (adapters.TableSize, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return adapters.TableSize{}, fmt.Errorf("table size(%s): %w", table, err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `SET SESSION information_schema_stats_expiry = 0`); err == nil {
		defer conn.ExecContext(context.WithoutCancel(ctx), `SET SESSION information_schema_stats_expiry = DEFAULT`) //nolint:errcheck
	}
	var rows, data, index sql.NullInt64
	err = conn.QueryRowContext(ctx, `
		SELECT TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH
		FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, table).Scan(&rows, &data, &index)
	if err != nil {
		return adapters.TableSize{}, fmt.Errorf("table size(%s): %w", table, err)
	}
	size := adapters.TableSize{Rows: -1, Bytes: -1}
	if rows.Valid && rows.Int64 > 0 {
		size.Rows = rows.Int64
	}
	if data.Valid && data.Int64+index.Int64 > 0 {
		size.Bytes = data.Int64 + index.Int64
	}
	return size, nil
}

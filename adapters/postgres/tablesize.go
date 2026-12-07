package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TableSize reads a table's rows and bytes from the planner statistics
// (pg_class.reltuples, pg_total_relation_size) instead of counting it
// (#104). reltuples is -1 on a table never vacuumed or analysed (0 before
// PostgreSQL 14), so 0 or less is reported as unknown: the caller counts.
// YugabyteDB keeps reltuples only after ANALYZE and may not size its
// tables; a size it can't give is -1, not an error.
func (s *Source) TableSize(ctx context.Context, table string) (adapters.TableSize, error) {
	schema, name := splitName(table)
	var tuples sql.NullFloat64
	var oid uint32
	err := s.db.QueryRowContext(ctx, `
		SELECT c.reltuples, c.oid
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = `+schemaExpr(1)+` AND c.relname = $2`, schema, name).Scan(&tuples, &oid)
	if err != nil {
		return adapters.TableSize{}, fmt.Errorf("table size(%s): %w", table, err)
	}
	size := adapters.TableSize{Rows: -1, Bytes: -1}
	if tuples.Valid && tuples.Float64 > 0 {
		size.Rows = int64(tuples.Float64)
	}
	var bytes sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT pg_total_relation_size($1)`, oid).Scan(&bytes); err == nil && bytes.Valid && bytes.Int64 > 0 {
		size.Bytes = bytes.Int64
	}
	return size, nil
}

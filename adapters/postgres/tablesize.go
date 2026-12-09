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
	var partitioned bool
	err := s.db.QueryRowContext(ctx, `
		SELECT c.reltuples, c.oid, c.relkind = 'p'
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = `+schemaExpr(1)+` AND c.relname = $2`, schema, name).Scan(&tuples, &oid, &partitioned)
	if err != nil {
		return adapters.TableSize{}, fmt.Errorf("table size(%s): %w", table, err)
	}
	if partitioned {
		// A partitioned table holds no rows itself (#310): its size is its
		// leaf partitions'. Unknown if any leaf's statistics are.
		return s.partitionedSize(ctx, oid), nil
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

// partitionedSize sums the statistics of a partitioned table's leaf
// partitions, found through pg_inherits (pg_partition_tree is PostgreSQL
// 12+). Rows are unknown (-1) when any leaf hasn't been analysed.
func (s *Source) partitionedSize(ctx context.Context, oid uint32) adapters.TableSize {
	size := adapters.TableSize{Rows: -1, Bytes: -1}
	var rows, unknown, bytes sql.NullInt64
	err := s.db.QueryRowContext(ctx, `
		WITH RECURSIVE tree(oid) AS (
			SELECT $1::oid
			UNION ALL
			SELECT i.inhrelid FROM pg_inherits i JOIN tree t ON i.inhparent = t.oid)
		SELECT sum(GREATEST(c.reltuples, 0))::bigint,
		       count(*) FILTER (WHERE c.reltuples <= 0 AND c.relpages > 0),
		       sum(pg_total_relation_size(c.oid))::bigint
		FROM tree t JOIN pg_class c ON c.oid = t.oid
		WHERE c.relkind = 'r'`, oid).Scan(&rows, &unknown, &bytes)
	if err != nil {
		return size
	}
	if rows.Valid && rows.Int64 > 0 && unknown.Int64 == 0 {
		size.Rows = rows.Int64
	}
	if bytes.Valid && bytes.Int64 > 0 {
		size.Bytes = bytes.Int64
	}
	return size
}

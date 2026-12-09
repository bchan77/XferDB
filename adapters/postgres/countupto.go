package postgres

import (
	"context"
	"fmt"
)

// CountUpTo counts table's rows, stopping at limit (adapters.BoundedCounter).
func (s *Source) CountUpTo(ctx context.Context, table string, limit int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, fmt.Sprintf(
		`SELECT COUNT(*) FROM (SELECT 1 FROM %s LIMIT %d) xferdb_bounded`, s.rel(table), limit)).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count(%s): %w", table, err)
	}
	return n, nil
}

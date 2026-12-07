package oracle

import (
	"context"
	"database/sql"
	"fmt"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TableSize reads a table's rows from the optimizer statistics in
// ALL_TABLES instead of counting it (#104), and its bytes as NUM_ROWS ×
// AVG_ROW_LEN (segment sizes need DBA views the source user may not
// have). A table never analysed has no NUM_ROWS: unknown, and the caller
// counts.
func (s *Source) TableSize(ctx context.Context, table string) (adapters.TableSize, error) {
	otable, err := s.oracleTable(ctx, table)
	if err != nil {
		return adapters.TableSize{}, err
	}
	var rows, avg sql.NullInt64
	err = s.db.QueryRowContext(ctx,
		`SELECT NUM_ROWS, AVG_ROW_LEN FROM ALL_TABLES WHERE OWNER = :1 AND TABLE_NAME = :2`,
		s.owner, otable).Scan(&rows, &avg)
	if err != nil {
		return adapters.TableSize{}, fmt.Errorf("table size(%s): %w", table, err)
	}
	size := adapters.TableSize{Rows: -1, Bytes: -1}
	if rows.Valid && rows.Int64 > 0 {
		size.Rows = rows.Int64
		if avg.Valid && avg.Int64 > 0 {
			size.Bytes = rows.Int64 * avg.Int64
		}
	}
	return size, nil
}

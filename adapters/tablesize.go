package adapters

import "context"

// TableSize is a table's size as the database's own statistics give it,
// without scanning the table. Rows or Bytes is -1 when the statistics
// don't say (a table never analysed, a database that doesn't keep the
// number).
type TableSize struct {
	Rows  int64
	Bytes int64
}

// TableSizer is a source that can read a table's size from its
// statistics (pg_class, information_schema.TABLES, collStats, ALL_TABLES),
// so a pre-migration estimate (#104) doesn't run COUNT(*) on every table.
// table is a name as ListTables gives it.
type TableSizer interface {
	TableSize(ctx context.Context, table string) (TableSize, error)
}

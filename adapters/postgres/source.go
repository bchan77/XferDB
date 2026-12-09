package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/units"
)

// Source implements adapters.SourceAdapter for PostgreSQL.
type Source struct {
	db     *sql.DB
	config adapters.ConnectionConfig

	orderMu sync.Mutex
	orderBy map[string]string   // table -> "ORDER BY pk" for OFFSET paging, "" without a PK
	keyCols map[string][]string // table -> primary key columns, for keyset paging

	filters adapters.RowFilters // #106; set before any read

	parentMu sync.Mutex
	parents  map[string]bool // table -> a plain table with inheritance children (#313)
}

// SetRowFilters implements adapters.RowFilterSource: rows are read from a
// filtered table through rel.
func (s *Source) SetRowFilters(f adapters.RowFilters) { s.filters = f }

// rel is what a query reads table's rows from: the table, or the rows its
// row filter matches. An inheritance parent is read with ONLY (#313): its
// children are tables of their own, and without ONLY the parent's reads
// would return their rows too, copying them twice. A partitioned table
// (#310) is read whole: its rows are all in its partitions.
func (s *Source) rel(table string) string {
	ref := qualify(table)
	if s.inheritanceParent(table) {
		ref = "ONLY " + ref
	}
	return s.filters.From(table, ref)
}

// inheritanceParent reports whether table is a plain table that other
// tables inherit from, asking the catalog once per table. A table the
// lookup can't place is read as before.
func (s *Source) inheritanceParent(table string) bool {
	s.parentMu.Lock()
	defer s.parentMu.Unlock()
	if p, ok := s.parents[table]; ok {
		return p
	}
	var parent bool
	err := s.db.QueryRowContext(context.Background(), `
		SELECT c.relkind = 'r' AND c.relhassubclass
		  AND EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhparent = c.oid)
		FROM pg_class c WHERE c.oid = to_regclass($1)`, qualify(table)).Scan(&parent)
	if err != nil {
		return false // not cached: a later read asks again
	}
	if s.parents == nil {
		s.parents = map[string]bool{}
	}
	s.parents[table] = parent
	return parent
}

func NewSource() adapters.SourceAdapter {
	return &Source{}
}

func (s *Source) Connect(ctx context.Context, config adapters.ConnectionConfig) error {
	db, err := openDB(ctx, config)
	if err != nil {
		return fmt.Errorf("postgres open: %w", err)
	}
	s.db = db
	s.config = config
	return s.Ping(ctx)
}

func (s *Source) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *Source) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Source) ListTables(ctx context.Context) ([]adapters.TableSchema, error) {
	names, dotted, err := listTables(ctx, s.db, s.config.Schema == "")
	if err != nil {
		return nil, err
	}
	if len(dotted) > 0 {
		return nil, &DottedNamesError{Tables: dotted}
	}
	tables := make([]adapters.TableSchema, 0, len(names))
	for _, name := range names {
		schema, err := getSchema(ctx, s.db, name)
		if err != nil {
			return nil, err
		}
		tables = append(tables, *schema)
	}
	return tables, nil
}

func (s *Source) GetSchema(ctx context.Context, table string) (*adapters.TableSchema, error) {
	return getSchema(ctx, s.db, table)
}

func (s *Source) GetRowCount(ctx context.Context, table string) (int64, error) {
	var count int64
	err := s.db.QueryRowContext(ctx,
		fmt.Sprintf(`SELECT COUNT(*) FROM %s`, s.rel(table))).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count(%s): %w", table, err)
	}
	return count, nil
}

func (s *Source) GetPKRange(ctx context.Context, table, pkColumn string) (int64, int64, error) {
	q := fmt.Sprintf(`SELECT MIN(%s), MAX(%s) FROM %s`, quote(pkColumn), quote(pkColumn), s.rel(table))
	var minVal, maxVal sql.NullInt64
	if err := s.db.QueryRowContext(ctx, q).Scan(&minVal, &maxVal); err != nil {
		return 0, 0, fmt.Errorf("pk range(%s.%s): %w", table, pkColumn, err)
	}
	if !minVal.Valid {
		return 0, 0, fmt.Errorf("table %s is empty", table)
	}
	return minVal.Int64, maxVal.Int64, nil
}

// offsetOrder returns the ORDER BY that makes LIMIT/OFFSET paging of table
// deterministic: its primary key, looked up once per table. Without it
// PostgreSQL may return the rows of consecutive pages in different orders;
// on a large table, synchronized sequential scans start each query where the
// previous scan stopped, so pages overlap and skip, and a copy silently
// duplicated some rows and lost others. A table without a primary key gets
// no ORDER BY, as before.
func (s *Source) offsetOrder(ctx context.Context, table string) (string, error) {
	s.orderMu.Lock()
	defer s.orderMu.Unlock()
	if order, ok := s.orderBy[table]; ok {
		return order, nil
	}
	schema, err := getSchema(ctx, s.db, table)
	if err != nil {
		return "", fmt.Errorf("primary key of %s: %w", table, err)
	}
	var cols []string
	for _, c := range pkColumns(schema) {
		cols = append(cols, quote(c))
	}
	order := ""
	if len(cols) > 0 {
		order = "ORDER BY " + strings.Join(cols, ", ")
	}
	if s.orderBy == nil {
		s.orderBy = make(map[string]string)
	}
	s.orderBy[table] = order
	return order, nil
}

func (s *Source) ReadBatch(ctx context.Context, table string, opts adapters.BatchOptions) (*adapters.Batch, error) {
	if opts.Keyset {
		return s.readKeyset(ctx, table, opts)
	}
	var query string
	if opts.PKCol != "" {
		op := "<"
		if opts.PKMaxIncl {
			op = "<="
		}
		query = fmt.Sprintf(
			`SELECT * FROM %s WHERE %s >= %d AND %s %s %d ORDER BY %s LIMIT %d`,
			s.rel(table),
			quote(opts.PKCol), opts.PKMin,
			quote(opts.PKCol), op, opts.PKMax,
			quote(opts.PKCol), opts.Limit,
		)
	} else {
		order, err := s.offsetOrder(ctx, table)
		if err != nil {
			return nil, err
		}
		query = fmt.Sprintf(`SELECT * FROM %s %s LIMIT %d OFFSET %d`, s.rel(table), order, opts.Limit, opts.Offset)
	}

	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("read batch from %s: %w", table, err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}

	var records []map[string]interface{}
	for rows.Next() {
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		rec := make(map[string]interface{}, len(cols))
		for i, col := range cols {
			rec[col] = vals[i]
		}
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	batch := &adapters.Batch{Records: records, Size: len(records)}
	if opts.PKCol != "" && len(records) > 0 {
		batch.LastPK = adapters.PKInt64(records[len(records)-1][opts.PKCol])
	}
	return batch, nil
}

func (s *Source) CheckPermissions(ctx context.Context) (*adapters.PermissionCheck, error) {
	check := &adapters.PermissionCheck{}

	// Probe: read
	if err := s.db.QueryRowContext(ctx, `SELECT 1 FROM information_schema.tables LIMIT 1`).Err(); err != nil {
		check.Errors = append(check.Errors, fmt.Sprintf("read check failed: %v", err))
		return check, nil
	}
	check.CanRead = true

	// A table XferDB would mistake for another (#177) fails preflight, as
	// it fails the migration.
	if _, dotted, err := listTables(ctx, s.db, s.config.Schema == ""); err == nil && len(dotted) > 0 {
		check.Errors = append(check.Errors, (&DottedNamesError{Tables: dotted}).Error())
	}

	// Probe: create table (use a temp table so we leave no permanent objects)
	_, err := s.db.ExecContext(ctx, `CREATE TEMP TABLE IF NOT EXISTS _xferdb_probe (id SERIAL PRIMARY KEY)`)
	if err != nil {
		check.Errors = append(check.Errors, fmt.Sprintf("create table check failed: %v", err))
		return check, nil
	}
	check.CanCreateTable = true

	// Probe: write
	_, err = s.db.ExecContext(ctx, `INSERT INTO _xferdb_probe DEFAULT VALUES`)
	if err != nil {
		check.Errors = append(check.Errors, fmt.Sprintf("write check failed: %v", err))
	} else {
		check.CanWrite = true
	}

	s.db.ExecContext(ctx, `DROP TABLE IF EXISTS _xferdb_probe`) //nolint:errcheck
	return check, nil
}

func (s *Source) GetInfo(ctx context.Context) (*adapters.DatabaseInfo, error) {
	info := &adapters.DatabaseInfo{Type: "PostgreSQL"}

	// Get version
	var version string
	if err := s.db.QueryRowContext(ctx, `SHOW server_version`).Scan(&version); err == nil {
		info.Version = version
	}

	// Get current database name
	var dbName string
	if err := s.db.QueryRowContext(ctx, `SELECT current_database()`).Scan(&dbName); err == nil {
		info.Database = dbName
	}

	var schema sql.NullString
	s.db.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&schema) //nolint:errcheck
	if s.config.Schema != "" {
		info.Schema = schema.String
	}

	// Get host info from config or inet_server_addr()
	if s.config.Host != "" {
		port := s.config.Port
		if port == 0 {
			port = DefaultPort(s.config.Type)
		}
		info.Host = fmt.Sprintf("%s:%d", s.config.Host, port)
	} else {
		var host sql.NullString
		var port sql.NullInt64
		s.db.QueryRowContext(ctx, `SELECT inet_server_addr(), inet_server_port()`).Scan(&host, &port)
		if host.Valid {
			info.Host = fmt.Sprintf("%s:%d", host.String, port.Int64)
		}
	}

	// Count tables
	tables, dotted, err := listTables(ctx, s.db, s.config.Schema == "")
	if err == nil {
		info.Tables = len(tables) + len(dotted)
	}
	if err == nil && s.config.Schema == "" {
		info.Schemas = schemasOf(tables, schema.String)
	}
	if err == nil && len(tables) == 0 && s.config.Schema != "" {
		info.OtherSchemas, _ = schemasWithTables(ctx, s.db)
	}

	// Get database size
	var sizeBytes int64
	if err := s.db.QueryRowContext(ctx, `SELECT pg_database_size(current_database())`).Scan(&sizeBytes); err == nil {
		info.SizeBytes = sizeBytes
		info.SizeHuman = units.Bytes(sizeBytes)
	}

	// Check SSL status
	var ssl string
	if err := s.db.QueryRowContext(ctx, `SHOW ssl`).Scan(&ssl); err == nil {
		if ssl == "on" {
			info.SSL = "enabled"
		} else {
			info.SSL = "disabled"
		}
	}

	return info, nil
}

// LookupRows implements adapters.RowLookup.
func (s *Source) LookupRows(ctx context.Context, table string, keyCols []string, keys [][]interface{}) ([]map[string]interface{}, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	query, args := adapters.LookupQuery(quote, func(n int) string { return "$" + strconv.Itoa(n) }, table, keyCols, keys)
	// LookupQuery quotes the table like a column; a "schema.table" name
	// needs qualify instead.
	query = strings.Replace(query, "FROM "+quote(table), "FROM "+s.rel(table), 1)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("look up rows in %s: %w", table, err)
	}
	defer rows.Close()
	return adapters.ScanRecords(rows)
}

// ListDatabases implements adapters.DatabaseLister: every database that
// accepts connections, minus the templates.
func (s *Source) ListDatabases(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate ORDER BY datname`)
	if err != nil {
		return nil, fmt.Errorf("list databases: %w", err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		names = append(names, n)
	}
	return names, rows.Err()
}

// ListSchemas implements adapters.SchemaLister: the database's schemas this
// login may use, minus the system ones and XferDB's own (xferdb_cdc), the
// connection's own schema first. Empty schemas are included: a target can
// be pointed at one.
func (s *Source) ListSchemas(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT nspname FROM pg_namespace
		WHERE nspname NOT IN ('information_schema', '`+changeStateSchema+`')
		  AND nspname NOT LIKE 'pg\_%'
		  AND has_schema_privilege(oid, 'USAGE')
		ORDER BY nspname IS DISTINCT FROM current_schema(), nspname`)
	if err != nil {
		return nil, fmt.Errorf("list schemas: %w", err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		names = append(names, n)
	}
	return names, rows.Err()
}

// StreamTable implements adapters.TableStreamer.
func (s *Source) StreamTable(ctx context.Context, table string, fn func(map[string]interface{}) error) error {
	rows, err := s.db.QueryContext(ctx, "SELECT * FROM "+s.rel(table))
	if err != nil {
		return fmt.Errorf("read %s: %w", table, err)
	}
	defer rows.Close()
	return adapters.StreamRecords(rows, fn)
}

// IntKeyBounds implements adapters.KeyRangeReader.
func (s *Source) IntKeyBounds(ctx context.Context, table, col string) (int64, int64, bool, error) {
	return adapters.QueryIntBounds(ctx, s.db, fmt.Sprintf("SELECT MIN(%s), MAX(%s) FROM %s", quote(col), quote(col), s.rel(table)))
}

// StreamKeyRange implements adapters.KeyRangeReader.
func (s *Source) StreamKeyRange(ctx context.Context, table, col string, lo, hi *int64, fn func(map[string]interface{}) error) error {
	where, args := adapters.KeyRangeWhere(quote(col), lo, hi, func(n int) string { return "$" + strconv.Itoa(n) })
	rows, err := s.db.QueryContext(ctx, "SELECT * FROM "+s.rel(table)+where, args...)
	if err != nil {
		return fmt.Errorf("read %s: %w", table, err)
	}
	defer rows.Close()
	return adapters.StreamRecords(rows, fn)
}

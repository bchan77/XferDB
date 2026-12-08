package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/units"
)

// Target implements adapters.TargetAdapter for SQLite.
type Target struct {
	db      *sql.DB
	config  adapters.ConnectionConfig
	useCopy bool // use writeBatchFast instead of the per-row path; only safe when target table is clean
	// mu guards schemas: table workers call WriteBatch in parallel.
	mu      sync.RWMutex
	schemas map[string]*adapters.TableSchema
}

func NewTarget() adapters.TargetAdapter {
	return &Target{}
}

// EnableCopy switches WriteBatch to writeBatchFast: multi-row INSERT OR
// REPLACE statements (fewer round-trips/less parsing overhead than one
// statement per row) plus PRAGMA synchronous = OFF (skip the fsync SQLite
// normally does on every transaction commit). Implements
// adapters.BulkCopyWriter. Mirrored here for consistency with the other
// adapters' precondition (empty target via truncate/recreate-schema), though
// INSERT OR REPLACE tolerates a non-empty target fine, same as the regular
// path — the real reason not to enable this outside that precondition is
// durability, not correctness: synchronous=OFF means a crash or power loss
// mid-load can leave the table incomplete with no error ever surfaced.
func (t *Target) EnableCopy() {
	t.useCopy = true
}

func (t *Target) Connect(ctx context.Context, config adapters.ConnectionConfig) error {
	db, err := openDB(config)
	if err != nil {
		return err
	}
	// One connection, for the same reason as the state DB (#124): table
	// workers write to this one file in parallel, SQLite admits one writer at
	// a time, and a writer that waits past the busy timeout fails with
	// "database is locked". Queued on a single connection they take turns
	// instead -- SQLite can't write faster in parallel anyway.
	db.SetMaxOpenConns(1)
	t.db = db
	t.config = config
	t.schemas = make(map[string]*adapters.TableSchema)
	return t.Ping(ctx)
}

func (t *Target) Close() error {
	if t.db != nil {
		return t.db.Close()
	}
	return nil
}

func (t *Target) Ping(ctx context.Context) error {
	return t.db.PingContext(ctx)
}

func (t *Target) ListTables(ctx context.Context) ([]adapters.TableSchema, error) {
	names, err := listTables(ctx, t.db)
	if err != nil {
		return nil, err
	}
	tables := make([]adapters.TableSchema, 0, len(names))
	for _, name := range names {
		schema, err := getSchema(ctx, t.db, name)
		if err != nil {
			return nil, err
		}
		tables = append(tables, *schema)
	}
	return tables, nil
}

func (t *Target) GetSchema(ctx context.Context, table string) (*adapters.TableSchema, error) {
	return getSchema(ctx, t.db, table)
}

// cachedSchema returns the schema for a table, fetching and caching it if needed.
func (t *Target) cachedSchema(ctx context.Context, table string) (*adapters.TableSchema, error) {
	return t.cachedSchemaQ(ctx, t.db, table)
}

// cachedSchemaQ is cachedSchema fetching through q, which inside a
// transaction must be the tx: it holds the target's one connection.
func (t *Target) cachedSchemaQ(ctx context.Context, q queryer, table string) (*adapters.TableSchema, error) {
	t.mu.RLock()
	schema, ok := t.schemas[table]
	t.mu.RUnlock()
	if ok {
		return schema, nil
	}

	schema, err := getSchema(ctx, q, table)
	if err != nil {
		return nil, err
	}

	t.mu.Lock()
	t.schemas[table] = schema
	t.mu.Unlock()
	return schema, nil
}

func (t *Target) CreateTable(ctx context.Context, schema *adapters.TableSchema) error {
	var pkCols []string
	for _, c := range schema.Columns {
		if c.PrimaryKey {
			pkCols = append(pkCols, quote(c.Name))
		}
	}
	defs := make([]string, 0, len(schema.Columns)+1+len(schema.ForeignKeys)+len(schema.Checks))
	for _, c := range schema.Columns {
		def := fmt.Sprintf(`%s %s`, quote(c.Name), mapTypeToSQLite(c.Type))
		// A column-level PRIMARY KEY on more than one column is rejected
		// ("has more than one primary key"); composite keys are declared once
		// at table level below.
		if c.PrimaryKey && len(pkCols) == 1 {
			def += " PRIMARY KEY"
		}
		if !c.Nullable && !c.PrimaryKey {
			def += " NOT NULL"
		}
		if d, ok := adapters.TranslateDefault(c, adapters.DialectSQLite, mapTypeToSQLite(c.Type)); ok {
			def += " DEFAULT " + d
		}
		defs = append(defs, def)
	}
	if len(pkCols) > 1 {
		defs = append(defs, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(pkCols, ", ")))
	}
	// SQLite FK constraints must be declared in CREATE TABLE (no ALTER TABLE ADD FK).
	for _, fk := range schema.ForeignKeys {
		fromCols := make([]string, len(fk.Columns))
		toCols := make([]string, len(fk.RefColumns))
		for i, c := range fk.Columns {
			fromCols[i] = quote(c)
		}
		for i, c := range fk.RefColumns {
			toCols[i] = quote(c)
		}
		fkDef := fmt.Sprintf("FOREIGN KEY (%s) REFERENCES %s (%s)",
			strings.Join(fromCols, ", "), quote(fk.RefTable), strings.Join(toCols, ", "))
		if fk.OnDelete != "" && fk.OnDelete != "NO ACTION" {
			fkDef += " ON DELETE " + fk.OnDelete
		}
		if fk.OnUpdate != "" && fk.OnUpdate != "NO ACTION" {
			fkDef += " ON UPDATE " + fk.OnUpdate
		}
		defs = append(defs, fkDef)
	}
	for _, chk := range schema.Checks {
		defs = append(defs, fmt.Sprintf("CHECK (%s)", chk.Expression))
	}
	query := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (%s)`, quote(schema.Name), strings.Join(defs, ", "))
	if _, err := t.db.ExecContext(ctx, query); err != nil {
		return fmt.Errorf("create table %s: %w", schema.Name, err)
	}
	return nil
}

func (t *Target) CreateIndexes(ctx context.Context, table string, indexes []adapters.IndexDef) error {
	for _, idx := range indexes {
		cols := make([]string, len(idx.Columns))
		for i, c := range idx.Columns {
			cols[i] = quote(c)
		}
		unique := ""
		if idx.Unique {
			unique = "UNIQUE "
		}
		query := fmt.Sprintf(`CREATE %sINDEX IF NOT EXISTS %s ON %s (%s)`,
			unique, quote(idx.Name), quote(table), strings.Join(cols, ", "))
		if _, err := t.db.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("create index %s on %s: %w", idx.Name, table, err)
		}
	}
	return nil
}

// CreateConstraints is a no-op for SQLite: FK and CHECK constraints are included
// inline in CreateTable since SQLite does not support ALTER TABLE ADD CONSTRAINT.
func (t *Target) CreateConstraints(_ context.Context, _ string, _ []adapters.ForeignKey, _ []adapters.CheckConstraint) error {
	return nil
}

func (t *Target) DropTable(ctx context.Context, table string) error {
	_, err := t.db.ExecContext(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, quote(table)))
	return err
}

func (t *Target) TruncateTable(ctx context.Context, table string) error {
	_, err := t.db.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s`, quote(table)))
	return err
}

func (t *Target) AlterTable(ctx context.Context, table string, changes []adapters.SchemaChange) error {
	for _, change := range changes {
		switch change.Type {
		case adapters.ChangeAddColumn:
			def := fmt.Sprintf(`%s %s`, quote(change.Column.Name), mapTypeToSQLite(change.Column.Type))
			if d, ok := adapters.TranslateDefault(change.Column, adapters.DialectSQLite, mapTypeToSQLite(change.Column.Type)); ok {
				def += " DEFAULT " + d
			}
			// SQLite ADD COLUMN cannot be NOT NULL without a default value.
			query := fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s`, quote(table), def)
			if _, err := t.db.ExecContext(ctx, query); err != nil {
				return fmt.Errorf("add column %s.%s: %w", table, change.Column.Name, err)
			}
		default:
			return fmt.Errorf("sqlite does not support %s; rebuild the table manually", change.Type)
		}
	}
	return nil
}

func (t *Target) WriteBatch(ctx context.Context, table string, batch *adapters.Batch) error {
	if len(batch.Records) == 0 {
		return nil
	}
	if t.useCopy {
		return t.writeBatchFast(ctx, table, batch)
	}

	tx, err := t.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()
	if err := t.upsertTx(ctx, tx, table, batch.Records); err != nil {
		return err
	}
	return tx.Commit()
}

// upsertTx writes records to table in tx with WriteBatch's INSERT OR
// REPLACE; a live migration's apply (ChangeTx.Upsert) runs it in its own
// transaction.
func (t *Target) upsertTx(ctx context.Context, tx *sql.Tx, table string, records []map[string]interface{}) error {
	cols, keepBytes, err := t.writeColumnsQ(ctx, tx, table)
	if err != nil {
		return err
	}

	quotedCols := make([]string, len(cols))
	placeholders := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = quote(c)
		placeholders[i] = "?"
	}

	query := fmt.Sprintf(
		`INSERT OR REPLACE INTO %s (%s) VALUES (%s)`,
		quote(table),
		strings.Join(quotedCols, ", "),
		strings.Join(placeholders, ", "),
	)

	stmt, err := tx.PrepareContext(ctx, query)
	if err != nil {
		return fmt.Errorf("prepare insert: %w", err)
	}
	defer stmt.Close()

	for _, rec := range records {
		vals := make([]interface{}, len(cols))
		for i, col := range cols {
			vals[i] = bindValue(rec[col], keepBytes[i])
		}
		if _, err := stmt.ExecContext(ctx, vals...); err != nil {
			return fmt.Errorf("insert record into %s: %w", table, err)
		}
	}
	return nil
}

// writeColumns returns the columns WriteBatch binds, derived from the schema
// rather than from Records[0] so that a first record missing some fields still
// writes every column (the missing ones as NULL). keepBytes[i] reports whether
// cols[i] has BLOB affinity; see bindValue.
func (t *Target) writeColumns(ctx context.Context, table string) (cols []string, keepBytes []bool, err error) {
	return t.writeColumnsQ(ctx, t.db, table)
}

// writeColumnsQ is writeColumns looking the schema up through q (see
// cachedSchemaQ).
func (t *Target) writeColumnsQ(ctx context.Context, q queryer, table string) (cols []string, keepBytes []bool, err error) {
	schema, err := t.cachedSchemaQ(ctx, q, table)
	if err != nil {
		return nil, nil, err
	}
	cols = make([]string, len(schema.Columns))
	keepBytes = make([]bool, len(schema.Columns))
	for i, c := range schema.Columns {
		cols[i] = c.Name
		// Mapped first so a table left by an older run, declared with a
		// source type like bytea, is still recognised as binary.
		keepBytes[i] = hasBlobAffinity(mapTypeToSQLite(c.Type))
	}
	return cols, keepBytes, nil
}

// bindValue converts a []byte to string unless the column is binary. SQLite
// stores a bound []byte as BLOB whatever the column's affinity, and sources
// hand over plenty of text as []byte: lib/pq returns numeric, uuid and json
// that way, and the MySQL source every column. Stored as BLOB, those values
// never compare equal to text (WHERE id = '<uuid>' matches nothing), and
// numeric text escapes the column's affinity conversion.
func bindValue(v interface{}, keepBytes bool) interface{} {
	if b, ok := v.([]byte); ok && !keepBytes {
		return string(b)
	}
	return v
}

// writeBatchFast is the bulk-copy write path (see EnableCopy). It disables
// per-commit fsync for this transaction and batches many rows into each
// INSERT OR REPLACE statement instead of one row per Exec call, chunked to
// stay under SQLite's bound-parameter limit (SQLITE_LIMIT_VARIABLE_NUMBER;
// 900 total params is a safe ceiling across the SQLite versions this project
// targets, including older builds capped at 999).
func (t *Target) writeBatchFast(ctx context.Context, table string, batch *adapters.Batch) error {
	cols, keepBytes, err := t.writeColumns(ctx, table)
	if err != nil {
		return err
	}

	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = quote(c)
	}

	maxRows := 900 / len(cols)
	if maxRows < 1 {
		maxRows = 1
	}

	// PRAGMA synchronous can't be changed inside a transaction, and it's
	// scoped to the connection it runs on — so this must claim a single
	// connection from the pool up front and run both the PRAGMA and the
	// transaction on it, rather than letting BeginTx grab whichever
	// connection happens to be free.
	conn, err := t.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("get connection: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `PRAGMA synchronous = OFF`); err != nil {
		return fmt.Errorf("set synchronous=off: %w", err)
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	for start := 0; start < len(batch.Records); start += maxRows {
		end := start + maxRows
		if end > len(batch.Records) {
			end = len(batch.Records)
		}
		chunk := batch.Records[start:end]

		rowPlaceholders := make([]string, len(chunk))
		allVals := make([]interface{}, 0, len(chunk)*len(cols))
		ph := "(" + strings.TrimRight(strings.Repeat("?, ", len(cols)), ", ") + ")"
		for r, rec := range chunk {
			rowPlaceholders[r] = ph
			for i, col := range cols {
				allVals = append(allVals, bindValue(rec[col], keepBytes[i]))
			}
		}

		query := fmt.Sprintf(`INSERT OR REPLACE INTO %s (%s) VALUES %s`,
			quote(table), strings.Join(quotedCols, ", "), strings.Join(rowPlaceholders, ", "))
		if _, err := tx.ExecContext(ctx, query, allVals...); err != nil {
			return fmt.Errorf("insert chunk into %s: %w", table, err)
		}
	}

	return tx.Commit()
}

func (t *Target) CheckPermissions(ctx context.Context) (*adapters.PermissionCheck, error) {
	check := &adapters.PermissionCheck{}

	// Close the rows: left open they hold their connection, and the
	// target's only connection with it.
	rows, err := t.db.QueryContext(ctx, `SELECT name FROM sqlite_master LIMIT 1`)
	if err != nil {
		check.Errors = append(check.Errors, fmt.Sprintf("read check failed: %v", err))
		return check, nil
	}
	rows.Close()
	check.CanRead = true

	// Probe write access by creating and immediately dropping a sentinel table.
	_, err = t.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _xferdb_probe (id INTEGER PRIMARY KEY)`)
	if err != nil {
		check.Errors = append(check.Errors, fmt.Sprintf("create table check failed: %v", err))
		return check, nil
	}
	check.CanCreateTable = true

	_, err = t.db.ExecContext(ctx, `INSERT INTO _xferdb_probe DEFAULT VALUES`)
	if err != nil {
		check.Errors = append(check.Errors, fmt.Sprintf("write check failed: %v", err))
	} else {
		check.CanWrite = true
	}

	t.db.ExecContext(ctx, `DROP TABLE IF EXISTS _xferdb_probe`) //nolint:errcheck
	return check, nil
}

func (t *Target) GetInfo(ctx context.Context) (*adapters.DatabaseInfo, error) {
	info := &adapters.DatabaseInfo{Type: "SQLite"}

	// Get version
	var version string
	if err := t.db.QueryRowContext(ctx, `SELECT sqlite_version()`).Scan(&version); err == nil {
		info.Version = version
	}

	// Get database path from config
	if t.config.DSN != "" {
		info.Database = t.config.DSN
	} else if t.config.Database != "" {
		info.Database = t.config.Database
	}

	// Count tables
	tables, err := listTables(ctx, t.db)
	if err == nil {
		info.Tables = len(tables)
	}

	// Get database size using PRAGMA
	var pageCount, pageSize int64
	if err := t.db.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&pageCount); err == nil {
		if err := t.db.QueryRowContext(ctx, `PRAGMA page_size`).Scan(&pageSize); err == nil {
			info.SizeBytes = pageCount * pageSize
			info.SizeHuman = units.Bytes(info.SizeBytes)
		}
	}

	// SQLite has no SSL
	info.SSL = "n/a"

	return info, nil
}

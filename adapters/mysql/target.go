package mysql

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/units"
)

// Target implements adapters.TargetAdapter for MySQL.
type Target struct {
	db      *sql.DB
	config  adapters.ConnectionConfig
	mu      sync.RWMutex
	schemas map[string]*adapters.TableSchema
	// keyTypes caches each table's column DATA_TYPEs for bindKey.
	keyTypes map[string]map[string]string
	useCopy  bool // use LOAD DATA LOCAL INFILE instead of INSERT; only safe when target table is clean
}

func NewTarget() adapters.TargetAdapter {
	return &Target{schemas: make(map[string]*adapters.TableSchema)}
}

// EnableCopy switches WriteBatch to use LOAD DATA LOCAL INFILE instead of
// multi-row INSERT. Implements adapters.BulkCopyWriter. Must only be called
// when the target table is guaranteed empty (truncate or recreate-schema
// mode) — mirrored here for consistency with the postgres adapter, though
// LOAD DATA REPLACE (see writeBatchLoadData) tolerates a non-empty target
// too, unlike postgres's raw COPY.
func (t *Target) EnableCopy() {
	t.useCopy = true
}

func (t *Target) Connect(ctx context.Context, config adapters.ConnectionConfig) error {
	db, err := openDB(ctx, config, targetDSN(buildDSN(config)))
	if err != nil {
		return fmt.Errorf("mysql open: %w", err)
	}
	t.db = db
	t.config = config
	return t.Ping(ctx)
}

func (t *Target) Close() error {
	if t.db != nil {
		forgetServer(t.db)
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

func (t *Target) CreateTable(ctx context.Context, schema *adapters.TableSchema) error {
	defs := make([]string, 0, len(schema.Columns))
	var pks []string
	auto := autoIncrementColumn(schema.Columns)
	for _, c := range schema.Columns {
		colType := t.mapType(ctx, c.Type)
		if c.PrimaryKey {
			colType = mysqlKeyableType(colType)
		}
		def := fmt.Sprintf(`%s %s`, quote(c.Name), colType)
		if !c.Nullable {
			def += " NOT NULL"
		}
		if c.Name == auto && isIntegerType(colType) {
			def += " AUTO_INCREMENT"
		} else if d, ok := adapters.TranslateDefault(c, adapters.DialectMySQL, colType); ok {
			def += " DEFAULT " + d
		}
		defs = append(defs, def)
		if c.PrimaryKey {
			pks = append(pks, quote(c.Name))
		}
	}
	if len(pks) > 0 {
		defs = append(defs, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(pks, ", ")))
	}

	query := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (%s)`,
		quote(schema.Name), strings.Join(defs, ", "))
	if _, err := t.db.ExecContext(ctx, query); err != nil {
		return fmt.Errorf("create table %s: %w", schema.Name, err)
	}

	t.mu.Lock()
	t.schemas[schema.Name] = schema
	t.mu.Unlock()
	return nil
}

func (t *Target) CreateIndexes(ctx context.Context, table string, indexes []adapters.IndexDef) error {
	for _, idx := range indexes {
		var count int
		if err := t.db.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM information_schema.STATISTICS
			WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?`,
			table, idx.Name).Scan(&count); err != nil {
			return fmt.Errorf("check index %s existence: %w", idx.Name, err)
		}
		if count > 0 {
			continue // already exists — idempotent on resume
		}
		types, err := t.columnDataTypes(ctx, table)
		if err != nil {
			return fmt.Errorf("create index %s on %s: %w", idx.Name, table, err)
		}
		cols := make([]string, len(idx.Columns))
		for i, c := range idx.Columns {
			cols[i] = quote(c)
			if !needsPrefix(types[strings.ToLower(c)]) {
				continue
			}
			// MySQL indexes a TEXT/BLOB column only by a prefix (Error 1170).
			// For a plain index that only costs selectivity. A unique one
			// would treat rows sharing the prefix as duplicates, and the
			// upsert would then merge them, so it is refused instead.
			if idx.Unique {
				return fmt.Errorf("create unique index %s on %s: column %s is %s, which MySQL can only index by a prefix, and a prefix would make different values collide; give the column a VARCHAR/VARBINARY type with a plan override, or leave the table out",
					idx.Name, table, c, strings.ToUpper(types[strings.ToLower(c)]))
			}
			cols[i] += fmt.Sprintf("(%d)", indexPrefixLength)
		}
		unique := ""
		if idx.Unique {
			unique = "UNIQUE "
		}
		q := fmt.Sprintf(`CREATE %sINDEX %s ON %s (%s)`,
			unique, quote(idx.Name), quote(table), strings.Join(cols, ", "))
		if _, err := t.db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("create index %s on %s: %w", idx.Name, table, err)
		}
	}
	return nil
}

// indexPrefixLength is the prefix a TEXT/BLOB column is indexed by: 255
// characters of utf8mb4 is 1020 bytes, so three such columns still fit
// InnoDB's 3072-byte key limit.
const indexPrefixLength = 255

// needsPrefix reports whether MySQL indexes a column of this DATA_TYPE only
// by a prefix length.
func needsPrefix(dataType string) bool {
	switch dataType {
	case "tinytext", "text", "mediumtext", "longtext",
		"tinyblob", "blob", "mediumblob", "longblob":
		return true
	}
	return false
}

// columnDataTypes reads the table's DATA_TYPE per lower-cased column name.
func (t *Target) columnDataTypes(ctx context.Context, table string) (map[string]string, error) {
	rows, err := t.db.QueryContext(ctx, `
		SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, table)
	if err != nil {
		return nil, fmt.Errorf("read column types: %w", err)
	}
	defer rows.Close()
	types := make(map[string]string)
	for rows.Next() {
		var name, dataType string
		if err := rows.Scan(&name, &dataType); err != nil {
			return nil, err
		}
		types[strings.ToLower(name)] = strings.ToLower(dataType)
	}
	return types, rows.Err()
}

func (t *Target) CreateConstraints(ctx context.Context, table string, fks []adapters.ForeignKey, checks []adapters.CheckConstraint) error {
	for _, fk := range fks {
		var count int
		if err := t.db.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS
			WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND CONSTRAINT_NAME = ?`,
			table, fk.Name).Scan(&count); err != nil {
			return fmt.Errorf("check fk existence %s: %w", fk.Name, err)
		}
		if count > 0 {
			continue
		}
		fromCols := make([]string, len(fk.Columns))
		toCols := make([]string, len(fk.RefColumns))
		for i, c := range fk.Columns {
			fromCols[i] = quote(c)
		}
		for i, c := range fk.RefColumns {
			toCols[i] = quote(c)
		}
		q := fmt.Sprintf(
			`ALTER TABLE %s ADD CONSTRAINT %s FOREIGN KEY (%s) REFERENCES %s (%s)`,
			quote(table), quote(fk.Name),
			strings.Join(fromCols, ", "),
			quote(fk.RefTable),
			strings.Join(toCols, ", "),
		)
		if fk.OnDelete != "" && fk.OnDelete != "NO ACTION" {
			q += " ON DELETE " + fk.OnDelete
		}
		if fk.OnUpdate != "" && fk.OnUpdate != "NO ACTION" {
			q += " ON UPDATE " + fk.OnUpdate
		}
		if _, err := t.db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("add foreign key %s.%s: %w", table, fk.Name, err)
		}
	}

	for _, chk := range checks {
		var count int
		if err := t.db.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS
			WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND CONSTRAINT_NAME = ?`,
			table, chk.Name).Scan(&count); err != nil {
			return fmt.Errorf("check constraint existence %s: %w", chk.Name, err)
		}
		if count > 0 {
			continue
		}
		q := fmt.Sprintf(`ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s)`,
			quote(table), quote(chk.Name), chk.Expression)
		if _, err := t.db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("add check %s.%s: %w", table, chk.Name, err)
		}
	}
	return nil
}

func (t *Target) DropTable(ctx context.Context, table string) error {
	return t.withoutFKChecks(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, quote(table)))
}

// DropForeignKeys implements adapters.ForeignKeyDropper. MySQL has no
// DROP FOREIGN KEY IF EXISTS, so each name is looked up first.
func (t *Target) DropForeignKeys(ctx context.Context, table string, names []string) error {
	for _, name := range names {
		var n int
		if err := t.db.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS
			WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND CONSTRAINT_NAME = ?
			  AND CONSTRAINT_TYPE = 'FOREIGN KEY'`, table, name).Scan(&n); err != nil {
			return fmt.Errorf("look up foreign key %s.%s: %w", table, name, err)
		}
		if n == 0 {
			continue
		}
		if _, err := t.db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s DROP FOREIGN KEY %s`,
			quote(table), quote(name))); err != nil {
			return fmt.Errorf("drop foreign key %s.%s: %w", table, name, err)
		}
	}
	return nil
}

func (t *Target) TruncateTable(ctx context.Context, table string) error {
	return t.withoutFKChecks(ctx, fmt.Sprintf(`TRUNCATE TABLE %s`, quote(table)))
}

// withoutFKChecks runs stmt with foreign key checks off. MySQL refuses to
// drop (3730) or truncate (1701) a table another table's foreign key
// references (#192), which every rerun with recreate schema or truncate
// hits, while PostgreSQL drops with CASCADE. The tables are emptied or
// dropped together and the constraints recreated after the copy
// (CreateConstraints), so nothing is left pointing at missing rows.
// foreign_key_checks is a session variable: stmt runs on a connection of
// its own, which is set back before it returns to the pool, or discarded.
func (t *Target) withoutFKChecks(ctx context.Context, stmt string) error {
	conn, err := t.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `SET SESSION foreign_key_checks = 0`); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, stmt)
	if _, rerr := conn.ExecContext(context.WithoutCancel(ctx), `SET SESSION foreign_key_checks = 1`); rerr != nil {
		// Never hand the pool a connection that skips the checks.
		conn.Raw(func(any) error { return driver.ErrBadConn }) //nolint:errcheck
	}
	return err
}

func (t *Target) AlterTable(ctx context.Context, table string, changes []adapters.SchemaChange) error {
	for _, change := range changes {
		var query string
		switch change.Type {
		case adapters.ChangeAddColumn:
			def := fmt.Sprintf(`%s %s`, quote(change.Column.Name), t.mapType(ctx, change.Column.Type))
			if !change.Column.Nullable {
				def += " NOT NULL"
			}
			if d, ok := adapters.TranslateDefault(change.Column, adapters.DialectMySQL, t.mapType(ctx, change.Column.Type)); ok {
				def += " DEFAULT " + d
			}
			query = fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s`, quote(table), def)
		case adapters.ChangeDropColumn:
			query = fmt.Sprintf(`ALTER TABLE %s DROP COLUMN %s`,
				quote(table), quote(change.Column.Name))
		case adapters.ChangeAlterColumn:
			def := fmt.Sprintf(`%s %s`, quote(change.Column.Name), t.mapType(ctx, change.Column.Type))
			if !change.Column.Nullable {
				def += " NOT NULL"
			}
			query = fmt.Sprintf(`ALTER TABLE %s MODIFY COLUMN %s`, quote(table), def)
		default:
			return fmt.Errorf("unsupported change type: %s", change.Type)
		}
		if _, err := t.db.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("alter table %s (%s %s): %w",
				table, change.Type, change.Column.Name, err)
		}
	}
	return nil
}

func (t *Target) WriteBatch(ctx context.Context, table string, batch *adapters.Batch) error {
	if len(batch.Records) == 0 {
		return nil
	}
	if t.useCopy {
		return t.writeBatchLoadData(ctx, table, batch)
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

// upsertTx writes records to table in tx with the upsert WriteBatch uses; a
// live migration's apply (ChangeTx.Upsert) runs it in its own transaction.
func (t *Target) upsertTx(ctx context.Context, tx *sql.Tx, table string, records []map[string]interface{}) error {
	schema, err := t.cachedSchema(ctx, table)
	if err != nil {
		return err
	}
	pks := pkColumns(schema)

	// Derive columns from the schema, not from Records[0].
	// This ensures all columns are included even if the first record
	// is missing some fields (which would become NULL).
	cols := make([]string, 0, len(schema.Columns))
	for _, c := range schema.Columns {
		cols = append(cols, c.Name)
	}

	quotedCols := make([]string, len(cols))
	placeholders := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = quote(c)
		placeholders[i] = "?"
	}

	// Build ON DUPLICATE KEY UPDATE clause for non-PK columns.
	pkSet := map[string]bool{}
	for _, pk := range pks {
		pkSet[pk] = true
	}
	setClauses := make([]string, 0, len(cols))
	for _, col := range cols {
		if !pkSet[col] {
			setClauses = append(setClauses, fmt.Sprintf(`%s = VALUES(%s)`, quote(col), quote(col)))
		}
	}

	var upsertClause string
	if len(setClauses) > 0 {
		upsertClause = "ON DUPLICATE KEY UPDATE " + strings.Join(setClauses, ", ")
	} else {
		// All columns are PKs — nothing to update on conflict.
		upsertClause = "ON DUPLICATE KEY UPDATE " + quote(cols[0]) + " = " + quote(cols[0])
	}

	// Chunk to avoid oversized packets (MySQL default max_allowed_packet is 64MB).
	// 1000 rows per INSERT is a safe default regardless of column count.
	const chunkSize = 1000

	for start := 0; start < len(records); start += chunkSize {
		end := start + chunkSize
		if end > len(records) {
			end = len(records)
		}
		chunk := records[start:end]

		rowPlaceholders := make([]string, len(chunk))
		allVals := make([]interface{}, 0, len(chunk)*len(cols))
		ph := "(" + strings.Join(placeholders, ", ") + ")"
		for i, rec := range chunk {
			rowPlaceholders[i] = ph
			for _, col := range cols {
				allVals = append(allVals, mysqlValue(rec[col]))
			}
		}

		chunkQuery := fmt.Sprintf(`INSERT INTO %s (%s) VALUES %s %s`,
			quote(table),
			strings.Join(quotedCols, ", "),
			strings.Join(rowPlaceholders, ", "),
			upsertClause,
		)
		if _, err := tx.ExecContext(ctx, chunkQuery, allVals...); err != nil {
			return fmt.Errorf("insert chunk into %s: %w", table, err)
		}
	}

	return nil
}

// loadDataHandlerSeq gives each writeBatchLoadData call a unique reader-handler
// name — go-sql-driver/mysql's registry is process-global, and multiple
// tables can be migrated concurrently (cfg.TableWorkers) against the same
// *Target, so names must never collide.
var loadDataHandlerSeq int64

// writeBatchLoadData uses LOAD DATA LOCAL INFILE to stream rows into the
// table via an in-memory io.Reader registered with the driver. This is
// dramatically faster than multi-row INSERT for large batches. It uses
// REPLACE INTO TABLE rather than a bare LOAD DATA, so — unlike postgres's
// raw COPY — a row that collides with an existing primary key is overwritten
// rather than aborting the whole batch; EnableCopy's precondition (empty
// target) should still hold, but this makes the fast path fail closed rather
// than open if that precondition is ever violated.
func (t *Target) writeBatchLoadData(ctx context.Context, table string, batch *adapters.Batch) error {
	// Fetch schema so we can derive columns from it, not from Records[0].
	// This ensures all columns are included even if the first record is missing
	// some fields (which would become NULL).
	schema, err := t.cachedSchema(ctx, table)
	if err != nil {
		return fmt.Errorf("load data into %s: %w", table, err)
	}

	cols := make([]string, 0, len(schema.Columns))
	for _, c := range schema.Columns {
		cols = append(cols, c.Name)
	}

	var buf bytes.Buffer
	for _, rec := range batch.Records {
		for i, col := range cols {
			if i > 0 {
				buf.WriteByte('\t')
			}
			writeLoadDataField(&buf, rec[col])
		}
		buf.WriteByte('\n')
	}

	handlerName := fmt.Sprintf("xferdb_%s_%d", table, atomic.AddInt64(&loadDataHandlerSeq, 1))
	mysql.RegisterReaderHandler(handlerName, func() io.Reader { return bytes.NewReader(buf.Bytes()) })
	defer mysql.DeregisterReaderHandler(handlerName)

	quotedCols, set := loadDataColumns(schema.Columns, isMariaDB(ctx, t.db))

	// CHARACTER SET binary tells the server not to validate/transcode the
	// input against the connection's charset (utf8mb4 by default), which
	// otherwise rejects raw binary column values (e.g. BLOB/VARBINARY) as
	// invalid multi-byte sequences. Plain text columns round-trip unaffected
	// since their bytes are copied through as-is.
	query := fmt.Sprintf(
		`LOAD DATA LOCAL INFILE 'Reader::%s' REPLACE INTO TABLE %s CHARACTER SET binary FIELDS TERMINATED BY '\t' ESCAPED BY '\\' LINES TERMINATED BY '\n' (%s)%s`,
		handlerName, quote(table), strings.Join(quotedCols, ", "), set,
	)
	if _, err := t.db.ExecContext(ctx, query); err != nil {
		return fmt.Errorf("load data into %s: %w", table, err)
	}
	return nil
}

// loadDataColumns is LOAD DATA's column list, and its SET clause ("" when
// none). The file is read as CHARACTER SET binary, so that BLOB/VARBINARY
// values aren't checked as utf8mb4, but MySQL builds no JSON value from a
// binary string (3144, #254), and MariaDB's own types (UUID, INET4, INET6)
// take it as their binary form and refuse it ("Incorrect uuid value",
// #100): those columns are read into a variable and set from it converted
// to text. cols may be the source's schema (CreateTable caches it), so a
// JSON column is known by the type it gets here.
func loadDataColumns(cols []adapters.ColumnDef, maria bool) ([]string, string) {
	list := make([]string, len(cols))
	var sets []string
	for i, c := range cols {
		if strings.EqualFold(mapTypeToMySQL(c.Type), "json") ||
			maria && mariaDBTypes[strings.ToLower(strings.TrimSpace(c.Type))] {
			v := fmt.Sprintf("@xferdb_c%d", i)
			list[i] = v
			sets = append(sets, fmt.Sprintf("%s = CONVERT(%s USING utf8mb4)", quote(c.Name), v))
			continue
		}
		list[i] = quote(c.Name)
	}
	if len(sets) == 0 {
		return list, ""
	}
	return list, " SET " + strings.Join(sets, ", ")
}

// timeOfDayLayout is how a time of day is written to a TIME column.
const timeOfDayLayout = "15:04:05.999999"

// isTimeOfDay reports whether t is a time of day rather than a timestamp:
// lib/pq returns a PostgreSQL time on 0000-01-01, which go-sql-driver/mysql
// refuses ("year is not in the range [1, 9999]: 0"), and no DATETIME or
// TIMESTAMP is in year 0 (#252).
func isTimeOfDay(t time.Time) bool {
	return t.Year() == 0
}

// mysqlValue converts a record value for an INSERT argument: a time of day
// becomes its TIME text.
func mysqlValue(v interface{}) interface{} {
	if t, ok := v.(time.Time); ok && isTimeOfDay(t) {
		return t.Format(timeOfDayLayout)
	}
	return v
}

// writeLoadDataField appends v's LOAD DATA text representation to buf,
// backslash-escaping the characters that are significant to the default
// FIELDS TERMINATED BY '\t' / LINES TERMINATED BY '\n' / ESCAPED BY '\\'
// format (there is no bytea-style binary encoding to worry about here, unlike
// postgres's COPY protocol — every value, []byte or not, becomes escaped
// text, which is exactly the representation LOAD DATA expects for BLOB
// columns too).
func writeLoadDataField(buf *bytes.Buffer, v interface{}) {
	if v == nil {
		buf.WriteString(`\N`)
		return
	}
	var s string
	switch x := v.(type) {
	case []byte:
		s = string(x)
	case string:
		s = x
	case time.Time:
		if isTimeOfDay(x) {
			s = x.Format(timeOfDayLayout)
		} else {
			s = x.Format("2006-01-02 15:04:05.999999")
		}
	case bool:
		if x {
			s = "1"
		} else {
			s = "0"
		}
	default:
		s = fmt.Sprint(x)
	}
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\', '\t', '\n', '\r', 0:
			buf.WriteByte('\\')
		}
		buf.WriteByte(s[i])
	}
}

func (t *Target) CheckPermissions(ctx context.Context) (*adapters.PermissionCheck, error) {
	check := &adapters.PermissionCheck{}

	if err := t.db.QueryRowContext(ctx,
		`SELECT 1 FROM information_schema.tables LIMIT 1`).Err(); err != nil {
		check.Errors = append(check.Errors, fmt.Sprintf("read check failed: %v", err))
		return check, nil
	}
	check.CanRead = true

	_, err := t.db.ExecContext(ctx, `CREATE TEMPORARY TABLE IF NOT EXISTS _xferdb_probe (id INT PRIMARY KEY)`)
	if err != nil {
		check.Errors = append(check.Errors, fmt.Sprintf("create table check failed: %v", err))
		return check, nil
	}
	check.CanCreateTable = true

	_, err = t.db.ExecContext(ctx, `INSERT INTO _xferdb_probe (id) VALUES (1)`)
	if err != nil {
		check.Errors = append(check.Errors, fmt.Sprintf("write check failed: %v", err))
	} else {
		check.CanWrite = true
	}

	t.db.ExecContext(ctx, `DROP TEMPORARY TABLE IF EXISTS _xferdb_probe`) //nolint:errcheck
	return check, nil
}

func (t *Target) GetInfo(ctx context.Context) (*adapters.DatabaseInfo, error) {
	info := &adapters.DatabaseInfo{Type: "MySQL"}

	// Get version
	var version string
	if err := t.db.QueryRowContext(ctx, `SELECT VERSION()`).Scan(&version); err == nil {
		info.Version = displayVersion(version)
		if strings.Contains(strings.ToLower(version), "mariadb") {
			info.Type = "MariaDB"
		}
	}

	// Get current database name
	var dbName sql.NullString
	if err := t.db.QueryRowContext(ctx, `SELECT DATABASE()`).Scan(&dbName); err == nil && dbName.Valid {
		info.Database = dbName.String
	}

	// Get host from config
	if t.config.Host != "" {
		port := t.config.Port
		if port == 0 {
			port = 3306
		}
		info.Host = fmt.Sprintf("%s:%d", t.config.Host, port)
	}

	// Count tables
	tables, err := listTables(ctx, t.db)
	if err == nil {
		info.Tables = len(tables)
	}

	// Get database size
	if info.Database != "" {
		var sizeBytes sql.NullInt64
		err := t.db.QueryRowContext(ctx, `
			SELECT SUM(data_length + index_length)
			FROM information_schema.tables
			WHERE table_schema = ?`, info.Database).Scan(&sizeBytes)
		if err == nil && sizeBytes.Valid {
			info.SizeBytes = sizeBytes.Int64
			info.SizeHuman = units.Bytes(sizeBytes.Int64)
		}
	}

	// Check SSL status
	var sslCipher sql.NullString
	if err := t.db.QueryRowContext(ctx, `SHOW STATUS LIKE 'Ssl_cipher'`).Scan(new(string), &sslCipher); err == nil {
		if sslCipher.Valid && sslCipher.String != "" {
			info.SSL = "enabled"
		} else {
			info.SSL = "disabled"
		}
	}

	return info, nil
}

// cachedSchema returns the schema for a table, fetching and caching it if needed.
func (t *Target) cachedSchema(ctx context.Context, table string) (*adapters.TableSchema, error) {
	t.mu.RLock()
	schema, ok := t.schemas[table]
	t.mu.RUnlock()
	if ok {
		return schema, nil
	}

	schema, err := getSchema(ctx, t.db, table)
	if err != nil {
		return nil, err
	}

	t.mu.Lock()
	t.schemas[table] = schema
	t.mu.Unlock()
	return schema, nil
}

// CreateDatabase implements adapters.DatabaseCreator.
func (t *Target) CreateDatabase(ctx context.Context, name string) error {
	if _, err := t.db.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS "+quote(name)); err != nil {
		return fmt.Errorf("create database %s: %w", name, err)
	}
	return nil
}

package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strings"

	_ "github.com/lib/pq"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// buildDSN constructs a postgres connection string from config fields.
// If DSN is already set it is used directly, a yugabyte:// URL as the
// postgres:// URL it stands for.
func buildDSN(config adapters.ConnectionConfig) string {
	if config.DSN != "" {
		return withSearchPath(postgresURL(config.DSN), config.Schema)
	}
	sslMode := config.SSLMode
	if sslMode == "" {
		sslMode = "disable"
	}
	port := config.Port
	if port == 0 {
		port = DefaultPort(config.Type)
	}
	dsn := fmt.Sprintf(
		"host=%s port=%d dbname=%s user=%s password=%s sslmode=%s",
		dsnValue(config.Host), port, dsnValue(config.Database), dsnValue(config.Username),
		dsnValue(config.Password), dsnValue(sslMode),
	)
	return withSearchPath(dsn, config.Schema)
}

// DefaultPort is the port a server of adapter type t listens on unless told
// otherwise: 5433 for YugabyteDB's YSQL, 5432 for PostgreSQL.
func DefaultPort(t string) int {
	if t == adapters.TypeYugabyte {
		return 5433
	}
	return 5432
}

// postgresURL turns a yugabyte:// (or yugabytedb://) URL, which names the
// adapter type, into the postgres:// URL lib/pq and pgconn understand. Any
// other DSN is returned as is.
func postgresURL(dsn string) string {
	lower := strings.ToLower(dsn)
	for _, scheme := range []string{"yugabyte://", "yugabytedb://"} {
		if strings.HasPrefix(lower, scheme) {
			return "postgres://" + dsn[len(scheme):]
		}
	}
	return dsn
}

// withSearchPath adds schema to dsn (keyword or URL form) as the session's
// search_path; lib/pq passes unknown keys on as run-time parameters. Every
// unqualified table name the adapter uses (reads, upserts, COPY) then
// resolves in that schema, and the catalog queries filter on
// current_schema(). Empty schema leaves dsn as is: public, or whatever the
// DSN itself sets.
func withSearchPath(dsn, schema string) string {
	if schema == "" {
		return dsn
	}
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		return dsn + sep + "search_path=" + url.QueryEscape(quote(schema))
	}
	return dsn + " search_path=" + dsnValue(quote(schema))
}

// dsnValue quotes a keyword/value connection-string value. Unquoted, an empty
// value swallows the next keyword (`password= sslmode=disable` sets the
// password to "sslmode=disable"), and a space or quote splits it; libpq
// takes any value in single quotes with \ and \' escaped.
func dsnValue(v string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(v) + "'"
}

// quote returns a safely double-quoted PostgreSQL identifier.
func quote(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// Table names. A table in the connection's own schema (current_schema():
// ConnectionConfig.Schema via search_path, or public) is named bare, as it
// always has been, so existing projects, checkpoints and plans keep their
// names; a table in any other schema is named "schema.table". splitName and
// qualify turn such a name back into its parts and into SQL.
//
// That naming can't carry a dot inside a table or schema name: "orders.2024"
// in the own schema reads as table 2024 in schema orders (#177), so a source
// refuses such tables (listTables' dotted, DottedNamesError) rather than
// copying the wrong one.

// splitName splits "schema.table" at the first dot; a bare name returns an
// empty schema, meaning the connection's own.
func splitName(name string) (schema, table string) {
	if i := strings.IndexByte(name, '.'); i > 0 {
		return name[:i], name[i+1:]
	}
	return "", name
}

// qualify returns name as a quoted SQL identifier, schema-qualified when it
// names one.
func qualify(name string) string {
	schema, table := splitName(name)
	if schema == "" {
		return quote(table)
	}
	return quote(schema) + "." + quote(table)
}

// schemaExpr is the SQL for the schema a name's catalog lookup filters on:
// the given one ($n), or the connection's own when it is empty.
func schemaExpr(n int) string {
	return fmt.Sprintf("COALESCE(NULLIF($%d::text, ''), current_schema())", n)
}

// listTables returns the base tables of the connection's own schema, or with
// all set, of every schema except the system ones and the server image's
// own (notPlatform, #317), named as described above.
// Tables the naming can't express (a dot in the table's name, or in the
// schema of a table named "schema.table") are left out of names and returned
// in dotted instead, quoted as SQL identifiers.
func listTables(ctx context.Context, db *sql.DB, all bool) (names, dotted []string, err error) {
	filter := "table_schema = current_schema()"
	if all {
		// xferdb_cdc holds a live migration's applied positions
		// (changes.go), never data to migrate.
		filter = `table_schema NOT IN ('pg_catalog', 'information_schema', '` + changeStateSchema + `')
		  AND table_schema NOT LIKE 'pg\_%' AND ` + notPlatform("table_schema")
	}
	// A live migration's heartbeats on a YugabyteDB source (yugabyte_cdc.go).
	filter += ` AND NOT (table_schema = current_schema() AND table_name = '` + heartbeatTable + `')`
	rows, err := db.QueryContext(ctx, `
		SELECT table_schema, table_name, table_schema = current_schema()
		FROM information_schema.tables
		WHERE table_type = 'BASE TABLE' AND `+filter+`
		  -- A partition is migrated through its root (#310): reading the root
		  -- returns every partition's rows, and listing both copied them twice.
		  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class c
		    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		    WHERE n.nspname = table_schema AND c.relname = table_name AND c.relispartition)
		ORDER BY table_schema <> current_schema(), table_schema, table_name`)
	if err != nil {
		return nil, nil, fmt.Errorf("postgres list tables: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var schema, table string
		var own bool
		if err := rows.Scan(&schema, &table, &own); err != nil {
			return nil, nil, err
		}
		switch {
		case strings.Contains(table, ".") || (!own && strings.Contains(schema, ".")):
			dotted = append(dotted, quote(schema)+"."+quote(table))
		case own:
			names = append(names, table)
		default:
			names = append(names, schema+"."+table)
		}
	}
	return names, dotted, rows.Err()
}

// DottedNamesError is a source's refusal of tables whose names contain a dot
// (#177): XferDB names a table "schema.table", so it would read such a table
// as another one, or as one in another schema.
type DottedNamesError struct {
	Tables []string // quoted, schema-qualified
}

func (e *DottedNamesError) Error() string {
	return fmt.Sprintf("XferDB can't migrate a table whose name, or whose schema's name, contains a dot; rename %s, or set the connection's schema to one without such tables",
		strings.Join(e.Tables, ", "))
}

// schemasOf returns the distinct schemas of table names from listTables, a
// bare name counting as own, the connection's schema.
func schemasOf(names []string, own string) []string {
	var out []string
	seen := map[string]bool{}
	for _, n := range names {
		s, _ := splitName(n)
		if s == "" {
			s = own
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// schemasWithTables returns the schemas other than the connection's own that
// hold base tables, for pointing a user whose schema is empty at the right one.
func schemasWithTables(ctx context.Context, db *sql.DB) ([]string, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT DISTINCT table_schema
		FROM information_schema.tables
		WHERE table_type = 'BASE TABLE'
		  AND table_schema NOT IN ('pg_catalog', 'information_schema', '`+changeStateSchema+`')
		  AND table_schema IS DISTINCT FROM current_schema()
		  AND `+notPlatform("table_schema")+`
		ORDER BY table_schema`)
	if err != nil {
		return nil, err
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

// getSchema introspects a table using information_schema and pg catalog tables.
func getSchema(ctx context.Context, db *sql.DB, name string) (*adapters.TableSchema, error) {
	schemaName, table := splitName(name)
	// Primary key columns.
	pkRows, err := db.QueryContext(ctx, `
		SELECT kcu.column_name
		FROM information_schema.key_column_usage kcu
		JOIN information_schema.table_constraints tc
		    ON tc.constraint_name = kcu.constraint_name
		   AND tc.table_schema    = kcu.table_schema
		WHERE tc.constraint_type = 'PRIMARY KEY'
		  AND tc.table_schema    = `+schemaExpr(2)+`
		  AND tc.table_name      = $1`, table, schemaName)
	if err != nil {
		return nil, fmt.Errorf("postgres primary keys(%s): %w", table, err)
	}
	defer pkRows.Close()

	pkCols := map[string]bool{}
	for pkRows.Next() {
		var col string
		if err := pkRows.Scan(&col); err != nil {
			return nil, err
		}
		pkCols[col] = true
	}
	if err := pkRows.Err(); err != nil {
		return nil, err
	}

	// Columns — use pg_catalog directly so format_type() returns the exact type
	// string including dimensions and user-defined types (e.g. vector(1536),
	// character varying(255)). information_schema.columns returns 'USER-DEFINED'
	// for custom types like pgvector, which is not valid SQL.
	colRows, err := db.QueryContext(ctx, `
		SELECT
			a.attname,
			pg_catalog.format_type(a.atttypid, a.atttypmod),
			CASE WHEN a.attnotnull THEN 'NO' ELSE 'YES' END,
			pg_catalog.pg_get_expr(d.adbin, d.adrelid),
			pg_catalog.pg_get_serial_sequence(format('%I.%I', `+schemaExpr(2)+`, $1::text), a.attname) IS NOT NULL,
			-- attgenerated is PostgreSQL 12+ (YugabyteDB 2.x is 11): read
			-- through to_jsonb, NULL where the column doesn't exist.
			COALESCE(to_jsonb(a) ->> 'attgenerated', '') = 's'
		FROM pg_catalog.pg_attribute a
		LEFT JOIN pg_catalog.pg_attrdef d
			ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		WHERE a.attrelid = format('%I.%I', `+schemaExpr(2)+`, $1::text)::regclass
		AND a.attnum > 0
		AND NOT a.attisdropped
		ORDER BY a.attnum`, table, schemaName)
	if err != nil {
		return nil, fmt.Errorf("postgres schema(%s): %w", table, err)
	}
	defer colRows.Close()

	schema := &adapters.TableSchema{Name: name}
	for colRows.Next() {
		var (
			name      string
			dataType  string
			nullable  string
			dfltVal   sql.NullString
			identity  bool
			generated bool
		)
		if err := colRows.Scan(&name, &dataType, &nullable, &dfltVal, &identity, &generated); err != nil {
			return nil, err
		}
		col := adapters.ColumnDef{
			Name:       name,
			Type:       dataType,
			Nullable:   nullable == "YES",
			PrimaryKey: pkCols[name],
			// An identity column, or a serial: a nextval() default on a
			// sequence the column owns. The sequence is the generator, so
			// its default isn't passed on (#194).
			Identity: identity,
		}
		if generated && dfltVal.Valid {
			// pg_attrdef holds a generated column's expression, not a
			// default (#305).
			col.Generated = dfltVal.String
		} else if dfltVal.Valid && !identity {
			col.DefaultValue = &dfltVal.String
			col.DefaultDialect = adapters.DialectPostgres
		}
		schema.Columns = append(schema.Columns, col)
	}
	if err := colRows.Err(); err != nil {
		return nil, err
	}

	indexes, err := getIndexes(ctx, db, schemaName, table)
	if err != nil {
		return nil, err
	}
	schema.Indexes = indexes

	fks, err := getForeignKeys(ctx, db, schemaName, table)
	if err != nil {
		return nil, err
	}
	schema.ForeignKeys = fks

	checks, err := getCheckConstraints(ctx, db, schemaName, table)
	if err != nil {
		return nil, err
	}
	schema.Checks = checks

	return schema, nil
}

// getIndexes returns non-primary-key indexes for a table using pg catalog tables.
// Columns is an index's plain key columns, in order; Definition (#311) is
// its pg_get_indexdef text from USING on, and Refs every column it reads
// (keys, expressions, INCLUDE, WHERE, from pg_depend), so an index on
// expressions only is reported too.
func getIndexes(ctx context.Context, db *sql.DB, schemaName, table string) ([]adapters.IndexDef, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT
		    i.relname AS index_name,
		    ix.indisunique AS is_unique,
		    COALESCE((SELECT string_agg(a.attname, ',' ORDER BY k.pos)
		      FROM generate_subscripts(ix.indkey, 1) AS k(pos)
		      JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ix.indkey[k.pos]
		      WHERE ix.indkey[k.pos] != 0 AND k.pos < ix.indnkeyatts), '') AS columns,
		    pg_get_indexdef(ix.indexrelid) AS def,
		    COALESCE((SELECT string_agg(DISTINCT a.attname, ',')
		      FROM pg_depend d
		      JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
		      WHERE d.classid = 'pg_class'::regclass AND d.objid = ix.indexrelid
		        AND d.refclassid = 'pg_class'::regclass AND d.refobjid = t.oid AND d.refobjsubid > 0), '') AS refs
		FROM pg_class t
		JOIN pg_index ix ON ix.indrelid = t.oid
		JOIN pg_class i ON i.oid = ix.indexrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE n.nspname = `+schemaExpr(2)+` AND t.relname = $1 AND t.relkind IN ('r', 'p')
		AND NOT ix.indisprimary
		ORDER BY i.relname`, table, schemaName)
	if err != nil {
		return nil, fmt.Errorf("postgres indexes(%s): %w", table, err)
	}
	defer rows.Close()

	var result []adapters.IndexDef
	for rows.Next() {
		var name, colCSV, def, refCSV string
		var unique bool
		if err := rows.Scan(&name, &unique, &colCSV, &def, &refCSV); err != nil {
			return nil, err
		}
		ix := adapters.IndexDef{Name: name, Unique: unique, Definition: indexTail(def)}
		if colCSV != "" {
			ix.Columns = strings.Split(colCSV, ",")
		}
		if refCSV != "" {
			ix.Refs = strings.Split(refCSV, ",")
		}
		if len(ix.Columns) == 0 && ix.Definition == "" {
			continue // nothing a target could build
		}
		result = append(result, ix)
	}
	return result, rows.Err()
}

// indexTail returns pg_get_indexdef's text from " USING " on: what follows
// "CREATE [UNIQUE] INDEX name ON [ONLY] table". Empty if it isn't there.
func indexTail(def string) string {
	if i := strings.Index(def, " USING "); i >= 0 {
		return def[i+1:]
	}
	return ""
}

// getForeignKeys returns foreign key constraints for a table. A referenced
// table outside the connection's own schema is named "schema.table".
// Read from pg_constraint (#318): information_schema joins constraints by
// name, and PostgreSQL gives a partitioned table's foreign key the same
// name on each of its partitions, so the columns came back once per
// partition. Clones PostgreSQL makes for partitions (conparentid set; read
// through to_jsonb, for servers without the column) are left out.
func getForeignKeys(ctx context.Context, db *sql.DB, schemaName, table string) ([]adapters.ForeignKey, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT
		    c.conname,
		    a.attname,
		    CASE WHEN rn.nspname = current_schema() THEN rt.relname
		         ELSE rn.nspname || '.' || rt.relname END AS ref_table,
		    ra.attname,
		    CASE c.confupdtype WHEN 'c' THEN 'CASCADE' WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT'
		         WHEN 'r' THEN 'RESTRICT' ELSE 'NO ACTION' END,
		    CASE c.confdeltype WHEN 'c' THEN 'CASCADE' WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT'
		         WHEN 'r' THEN 'RESTRICT' ELSE 'NO ACTION' END
		FROM pg_constraint c
		JOIN pg_class t ON t.oid = c.conrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		JOIN pg_class rt ON rt.oid = c.confrelid
		JOIN pg_namespace rn ON rn.oid = rt.relnamespace
		CROSS JOIN LATERAL unnest(c.conkey, c.confkey) WITH ORDINALITY AS k(col, refcol, pos)
		JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.col
		JOIN pg_attribute ra ON ra.attrelid = c.confrelid AND ra.attnum = k.refcol
		WHERE c.contype = 'f' AND n.nspname = `+schemaExpr(2)+` AND t.relname = $1
		  AND COALESCE((to_jsonb(c) ->> 'conparentid')::oid, 0) = 0
		ORDER BY c.conname, k.pos`, table, schemaName)
	if err != nil {
		return nil, fmt.Errorf("postgres foreign keys(%s): %w", table, err)
	}
	defer rows.Close()

	var nameOrder []string
	fkMap := make(map[string]*adapters.ForeignKey)
	for rows.Next() {
		var name, col, refTable, refCol, updateRule, deleteRule string
		if err := rows.Scan(&name, &col, &refTable, &refCol, &updateRule, &deleteRule); err != nil {
			return nil, err
		}
		if _, ok := fkMap[name]; !ok {
			nameOrder = append(nameOrder, name)
			fkMap[name] = &adapters.ForeignKey{
				Name:     name,
				RefTable: refTable,
				OnUpdate: updateRule,
				OnDelete: deleteRule,
			}
		}
		fkMap[name].Columns = append(fkMap[name].Columns, col)
		fkMap[name].RefColumns = append(fkMap[name].RefColumns, refCol)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	result := make([]adapters.ForeignKey, 0, len(nameOrder))
	for _, n := range nameOrder {
		result = append(result, *fkMap[n])
	}
	return result, nil
}

// getCheckConstraints returns user-defined CHECK constraints for a table.
// Implicit NOT NULL checks generated by PostgreSQL are excluded.
func getCheckConstraints(ctx context.Context, db *sql.DB, schemaName, table string) ([]adapters.CheckConstraint, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT cc.constraint_name, cc.check_clause
		FROM information_schema.check_constraints cc
		JOIN information_schema.table_constraints tc
		    ON tc.constraint_name = cc.constraint_name
		   AND tc.constraint_schema = cc.constraint_schema
		WHERE tc.table_schema = `+schemaExpr(2)+` AND tc.table_name = $1
		AND tc.constraint_type = 'CHECK'
		AND cc.check_clause NOT LIKE '% IS NOT NULL'
		ORDER BY cc.constraint_name`, table, schemaName)
	if err != nil {
		return nil, fmt.Errorf("postgres check constraints(%s): %w", table, err)
	}
	defer rows.Close()

	var result []adapters.CheckConstraint
	for rows.Next() {
		var name, expr string
		if err := rows.Scan(&name, &expr); err != nil {
			return nil, err
		}
		result = append(result, adapters.CheckConstraint{Name: name, Expression: expr})
	}
	return result, rows.Err()
}

// pkColumns returns the primary key column names for a table.
func pkColumns(schema *adapters.TableSchema) []string {
	var pks []string
	for _, c := range schema.Columns {
		if c.PrimaryKey {
			pks = append(pks, c.Name)
		}
	}
	return pks
}

// unsignedToPostgres maps a MySQL/MariaDB unsigned integer type (with or
// without a display width or ZEROFILL) to the next wider PostgreSQL type,
// which holds every value of it: a signed type of the same width holds only
// the lower half (#249). Other unsigned types map as their signed type. tinyint(1) unsigned stays boolean, like
// tinyint(1).
func unsignedToPostgres(lower string) (string, bool) {
	base, ok := strings.CutSuffix(strings.TrimSuffix(lower, " zerofill"), " unsigned")
	if !ok {
		return "", false
	}
	if base == "tinyint(1)" {
		return "boolean", true
	}
	name := base
	if i := strings.IndexByte(name, '('); i >= 0 {
		name = name[:i]
	}
	switch name {
	case "tinyint":
		return "smallint", true
	case "smallint", "mediumint":
		return "integer", true
	case "int", "integer":
		return "bigint", true
	case "bigint":
		return "numeric(20)", true
	}
	// decimal, float, double: unsigned only forbids negatives (deprecated
	// since MySQL 8.0.17), the signed type holds every value.
	return mapTypeToPostgres(base), true
}

// mapTypeToPostgres converts a source database type (e.g. MySQL) to its
// PostgreSQL equivalent. If the type is already valid PostgreSQL or unknown,
// it is returned unchanged.
func mapTypeToPostgres(srcType string) string {
	// Normalize for comparison
	lower := strings.ToLower(strings.TrimSpace(srcType))

	if t, ok := unsignedToPostgres(lower); ok {
		return t
	}

	// Direct mappings for MySQL types
	switch lower {
	case "datetime":
		return "timestamp"
	case "tinyint(1)":
		return "boolean"
	case "tinyint":
		return "smallint"
	case "mediumint":
		return "integer"
	case "int":
		return "integer"
	case "double":
		return "double precision"
	case "float":
		return "real"
	case "longtext", "mediumtext", "tinytext":
		return "text"
	case "longblob", "mediumblob", "tinyblob", "blob":
		return "bytea"
	case "json":
		return "jsonb"
	case "year":
		return "smallint"
	case "bit(1)":
		return "boolean"
	case "inet4", "inet6": // MariaDB's (#100)
		return "inet"
	}

	// Pattern-based mappings
	// int(n) → integer (MySQL display width is not relevant in PG)
	if strings.HasPrefix(lower, "int(") {
		return "integer"
	}
	// bigint(n) → bigint
	if strings.HasPrefix(lower, "bigint(") {
		return "bigint"
	}
	// smallint(n) → smallint
	if strings.HasPrefix(lower, "smallint(") {
		return "smallint"
	}
	// datetime(p) → timestamp(p): fractional-second precision, which MySQL
	// reports on any DATETIME declared with it.
	if rest, ok := strings.CutPrefix(lower, "datetime("); ok {
		return "timestamp(" + rest
	}
	// year(4) → smallint: MariaDB (and MySQL 5.7) report YEAR with its
	// display width (#100).
	if strings.HasPrefix(lower, "year(") {
		return "smallint"
	}
	// tinyint(n) where n != 1 → smallint
	if strings.HasPrefix(lower, "tinyint(") {
		return "smallint"
	}
	// mediumint(n) → integer
	if strings.HasPrefix(lower, "mediumint(") {
		return "integer"
	}
	// double(m,d) → double precision
	if strings.HasPrefix(lower, "double(") {
		return "double precision"
	}
	// float(m,d) → real
	if strings.HasPrefix(lower, "float(") {
		return "real"
	}
	// bit(n) where n > 1 → bit(n) (same in PG)
	if strings.HasPrefix(lower, "bit(") {
		return srcType // PostgreSQL supports bit(n)
	}
	// enum(...) → text (PostgreSQL enums require explicit CREATE TYPE)
	if strings.HasPrefix(lower, "enum(") {
		return "text"
	}
	// set(...) → text (no direct equivalent)
	if strings.HasPrefix(lower, "set(") {
		return "text"
	}
	// varbinary(n) → bytea
	if strings.HasPrefix(lower, "varbinary(") {
		return "bytea"
	}
	// binary(n) → bytea
	if strings.HasPrefix(lower, "binary(") {
		return "bytea"
	}

	// Type is already PostgreSQL compatible or unknown — pass through
	return srcType
}

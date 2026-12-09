package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Inventory implements adapters.InventoryLister.
func (s *Source) Inventory(ctx context.Context) (*adapters.Inventory, error) {
	return inventory(ctx, s.db, s.config.Schema == "")
}

// Inventory implements adapters.InventoryLister.
func (t *Target) Inventory(ctx context.Context) (*adapters.Inventory, error) {
	return inventory(ctx, t.db, t.config.Schema == "")
}

// inventory counts the objects of the schemas listTables lists, named as
// it names tables: bare in the connection's own schema, "schema.name" in
// another. Objects an extension owns (pgcrypto's functions, PostGIS's
// types) and XferDB's own (xferdb_cdc, the YugabyteDB heartbeat table) are
// left out.
func inventory(ctx context.Context, db *sql.DB, all bool) (*adapters.Inventory, error) {
	inScope := "n.nspname = current_schema()"
	if all {
		inScope = `n.nspname NOT IN ('pg_catalog', 'information_schema', '` + changeStateSchema + `')
			AND n.nspname NOT LIKE 'pg\_%' AND ` + notPlatform("n.nspname")
	}
	// name qualifies col the way listTables names a table.
	name := func(col string) string {
		return "CASE WHEN n.nspname = current_schema() THEN " + col + " ELSE n.nspname || '.' || " + col + " END"
	}
	notExtension := func(oid, catalog string) string {
		return "NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = '" + catalog + "'::regclass AND d.objid = " + oid + " AND d.deptype = 'e')"
	}
	notHeartbeat := "NOT (n.nspname = current_schema() AND c.relname = '" + heartbeatTable + "')"
	tables := "c.relkind IN ('r', 'p') AND NOT c.relispartition AND " + notHeartbeat
	// onTable names an object of a table "table.object".
	onTable := func(obj string) string { return name("c.relname") + " || '.' || " + obj }

	queries := []struct{ kind, q string }{
		{adapters.KindSchema, `SELECT n.nspname FROM pg_namespace n WHERE ` + inScope + ` AND ` + notExtension("n.oid", "pg_namespace")},
		{adapters.KindTable, `SELECT ` + name("c.relname") + ` FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE ` + inScope + ` AND ` + tables},
		{adapters.KindView, `SELECT ` + name("c.relname") + ` FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE ` + inScope + ` AND c.relkind = 'v' AND ` + notExtension("c.oid", "pg_class")},
		{adapters.KindMaterializedView, `SELECT ` + name("c.relname") + ` FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE ` + inScope + ` AND c.relkind = 'm' AND ` + notExtension("c.oid", "pg_class")},
		{adapters.KindSequence, `SELECT ` + name("c.relname") + ` FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE ` + inScope + ` AND c.relkind = 'S' AND ` + notExtension("c.oid", "pg_class")},
		// A primary key is named by its table: "orders_pkey" here is
		// PRIMARY on MySQL.
		{adapters.KindPrimaryKey, `SELECT ` + name("c.relname") + ` FROM pg_constraint k
			JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE ` + inScope + ` AND ` + tables + ` AND k.contype = 'p'`},
		{adapters.KindIndex, `SELECT ` + onTable("i.relname") + ` FROM pg_index x
			JOIN pg_class i ON i.oid = x.indexrelid
			JOIN pg_class c ON c.oid = x.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE ` + inScope + ` AND (` + tables + ` OR c.relkind = 'm') AND NOT x.indisprimary`},
		{adapters.KindForeignKey, `SELECT ` + onTable("k.conname") + ` FROM pg_constraint k
			JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE ` + inScope + ` AND ` + tables + ` AND k.contype = 'f'`},
		{adapters.KindCheck, `SELECT ` + onTable("k.conname") + ` FROM pg_constraint k
			JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE ` + inScope + ` AND ` + tables + ` AND k.contype = 'c'`},
		{adapters.KindTrigger, `SELECT ` + onTable("g.tgname") + ` FROM pg_trigger g
			JOIN pg_class c ON c.oid = g.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE ` + inScope + ` AND NOT g.tgisinternal AND ` + notExtension("g.oid", "pg_trigger")},
		{adapters.KindFunction, `SELECT ` + name("p.proname") + ` FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
			WHERE ` + inScope + ` AND p.prokind IN ('f', 'a', 'w') AND ` + notExtension("p.oid", "pg_proc")},
		{adapters.KindProcedure, `SELECT ` + name("p.proname") + ` FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
			WHERE ` + inScope + ` AND p.prokind = 'p' AND ` + notExtension("p.oid", "pg_proc")},
		// Enums, domains, ranges and stand-alone composite types; a table's
		// own row type and array types are left out.
		{adapters.KindType, `SELECT ` + name("t.typname") + ` FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
			LEFT JOIN pg_class c ON c.oid = t.typrelid
			WHERE ` + inScope + ` AND (t.typtype IN ('e', 'd', 'r', 'm') OR (t.typtype = 'c' AND c.relkind = 'c'))
			  AND ` + notExtension("t.oid", "pg_type")},
		// Extensions belong to the database, not a schema; plpgsql is
		// always there.
		{adapters.KindExtension, `SELECT extname FROM pg_extension WHERE extname <> 'plpgsql'`},
	}
	inv := &adapters.Inventory{}
	for _, q := range queries {
		names, err := queryNames(ctx, db, q.q)
		if err != nil {
			return nil, fmt.Errorf("postgres inventory (%s): %w", q.kind, err)
		}
		inv.Add(q.kind, names...)
	}
	inv.Sort()
	return inv, nil
}

func queryNames(ctx context.Context, db *sql.DB, q string, args ...any) ([]string, error) {
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

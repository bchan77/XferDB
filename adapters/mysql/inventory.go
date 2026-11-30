package mysql

import (
	"context"
	"database/sql"
	"fmt"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Inventory implements adapters.InventoryLister.
func (s *Source) Inventory(ctx context.Context) (*adapters.Inventory, error) {
	return inventory(ctx, s.db)
}

// Inventory implements adapters.InventoryLister.
func (t *Target) Inventory(ctx context.Context) (*adapters.Inventory, error) {
	return inventory(ctx, t.db)
}

// inventory counts the objects of the connection's database. A primary key
// is named by its table (MySQL calls every one PRIMARY); XferDB's own
// change-state table is left out.
func inventory(ctx context.Context, db *sql.DB) (*adapters.Inventory, error) {
	notOwn := "table_name <> '" + changeStateTable + "'"
	queries := []struct{ kind, q string }{
		{adapters.KindTable, `SELECT table_name FROM information_schema.tables
			WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE' AND ` + notOwn},
		{adapters.KindView, `SELECT table_name FROM information_schema.tables
			WHERE table_schema = DATABASE() AND table_type = 'VIEW'`},
		{adapters.KindPrimaryKey, `SELECT table_name FROM information_schema.table_constraints
			WHERE table_schema = DATABASE() AND constraint_type = 'PRIMARY KEY' AND ` + notOwn},
		{adapters.KindIndex, `SELECT DISTINCT CONCAT(table_name, '.', index_name) FROM information_schema.statistics
			WHERE table_schema = DATABASE() AND index_name <> 'PRIMARY' AND ` + notOwn},
		{adapters.KindForeignKey, `SELECT CONCAT(table_name, '.', constraint_name) FROM information_schema.table_constraints
			WHERE table_schema = DATABASE() AND constraint_type = 'FOREIGN KEY'`},
		{adapters.KindCheck, `SELECT CONCAT(table_name, '.', constraint_name) FROM information_schema.table_constraints
			WHERE table_schema = DATABASE() AND constraint_type = 'CHECK'`},
		{adapters.KindTrigger, `SELECT CONCAT(event_object_table, '.', trigger_name) FROM information_schema.triggers
			WHERE trigger_schema = DATABASE()`},
		{adapters.KindFunction, `SELECT routine_name FROM information_schema.routines
			WHERE routine_schema = DATABASE() AND routine_type = 'FUNCTION'`},
		{adapters.KindProcedure, `SELECT routine_name FROM information_schema.routines
			WHERE routine_schema = DATABASE() AND routine_type = 'PROCEDURE'`},
		{adapters.KindEvent, `SELECT event_name FROM information_schema.events
			WHERE event_schema = DATABASE()`},
	}
	inv := &adapters.Inventory{}
	for _, q := range queries {
		names, err := queryNames(ctx, db, q.q)
		if err != nil {
			return nil, fmt.Errorf("mysql inventory (%s): %w", q.kind, err)
		}
		inv.Add(q.kind, names...)
	}
	inv.Sort()
	return inv, nil
}

func queryNames(ctx context.Context, db *sql.DB, q string) ([]string, error) {
	rows, err := db.QueryContext(ctx, q)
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

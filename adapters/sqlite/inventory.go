package sqlite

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

// inventory counts the database's tables, views and triggers, and, from
// each table's schema as the source reads it, its primary key, indexes and
// foreign keys (named fk_<table>_<n>, as getSchema names them). CHECK
// constraints live only in the CREATE TABLE text, so they aren't counted.
func inventory(ctx context.Context, db *sql.DB) (*adapters.Inventory, error) {
	tables, err := listTables(ctx, db)
	if err != nil {
		return nil, err
	}
	inv := &adapters.Inventory{}
	inv.Add(adapters.KindTable)
	inv.Add(adapters.KindPrimaryKey)
	inv.Add(adapters.KindIndex)
	inv.Add(adapters.KindForeignKey)
	for _, table := range tables {
		if table == changeStateTable {
			continue
		}
		schema, err := getSchema(ctx, db, table)
		if err != nil {
			return nil, fmt.Errorf("sqlite inventory (%s): %w", table, err)
		}
		inv.Add(adapters.KindTable, table)
		for _, c := range schema.Columns {
			if c.PrimaryKey {
				inv.Add(adapters.KindPrimaryKey, table)
				break
			}
		}
		for _, ix := range schema.Indexes {
			inv.Add(adapters.KindIndex, table+"."+ix.Name)
		}
		for _, fk := range schema.ForeignKeys {
			inv.Add(adapters.KindForeignKey, table+"."+fk.Name)
		}
	}
	for _, q := range []struct{ kind, q string }{
		{adapters.KindView, `SELECT name FROM sqlite_master WHERE type = 'view'`},
		{adapters.KindTrigger, `SELECT tbl_name || '.' || name FROM sqlite_master WHERE type = 'trigger'`},
	} {
		rows, err := db.QueryContext(ctx, q.q)
		if err != nil {
			return nil, fmt.Errorf("sqlite inventory (%s): %w", q.kind, err)
		}
		inv.Add(q.kind)
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return nil, err
			}
			inv.Add(q.kind, name)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	inv.Sort()
	return inv, nil
}

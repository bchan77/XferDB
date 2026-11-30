package oracle

import (
	"context"
	"fmt"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Inventory implements adapters.InventoryLister for the schema read
// (s.owner). Names are folded as the source reports them (foldName), so
// they match what reaches the target; an object of a table the source
// doesn't list (a materialized view log, a recycle bin table) is left out,
// as are identity columns' ISEQ$$ sequences and LOB indexes.
func (s *Source) Inventory(ctx context.Context) (*adapters.Inventory, error) {
	tables, err := s.refreshTables(ctx)
	if err != nil {
		return nil, err
	}
	inv := &adapters.Inventory{}
	inv.Add(adapters.KindTable, tables...)
	reported := make(map[string]string, len(tables)) // Oracle name -> reported
	s.mu.Lock()
	for r, o := range s.tables {
		reported[o] = r
	}
	s.mu.Unlock()

	// Objects of a table: (table_name, object_name) rows.
	onTable := []struct{ kind, q string }{
		{adapters.KindPrimaryKey, `SELECT table_name, table_name FROM all_constraints
			WHERE owner = :1 AND constraint_type = 'P'`},
		{adapters.KindIndex, `SELECT i.table_name, i.index_name FROM all_indexes i
			WHERE i.table_owner = :1 AND i.index_type <> 'LOB'
			  AND NOT EXISTS (SELECT 1 FROM all_constraints c
			    WHERE c.owner = i.table_owner AND c.table_name = i.table_name AND c.constraint_type = 'P'
			      AND c.index_owner = i.owner AND c.index_name = i.index_name)`},
		{adapters.KindForeignKey, `SELECT table_name, constraint_name FROM all_constraints
			WHERE owner = :1 AND constraint_type = 'R'`},
		// NOT NULL columns are CHECK constraints in Oracle's catalog.
		{adapters.KindCheck, `SELECT table_name, constraint_name FROM all_constraints
			WHERE owner = :1 AND constraint_type = 'C' AND search_condition_vc NOT LIKE '% IS NOT NULL'`},
		{adapters.KindTrigger, `SELECT table_name, trigger_name FROM all_triggers
			WHERE owner = :1 AND table_name IS NOT NULL AND base_object_type = 'TABLE'`},
	}
	for _, q := range onTable {
		inv.Add(q.kind)
		rows, err := s.db.QueryContext(ctx, q.q, s.owner)
		if err != nil {
			return nil, fmt.Errorf("oracle inventory (%s): %w", q.kind, err)
		}
		for rows.Next() {
			var otable, name string
			if err := rows.Scan(&otable, &name); err != nil {
				rows.Close()
				return nil, err
			}
			table, ok := reported[otable]
			if !ok {
				continue
			}
			if q.kind == adapters.KindPrimaryKey {
				inv.Add(q.kind, table)
			} else {
				inv.Add(q.kind, table+"."+foldName(name))
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}

	// Objects of the schema.
	byType := []struct{ kind, q string }{
		{adapters.KindView, `SELECT view_name FROM all_views WHERE owner = :1`},
		{adapters.KindMaterializedView, `SELECT mview_name FROM all_mviews WHERE owner = :1`},
		{adapters.KindSequence, `SELECT sequence_name FROM all_sequences
			WHERE sequence_owner = :1 AND sequence_name NOT LIKE 'ISEQ$$%'`},
		{adapters.KindTrigger, `SELECT trigger_name FROM all_triggers
			WHERE owner = :1 AND (table_name IS NULL OR base_object_type <> 'TABLE')`},
		{adapters.KindFunction, `SELECT object_name FROM all_objects WHERE owner = :1 AND object_type = 'FUNCTION'`},
		{adapters.KindProcedure, `SELECT object_name FROM all_objects WHERE owner = :1 AND object_type = 'PROCEDURE'`},
		{adapters.KindPackage, `SELECT object_name FROM all_objects WHERE owner = :1 AND object_type = 'PACKAGE'`},
		{adapters.KindType, `SELECT object_name FROM all_objects WHERE owner = :1 AND object_type = 'TYPE'
			AND object_name NOT LIKE 'SYS_PLSQL_%'`},
		{adapters.KindSynonym, `SELECT synonym_name FROM all_synonyms WHERE owner = :1`},
	}
	for _, q := range byType {
		inv.Add(q.kind)
		rows, err := s.db.QueryContext(ctx, q.q, s.owner)
		if err != nil {
			return nil, fmt.Errorf("oracle inventory (%s): %w", q.kind, err)
		}
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return nil, err
			}
			inv.Add(q.kind, foldName(name))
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

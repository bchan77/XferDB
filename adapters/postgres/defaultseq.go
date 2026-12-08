package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Sequences named by column defaults (#301): see adapters/sequences.go.

// DescribeSequences implements adapters.SequenceDescriber. Each ref is
// resolved as the default resolves it (to_regclass, the session's
// search_path); one that doesn't exist is skipped.
func (s *Source) DescribeSequences(ctx context.Context, refs []string) ([]adapters.SequenceDef, error) {
	var out []adapters.SequenceDef
	for _, ref := range refs {
		var d adapters.SequenceDef
		var schema, name string
		err := s.db.QueryRowContext(ctx, `
			SELECT n.nspname, c.relname,
			       format_type(q.seqtypid, NULL), q.seqstart, q.seqincrement,
			       q.seqmin, q.seqmax, q.seqcache, q.seqcycle
			FROM pg_catalog.pg_sequence q
			JOIN pg_catalog.pg_class c ON c.oid = q.seqrelid
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE q.seqrelid = to_regclass($1)`, ref).Scan(
			&schema, &name, &d.Type, &d.Start, &d.Increment, &d.Min, &d.Max, &d.Cache, &d.Cycle)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return out, fmt.Errorf("describe sequence %s: %w", ref, err)
		}
		var own bool
		if err := s.db.QueryRowContext(ctx, `SELECT $1 = current_schema()`, schema).Scan(&own); err != nil {
			return out, fmt.Errorf("describe sequence %s: %w", ref, err)
		}
		d.Name = name
		if !own {
			d.Name = schema + "." + name
		}
		// Read from the sequence itself: pg_sequences.last_value is always
		// NULL on YugabyteDB. Best effort: without SELECT on it, the target
		// keeps its start value.
		var last int64
		var called bool
		if err := s.db.QueryRowContext(ctx,
			fmt.Sprintf(`SELECT last_value, is_called FROM %s.%s`, quote(schema), quote(name))).Scan(&last, &called); err == nil && called {
			d.Last = &last
		}
		out = append(out, d)
	}
	return out, nil
}

// CreateSequences implements adapters.SequenceCreator: each sequence is
// made, with its schema, unless the target already has it.
func (t *Target) CreateSequences(ctx context.Context, defs []adapters.SequenceDef) error {
	for _, d := range defs {
		if s, _ := splitName(d.Name); s != "" || t.config.Schema != "" {
			if s == "" {
				s = t.config.Schema
			}
			if _, err := t.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+quote(s)); err != nil {
				return fmt.Errorf("create schema %s: %w", s, err)
			}
		}
		cycle := "NO CYCLE"
		if d.Cycle {
			cycle = "CYCLE"
		}
		typ := "bigint"
		switch d.Type {
		case "smallint", "integer":
			typ = d.Type
		}
		q := fmt.Sprintf(`CREATE SEQUENCE IF NOT EXISTS %s AS %s INCREMENT BY %d MINVALUE %d MAXVALUE %d START WITH %d CACHE %d %s`,
			qualify(d.Name), typ, d.Increment, d.Min, d.Max, d.Start, max(d.Cache, 1), cycle)
		if _, err := t.db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("create sequence %s: %w", d.Name, err)
		}
	}
	return nil
}

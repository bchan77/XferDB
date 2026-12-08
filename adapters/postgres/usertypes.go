package postgres

import (
	"context"
	"fmt"
	"strings"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// User-defined types (#304): see adapters/usertypes.go.

type pgType struct {
	oid     uint32
	schema  string
	name    string
	kind    string // typtype: d domain, e enum, c composite, r range, m multirange
	deps    []uint32
	builtin bool // pg_catalog, information_schema, or made by an extension
}

// UserTypes implements adapters.UserTypeSource.
func (s *Source) UserTypes(ctx context.Context, tables []string) ([]adapters.UserType, error) {
	var queue []uint32
	for _, table := range tables {
		schemaName, name := splitName(table)
		rows, err := s.db.QueryContext(ctx, `
			SELECT a.atttypid FROM pg_catalog.pg_attribute a
			WHERE a.attrelid = format('%I.%I', `+schemaExpr(2)+`, $1::text)::regclass
			  AND a.attnum > 0 AND NOT a.attisdropped`, name, schemaName)
		if err != nil {
			return nil, fmt.Errorf("column types of %s: %w", table, err)
		}
		for rows.Next() {
			var oid uint32
			if err := rows.Scan(&oid); err != nil {
				rows.Close()
				return nil, err
			}
			queue = append(queue, oid)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}

	types := map[uint32]*pgType{}
	var order []uint32 // first seen, for a stable result
	for len(queue) > 0 {
		oid := queue[0]
		queue = queue[1:]
		if _, ok := types[oid]; ok {
			continue
		}
		t, err := s.describeType(ctx, oid)
		if err != nil {
			return nil, err
		}
		types[oid] = t
		order = append(order, oid)
		queue = append(queue, t.deps...)
	}

	// Dependencies first: depth-first, emitting a type after its deps.
	var out []adapters.UserType
	done := map[uint32]bool{}
	var visit func(oid uint32) error
	visit = func(oid uint32) error {
		if done[oid] {
			return nil
		}
		done[oid] = true
		t := types[oid]
		for _, d := range t.deps {
			if err := visit(d); err != nil {
				return err
			}
		}
		if t.builtin || t.kind == "" || t.kind == "m" {
			return nil // arrays, built-ins, and multiranges (made with their range)
		}
		create, err := s.createTypeSQL(ctx, t)
		if err != nil {
			return err
		}
		out = append(out, adapters.UserType{Schema: t.schema, Name: typeName(t), Create: create})
		return nil
	}
	for _, oid := range order {
		if err := visit(oid); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// typeName is t's SQL name: bare in the source's own schema, as
// format_type() writes its columns' types, else schema-qualified.
func typeName(t *pgType) string {
	if t.schema == "" {
		return quote(t.name)
	}
	return quote(t.schema) + "." + quote(t.name)
}

// describeType reads one type and the types it depends on. An array (or a
// built-in, or an extension's type) is kept only for its dependencies.
func (s *Source) describeType(ctx context.Context, oid uint32) (*pgType, error) {
	t := &pgType{oid: oid}
	var nsp string
	var own, ext bool
	var elem, base, rel, sub, rangeOf uint32
	var category string
	err := s.db.QueryRowContext(ctx, `
		SELECT n.nspname, n.nspname = current_schema(), t.typname, t.typtype::text, t.typcategory::text,
		       t.typelem, t.typbasetype, t.typrelid,
		       COALESCE((SELECT r.rngsubtype FROM pg_catalog.pg_range r WHERE r.rngtypid = t.oid), 0),
		       EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
		               WHERE d.classid = 'pg_catalog.pg_type'::regclass AND d.objid = t.oid AND d.deptype = 'e')
		FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
		WHERE t.oid = $1`, oid).Scan(&nsp, &own, &t.name, &t.kind, &category, &elem, &base, &rel, &sub, &ext)
	if err != nil {
		return nil, fmt.Errorf("type %d: %w", oid, err)
	}
	if !own {
		t.schema = nsp
	}
	t.builtin = nsp == "pg_catalog" || nsp == "information_schema" || ext
	if t.builtin {
		return t, nil
	}
	if category == "A" && elem != 0 {
		t.kind, t.deps = "", []uint32{elem} // an array: its element type
		return t, nil
	}
	switch t.kind {
	case "d":
		t.deps = []uint32{base}
	case "r":
		t.deps = []uint32{sub}
	case "m":
		// A multirange is made with its range (PostgreSQL 14+).
		if err := s.db.QueryRowContext(ctx, `SELECT rngtypid FROM pg_catalog.pg_range WHERE rngmultitypid = $1`, oid).Scan(&rangeOf); err != nil {
			return nil, fmt.Errorf("range of multirange %s: %w", t.name, err)
		}
		t.deps = []uint32{rangeOf}
	case "c":
		var relkind string
		if err := s.db.QueryRowContext(ctx, `SELECT relkind::text FROM pg_catalog.pg_class WHERE oid = $1`, rel).Scan(&relkind); err != nil {
			return nil, fmt.Errorf("composite %s: %w", t.name, err)
		}
		if relkind != "c" {
			t.kind = "" // a table's row type: made with the table
			return t, nil
		}
		rows, err := s.db.QueryContext(ctx, `SELECT atttypid FROM pg_catalog.pg_attribute WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped ORDER BY attnum`, rel)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var a uint32
			if err := rows.Scan(&a); err != nil {
				return nil, err
			}
			t.deps = append(t.deps, a)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	case "e":
	default:
		// A base or pseudo type outside pg_catalog: made by a C function
		// this can't copy; left to fail as before.
		t.kind = ""
	}
	return t, nil
}

func (s *Source) createTypeSQL(ctx context.Context, t *pgType) (string, error) {
	name := typeName(t)
	switch t.kind {
	case "e":
		rows, err := s.db.QueryContext(ctx, `SELECT enumlabel FROM pg_catalog.pg_enum WHERE enumtypid = $1 ORDER BY enumsortorder`, t.oid)
		if err != nil {
			return "", fmt.Errorf("enum %s: %w", name, err)
		}
		defer rows.Close()
		var labels []string
		for rows.Next() {
			var l string
			if err := rows.Scan(&l); err != nil {
				return "", err
			}
			labels = append(labels, literal(l))
		}
		if err := rows.Err(); err != nil {
			return "", err
		}
		return fmt.Sprintf("CREATE TYPE %s AS ENUM (%s)", name, strings.Join(labels, ", ")), nil

	case "d":
		var base string
		var notNull bool
		var def *string
		if err := s.db.QueryRowContext(ctx, `
			SELECT pg_catalog.format_type(typbasetype, typtypmod), typnotnull, pg_catalog.pg_get_expr(typdefaultbin, 0)
			FROM pg_catalog.pg_type WHERE oid = $1`, t.oid).Scan(&base, &notNull, &def); err != nil {
			return "", fmt.Errorf("domain %s: %w", name, err)
		}
		q := fmt.Sprintf("CREATE DOMAIN %s AS %s", name, base)
		if def != nil {
			q += " DEFAULT " + *def
		}
		if notNull {
			q += " NOT NULL"
		}
		rows, err := s.db.QueryContext(ctx, `
			SELECT conname, pg_catalog.pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
			WHERE contypid = $1 AND contype = 'c' ORDER BY conname`, t.oid)
		if err != nil {
			return "", fmt.Errorf("domain %s checks: %w", name, err)
		}
		defer rows.Close()
		for rows.Next() {
			var cn, def string
			if err := rows.Scan(&cn, &def); err != nil {
				return "", err
			}
			q += fmt.Sprintf(" CONSTRAINT %s %s", quote(cn), def)
		}
		return q, rows.Err()

	case "c":
		rows, err := s.db.QueryContext(ctx, `
			SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod)
			FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.typrelid = a.attrelid
			WHERE t.oid = $1 AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum`, t.oid)
		if err != nil {
			return "", fmt.Errorf("composite %s: %w", name, err)
		}
		defer rows.Close()
		var attrs []string
		for rows.Next() {
			var an, at string
			if err := rows.Scan(&an, &at); err != nil {
				return "", err
			}
			attrs = append(attrs, quote(an)+" "+at)
		}
		if err := rows.Err(); err != nil {
			return "", err
		}
		return fmt.Sprintf("CREATE TYPE %s AS (%s)", name, strings.Join(attrs, ", ")), nil

	case "r":
		var sub string
		if err := s.db.QueryRowContext(ctx, `
			SELECT pg_catalog.format_type(rngsubtype, NULL) FROM pg_catalog.pg_range WHERE rngtypid = $1`, t.oid).Scan(&sub); err != nil {
			return "", fmt.Errorf("range %s: %w", name, err)
		}
		return fmt.Sprintf("CREATE TYPE %s AS RANGE (SUBTYPE = %s)", name, sub), nil
	}
	return "", fmt.Errorf("type %s: unsupported kind %q", name, t.kind)
}

// CreateUserTypes implements adapters.UserTypeCreator.
func (t *Target) CreateUserTypes(ctx context.Context, types []adapters.UserType) error {
	for _, ut := range types {
		var exists bool
		if err := t.db.QueryRowContext(ctx, `SELECT to_regtype($1) IS NOT NULL`, ut.Name).Scan(&exists); err != nil {
			return fmt.Errorf("look up type %s: %w", ut.Name, err)
		}
		if exists {
			continue
		}
		schema := ut.Schema
		if schema == "" {
			schema = t.config.Schema
		}
		if schema != "" {
			if _, err := t.db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+quote(schema)); err != nil {
				return fmt.Errorf("create schema %s: %w", schema, err)
			}
		}
		if _, err := t.db.ExecContext(ctx, ut.Create); err != nil {
			return fmt.Errorf("create type %s: %w", ut.Name, err)
		}
	}
	return nil
}

// literal is s as a standard SQL string literal.
func literal(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

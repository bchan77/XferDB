package adapters

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Renaming (#106): TransferConfig.RenameTables gives a source table the
// name it gets on the target, and RenameColumns does the same for columns,
// per source table. The source is read under its own names; the target's
// tables, columns, indexes, foreign keys (both ends) and CHECK expressions
// are made under the new ones, and every batch's records are renamed before
// they are written. Checkpoints, progress and validation results keep the
// source's table names.

// ParseRenameTables reads "old=new" specs (the CLI's --rename-table).
func ParseRenameTables(specs []string) (map[string]string, error) {
	out := map[string]string{}
	for _, s := range specs {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		from, to, ok := strings.Cut(s, "=")
		from, to = strings.TrimSpace(from), strings.TrimSpace(to)
		if !ok || from == "" || to == "" {
			return nil, fmt.Errorf("rename table %q: want old=new", s)
		}
		out[from] = to
	}
	return out, nil
}

// ParseRenameColumns reads "table.column=new" specs (the CLI's
// --rename-column; "schema.table.column=new" works too, split at the last
// dot before the "=").
func ParseRenameColumns(specs []string) (map[string]map[string]string, error) {
	out := map[string]map[string]string{}
	for _, s := range specs {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		from, to, ok := strings.Cut(s, "=")
		from, to = strings.TrimSpace(from), strings.TrimSpace(to)
		i := strings.LastIndex(from, ".")
		if !ok || to == "" || i <= 0 || i == len(from)-1 {
			return nil, fmt.Errorf("rename column %q: want table.column=new", s)
		}
		if out[from[:i]] == nil {
			out[from[:i]] = map[string]string{}
		}
		out[from[:i]][from[i+1:]] = to
	}
	return out, nil
}

// Renames is a migration's renames, resolved against the schemas of its
// tables: keyed by the source's own table and column names. A nil *Renames
// renames nothing.
type Renames struct {
	tables  map[string]string            // source table -> target table
	columns map[string]map[string]string // source table -> source column -> target column
}

// NewRenames checks renames against the tables a migration copies (their
// schemas after excluded columns are dropped) and resolves them. It is an
// error for a rename to name a table or column not among them, to leave a
// name empty, or for two tables (or two columns of a table) to end up with
// the same target name. It returns nil when nothing is renamed.
func NewRenames(tables map[string]string, columns map[string]map[string]string, schemas []TableSchema) (*Renames, error) {
	if len(tables) == 0 && len(columns) == 0 {
		return nil, nil
	}
	byKey := make(map[string]*TableSchema, len(schemas))
	for i := range schemas {
		byKey[tableKey(schemas[i].Name)] = &schemas[i]
	}
	r := &Renames{tables: map[string]string{}, columns: map[string]map[string]string{}}
	for _, from := range keysOf(tables) {
		to := strings.TrimSpace(tables[from])
		s := byKey[tableKey(from)]
		switch {
		case s == nil:
			return nil, fmt.Errorf("rename table %s: not a table this migration copies", from)
		case to == "":
			return nil, fmt.Errorf("rename table %s: the new name is empty", from)
		}
		if to != s.Name {
			r.tables[s.Name] = to
		}
	}
	for _, t := range keysOf(columns) {
		s := byKey[tableKey(t)]
		if s == nil {
			return nil, fmt.Errorf("rename columns of %s: not a table this migration copies", t)
		}
		cols := columns[t]
		for _, from := range keysOf(cols) {
			to := strings.TrimSpace(cols[from])
			c := findColumn(*s, from)
			switch {
			case c == nil:
				return nil, fmt.Errorf("rename column %s.%s: no such column among those copied", s.Name, from)
			case to == "":
				return nil, fmt.Errorf("rename column %s.%s: the new name is empty", s.Name, from)
			}
			if to == c.Name {
				continue
			}
			if r.columns[s.Name] == nil {
				r.columns[s.Name] = map[string]string{}
			}
			r.columns[s.Name][c.Name] = to
		}
	}
	// Target names must stay distinct: two tables (or columns) landing on
	// one name would write into each other.
	seen := map[string]string{}
	for _, s := range schemas {
		to := r.Table(s.Name)
		if other, ok := seen[strings.ToLower(to)]; ok {
			return nil, fmt.Errorf("rename tables: %s and %s would both be %s on the target", other, s.Name, to)
		}
		seen[strings.ToLower(to)] = s.Name
		cols := map[string]string{}
		for _, c := range s.Columns {
			to := r.Column(s.Name, c.Name)
			if other, ok := cols[strings.ToLower(to)]; ok {
				return nil, fmt.Errorf("rename columns of %s: %s and %s would both be %s on the target", s.Name, other, c.Name, to)
			}
			cols[strings.ToLower(to)] = c.Name
		}
	}
	if len(r.tables) == 0 && len(r.columns) == 0 {
		return nil, nil
	}
	return r, nil
}

func keysOf[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Table is source table t's name on the target.
func (r *Renames) Table(t string) string {
	if r != nil {
		if to, ok := r.tables[t]; ok {
			return to
		}
	}
	return t
}

// Column is column c of source table t's name on the target.
func (r *Renames) Column(t, c string) string {
	if r != nil {
		if to, ok := r.columns[t][c]; ok {
			return to
		}
	}
	return c
}

// Columns maps source table t's renamed columns to their target names (nil
// when none is renamed).
func (r *Renames) Columns(t string) map[string]string {
	if r == nil {
		return nil
	}
	return r.columns[t]
}

// Tables maps the renamed source tables to their target names.
func (r *Renames) Tables() map[string]string {
	if r == nil {
		return nil
	}
	return r.tables
}

// Schema returns source table s's schema as the target makes it: its name,
// columns, primary key, indexes and CHECK expressions renamed, and its
// foreign keys' columns, referenced tables and referenced columns too.
func (r *Renames) Schema(s TableSchema) TableSchema {
	if r == nil {
		return s
	}
	src := s.Name
	out := s
	out.Name = r.Table(src)
	out.Columns = make([]ColumnDef, len(s.Columns))
	for i, c := range s.Columns {
		c.Name = r.Column(src, c.Name)
		out.Columns[i] = c
	}
	out.Indexes = make([]IndexDef, len(s.Indexes))
	for i, ix := range s.Indexes {
		ix.Columns = r.columnList(src, ix.Columns)
		if len(ix.Refs) > 0 {
			ix.Refs = r.columnList(src, ix.Refs)
		}
		ix.Definition = renameInExpr(ix.Definition, r.columns[src])
		out.Indexes[i] = ix
	}
	out.ForeignKeys = make([]ForeignKey, len(s.ForeignKeys))
	for i, fk := range s.ForeignKeys {
		fk.Columns = r.columnList(src, fk.Columns)
		fk.RefColumns = r.columnList(fk.RefTable, fk.RefColumns)
		fk.RefTable = r.Table(fk.RefTable)
		out.ForeignKeys[i] = fk
	}
	out.Checks = make([]CheckConstraint, len(s.Checks))
	for i, ck := range s.Checks {
		ck.Expression = renameInExpr(ck.Expression, r.columns[src])
		out.Checks[i] = ck
	}
	if len(s.Indexes) == 0 {
		out.Indexes = s.Indexes
	}
	if len(s.ForeignKeys) == 0 {
		out.ForeignKeys = s.ForeignKeys
	}
	if len(s.Checks) == 0 {
		out.Checks = s.Checks
	}
	return out
}

// columnList renames cols of source table t (an index's, or a foreign
// key's either end), matching names as the schema spells them, else case-
// insensitively.
func (r *Renames) columnList(t string, cols []string) []string {
	renamed := r.columns[t]
	if len(renamed) == 0 {
		return cols
	}
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c
		if to, ok := renamed[c]; ok {
			out[i] = to
			continue
		}
		for from, to := range renamed {
			if strings.EqualFold(from, c) {
				out[i] = to
				break
			}
		}
	}
	return out
}

// renameInExpr renames columns in a CHECK expression: each whole-word
// mention, bare or double-quoted, case-insensitively, outside string
// literals. The new name is written double-quoted unless it is a plain
// lower-case identifier.
func renameInExpr(expr string, renamed map[string]string) string {
	if len(renamed) == 0 {
		return expr
	}
	var b strings.Builder
	for len(expr) > 0 {
		q := strings.IndexByte(expr, '\'')
		if q < 0 {
			b.WriteString(renameWords(expr, renamed))
			break
		}
		b.WriteString(renameWords(expr[:q], renamed))
		// Copy the literal through its closing quote ('' is an escaped quote).
		end := q + 1
		for end < len(expr) {
			if expr[end] == '\'' {
				if end+1 < len(expr) && expr[end+1] == '\'' {
					end += 2
					continue
				}
				break
			}
			end++
		}
		if end >= len(expr) {
			b.WriteString(expr[q:])
			break
		}
		b.WriteString(expr[q : end+1])
		expr = expr[end+1:]
	}
	return b.String()
}

var plainIdent = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// identToken is an identifier in an expression: double-quoted, or a bare
// word (which may be a keyword or function name, left alone unless it is a
// renamed column's name).
var identToken = regexp.MustCompile(`"(?:[^"]|"")*"|[A-Za-z_][A-Za-z0-9_$]*`)

func renameWords(s string, renamed map[string]string) string {
	return identToken.ReplaceAllStringFunc(s, func(tok string) string {
		name, quoted := tok, strings.HasPrefix(tok, `"`)
		if quoted {
			name = strings.ReplaceAll(tok[1:len(tok)-1], `""`, `"`)
		}
		to, ok := renamed[name]
		if !ok && !quoted {
			for from, t := range renamed {
				if strings.EqualFold(from, name) {
					to, ok = t, true
					break
				}
			}
		}
		if !ok {
			return tok
		}
		if plainIdent.MatchString(to) {
			return to
		}
		return `"` + strings.ReplaceAll(to, `"`, `""`) + `"`
	})
}

// RenameBatch renames the columns of source table t in every record of b.
func (r *Renames) RenameBatch(b *Batch, t string) {
	renamed := r.Columns(t)
	if b == nil || len(renamed) == 0 {
		return
	}
	for _, rec := range b.Records {
		for from, to := range renamed {
			if v, ok := rec[from]; ok {
				delete(rec, from)
				rec[to] = v
			}
		}
	}
}

// RenamesForTable is NewRenames for the one table schema, ignoring the
// renames that name other tables (validation checks a table at a time).
func RenamesForTable(tables map[string]string, columns map[string]map[string]string, schema TableSchema) (*Renames, error) {
	t := map[string]string{}
	for k, v := range tables {
		if tableKey(k) == tableKey(schema.Name) {
			t[k] = v
		}
	}
	c := map[string]map[string]string{}
	for k, v := range columns {
		if tableKey(k) == tableKey(schema.Name) {
			c[k] = v
		}
	}
	return NewRenames(t, c, []TableSchema{schema})
}

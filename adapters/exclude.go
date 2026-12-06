package adapters

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Column exclusion (#106): TransferConfig.ExcludeColumns names, per table,
// columns a migration leaves out. The target table is created without them,
// their values are dropped from every batch before it is written, and
// validation doesn't compare them. Indexes, foreign keys and CHECK
// constraints that use an excluded column are left out with it, since the
// target couldn't create them.

// ParseExcludeColumns reads "table.column" specs (as the CLI's
// --exclude-columns takes them; "schema.table.column" works too, split at
// the last dot) into ExcludeColumns' form.
func ParseExcludeColumns(specs []string) (map[string][]string, error) {
	out := map[string][]string{}
	for _, s := range specs {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		i := strings.LastIndex(s, ".")
		if i <= 0 || i == len(s)-1 {
			return nil, fmt.Errorf("exclude column %q: want table.column", s)
		}
		out[s[:i]] = append(out[s[:i]], s[i+1:])
	}
	return out, nil
}

// tableKey normalises a table name for matching an ExcludeColumns key, as
// the --tables filter does: lower case, "public." dropped.
func tableKey(t string) string {
	return strings.TrimPrefix(strings.ToLower(t), "public.")
}

// ExcludedFor returns the columns of table that exclude names, by their
// names in the schema. A name that matches no column (exactly, else case-
// insensitively) is an error, and so is a primary key column (a row's key
// is how it is written and resumed) or leaving no column at all; the
// columns that could be matched are returned with the error.
func ExcludedFor(exclude map[string][]string, schema TableSchema) (map[string]bool, error) {
	var names []string
	for k, cols := range exclude {
		if tableKey(k) == tableKey(schema.Name) {
			names = append(names, cols...)
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	out := make(map[string]bool, len(names))
	var err error
	for _, n := range names {
		col := findColumn(schema, n)
		switch {
		case col == nil:
			if err == nil {
				err = fmt.Errorf("exclude column %s.%s: no such column", schema.Name, n)
			}
		case col.PrimaryKey:
			if err == nil {
				err = fmt.Errorf("exclude column %s.%s: a primary key column can't be left out", schema.Name, n)
			}
		default:
			out[col.Name] = true
		}
	}
	if err == nil && len(out) == len(schema.Columns) {
		err = fmt.Errorf("exclude columns of %s: every column is excluded", schema.Name)
	}
	return out, err
}

// UnknownExcludeTables returns the ExcludeColumns keys that name none of
// tables, sorted.
func UnknownExcludeTables(exclude map[string][]string, tables []TableSchema) []string {
	have := make(map[string]bool, len(tables))
	for _, t := range tables {
		have[tableKey(t.Name)] = true
	}
	var out []string
	for k := range exclude {
		if !have[tableKey(k)] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func findColumn(schema TableSchema, name string) *ColumnDef {
	for i := range schema.Columns {
		if schema.Columns[i].Name == name {
			return &schema.Columns[i]
		}
	}
	for i := range schema.Columns {
		if strings.EqualFold(schema.Columns[i].Name, name) {
			return &schema.Columns[i]
		}
	}
	return nil
}

// WithoutColumns returns schema without the columns in drop, and without
// the indexes, foreign keys and CHECK constraints that use one.
func WithoutColumns(schema TableSchema, drop map[string]bool) TableSchema {
	if len(drop) == 0 {
		return schema
	}
	out := schema
	out.Columns = nil
	for _, c := range schema.Columns {
		if !drop[c.Name] {
			out.Columns = append(out.Columns, c)
		}
	}
	out.Indexes = nil
	for _, ix := range schema.Indexes {
		if !usesAny(ix.Columns, drop) {
			out.Indexes = append(out.Indexes, ix)
		}
	}
	out.ForeignKeys = nil
	for _, fk := range schema.ForeignKeys {
		if !usesAny(fk.Columns, drop) {
			out.ForeignKeys = append(out.ForeignKeys, fk)
		}
	}
	out.Checks = nil
	for _, ck := range schema.Checks {
		if !mentionsAny(ck.Expression, drop) {
			out.Checks = append(out.Checks, ck)
		}
	}
	return out
}

// WithoutReferencesTo drops schema's foreign keys that reference a column
// another table leaves out: dropped maps a table's name to its excluded
// columns.
func WithoutReferencesTo(schema TableSchema, dropped map[string]map[string]bool) TableSchema {
	if len(dropped) == 0 || len(schema.ForeignKeys) == 0 {
		return schema
	}
	byKey := make(map[string]map[string]bool, len(dropped))
	for t, cols := range dropped {
		byKey[tableKey(t)] = cols
	}
	out := schema
	out.ForeignKeys = nil
	for _, fk := range schema.ForeignKeys {
		if cols := byKey[tableKey(fk.RefTable)]; cols != nil && usesAny(fk.RefColumns, cols) {
			continue
		}
		out.ForeignKeys = append(out.ForeignKeys, fk)
	}
	return out
}

func usesAny(cols []string, drop map[string]bool) bool {
	for _, c := range cols {
		for d := range drop {
			if strings.EqualFold(c, d) {
				return true
			}
		}
	}
	return false
}

// mentionsAny reports whether a CHECK expression names one of the columns,
// as a whole word, case-insensitively (quoted or not). A false match only
// leaves a constraint out.
func mentionsAny(expr string, drop map[string]bool) bool {
	for d := range drop {
		re := regexp.MustCompile(`(?i)(^|[^\w$])` + regexp.QuoteMeta(d) + `([^\w$]|$)`)
		if re.MatchString(expr) {
			return true
		}
	}
	return false
}

// DropColumns deletes the columns in drop from every record of b.
func DropColumns(b *Batch, drop map[string]bool) {
	if b == nil || len(drop) == 0 {
		return
	}
	for _, r := range b.Records {
		for c := range drop {
			delete(r, c)
		}
	}
}

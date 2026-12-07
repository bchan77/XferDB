package adapters

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Row filters (#106): TransferConfig.RowFilters gives, per table, a SQL
// condition in the source's own dialect; only the rows it matches are
// copied, counted and validated. A source that can filter implements
// RowFilterSource and reads such a table everywhere it reads rows (counts,
// key bounds, batches, streams, look-ups) from
// `(SELECT * FROM <table> WHERE <condition>) xf` instead of the table, so
// every copy path and validation see the same rows.

// RowFilterSource is a source that can copy only the rows a condition
// matches.
type RowFilterSource interface {
	SetRowFilters(RowFilters)
}

// RowFilters maps a table (tableKey form) to its condition. The zero value
// filters nothing.
type RowFilters map[string]string

var leadingWhere = regexp.MustCompile(`(?is)^\s*where\s+`)

// NewRowFilters checks filters (table -> condition) and returns them in
// RowFilters form. A leading WHERE is dropped. The condition is placed in a
// subquery as written, so it may not end that subquery early: a semicolon,
// a comment, or a parenthesis or quote left open is refused.
func NewRowFilters(filters map[string]string) (RowFilters, error) {
	if len(filters) == 0 {
		return nil, nil
	}
	out := make(RowFilters, len(filters))
	for t, cond := range filters {
		cond = strings.TrimSpace(leadingWhere.ReplaceAllString(cond, ""))
		if cond == "" {
			return nil, fmt.Errorf("row filter for %s: empty condition", t)
		}
		if err := checkCondition(cond); err != nil {
			return nil, fmt.Errorf("row filter for %s: %w", t, err)
		}
		k := tableKey(t)
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("row filter for %s: table given twice", t)
		}
		out[k] = cond
	}
	return out, nil
}

// checkCondition refuses what would let a condition reach outside the
// subquery it is put in. Text in quotes ('...', "...", `...`) is skipped.
func checkCondition(cond string) error {
	depth := 0
	for i := 0; i < len(cond); i++ {
		c := cond[i]
		switch c {
		case '\'', '"', '`':
			j := i + 1
			for ; j < len(cond); j++ {
				if cond[j] == c {
					if j+1 < len(cond) && cond[j+1] == c { // doubled quote
						j++
						continue
					}
					break
				}
			}
			if j >= len(cond) {
				return fmt.Errorf("unterminated %c quote", c)
			}
			i = j
		case ';':
			return fmt.Errorf("a semicolon isn't allowed: give one condition")
		case '-':
			if i+1 < len(cond) && cond[i+1] == '-' {
				return fmt.Errorf("comments (--) aren't allowed")
			}
		case '/':
			if i+1 < len(cond) && cond[i+1] == '*' {
				return fmt.Errorf("comments (/* */) aren't allowed")
			}
		case '#':
			// MySQL's line comment.
			return fmt.Errorf("comments (#) aren't allowed")
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return fmt.Errorf("unbalanced parentheses")
			}
		}
	}
	if depth != 0 {
		return fmt.Errorf("unbalanced parentheses")
	}
	return nil
}

// For returns table's condition, or "".
func (f RowFilters) For(table string) string {
	if len(f) == 0 {
		return ""
	}
	return f[tableKey(table)]
}

// From returns what a query reads table's rows from: ref (the table as the
// dialect names it) when it has no filter, else a subquery of the matching
// rows aliased xf.
func (f RowFilters) From(table, ref string) string {
	cond := f.For(table)
	if cond == "" {
		return ref
	}
	return "(SELECT * FROM " + ref + " WHERE (" + cond + ")) xf"
}

// Unknown returns the filtered tables that name none of tables, sorted.
func (f RowFilters) Unknown(tables []TableSchema) []string {
	have := make(map[string]bool, len(tables))
	for _, t := range tables {
		have[tableKey(t.Name)] = true
	}
	var out []string
	for k := range f {
		if !have[k] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// ParseRowFilters reads the CLI's --where values: "table: condition", or
// just a condition when tables (the run's --tables) names exactly one
// table. The table is everything before the first colon, so a condition
// may use "::" casts and colons of its own after it.
func ParseRowFilters(specs, tables []string) (map[string]string, error) {
	out := map[string]string{}
	for _, s := range specs {
		table, cond := "", strings.TrimSpace(s)
		if i := strings.Index(cond, ":"); i > 0 && !strings.HasPrefix(cond[i:], "::") && !strings.ContainsAny(strings.TrimSpace(cond[:i]), " \t()'\"=<>") {
			table, cond = strings.TrimSpace(cond[:i]), strings.TrimSpace(cond[i+1:])
		}
		if table == "" {
			if len(tables) != 1 {
				return nil, fmt.Errorf("--where %q: name the table (table: condition), or pass exactly one table with --tables", s)
			}
			table = tables[0]
		}
		if cond == "" {
			return nil, fmt.Errorf("--where %q: empty condition", s)
		}
		if _, dup := out[table]; dup {
			return nil, fmt.Errorf("--where: %s given twice; combine the conditions with AND", table)
		}
		out[table] = cond
	}
	return out, nil
}

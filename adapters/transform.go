package adapters

import (
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Value transforms (#106): TransferConfig.Transforms gives, per table and
// column, a rule that changes the column's values on their way to the
// target. Rules are applied by the engine to each batch before it is
// written, so they work the same for every source and target, and
// validation applies them to the source's values before comparing.
//
// The rules:
//
//	sha256        the lowercase hex SHA-256 of the value's text (NULL stays
//	              NULL). Text columns only; one shorter than 64 characters
//	              is made 64 wide on the target.
//	sha512        the same with SHA-512: 128 hex characters (#278).
//	null          every value becomes NULL. The column must be nullable.
//	default:<v>   a NULL becomes <v>; other values are kept.
//	set:<v>       every value, NULL included, becomes <v>.
//
// A primary key column can't be transformed (rows are written, resumed and
// diffed by key). Foreign keys and CHECK constraints that use a transformed
// column, on either side, are left out of the target, since its new values
// may not satisfy them. default and set refuse a column in a unique index,
// which their repeated value would break.

// Transform is one column's rule.
type Transform struct {
	Kind  string // TransformSHA256, TransformSHA512, TransformNull, TransformDefault, TransformSet
	Value string // default: and set:'s value
}

const (
	TransformSHA256  = "sha256"
	TransformSHA512  = "sha512"
	TransformNull    = "null"
	TransformDefault = "default"
	TransformSet     = "set"
)

// String renders the rule as it is written.
func (t Transform) String() string {
	switch t.Kind {
	case TransformDefault, TransformSet:
		return t.Kind + ":" + t.Value
	}
	return t.Kind
}

// ParseTransform reads a rule.
func ParseTransform(rule string) (Transform, error) {
	r := strings.TrimSpace(rule)
	kind, value, hasValue := strings.Cut(r, ":")
	kind = strings.ToLower(strings.TrimSpace(kind))
	switch kind {
	case TransformSHA256, TransformSHA512, TransformNull:
		if hasValue {
			return Transform{}, fmt.Errorf("transform %q: %s takes no value", rule, kind)
		}
		return Transform{Kind: kind}, nil
	case TransformDefault, TransformSet:
		if !hasValue {
			return Transform{}, fmt.Errorf("transform %q: write %s:<value>", rule, kind)
		}
		return Transform{Kind: kind, Value: value}, nil
	}
	return Transform{}, fmt.Errorf("transform %q: unknown rule; use sha256, sha512, null, default:<value> or set:<value>", rule)
}

// ParseTransformSpecs reads the CLI's --transform values, "table.column=rule"
// ("schema.table.column=rule" works too: the column is after the last dot
// before the "="), into TransferConfig.Transforms' form.
func ParseTransformSpecs(specs []string) (map[string]map[string]string, error) {
	out := map[string]map[string]string{}
	for _, s := range specs {
		target, rule, ok := strings.Cut(s, "=")
		target = strings.TrimSpace(target)
		i := strings.LastIndex(target, ".")
		if !ok || i <= 0 || i == len(target)-1 {
			return nil, fmt.Errorf("--transform %q: want table.column=rule", s)
		}
		if _, err := ParseTransform(rule); err != nil {
			return nil, err
		}
		table, col := target[:i], target[i+1:]
		if out[table] == nil {
			out[table] = map[string]string{}
		}
		if _, dup := out[table][col]; dup {
			return nil, fmt.Errorf("--transform: %s given twice", target)
		}
		out[table][col] = strings.TrimSpace(rule)
	}
	return out, nil
}

// CheckTransforms parses every rule, without a schema.
func CheckTransforms(cfg map[string]map[string]string) error {
	for t, cols := range cfg {
		for c, rule := range cols {
			if _, err := ParseTransform(rule); err != nil {
				return fmt.Errorf("transform %s.%s: %w", t, c, err)
			}
		}
	}
	return nil
}

// UnknownTransformTables returns the Transforms keys that name none of
// tables, sorted.
func UnknownTransformTables(cfg map[string]map[string]string, tables []TableSchema) []string {
	have := make(map[string]bool, len(tables))
	for _, t := range tables {
		have[tableKey(t.Name)] = true
	}
	var out []string
	for k := range cfg {
		if !have[tableKey(k)] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// TransformColumnNames returns the column names cfg gives rules for in
// table, as written.
func TransformColumnNames(cfg map[string]map[string]string, table string) []string {
	var out []string
	for k, cols := range cfg {
		if tableKey(k) == tableKey(table) {
			for c := range cols {
				out = append(out, c)
			}
		}
	}
	sort.Strings(out)
	return out
}

// TransformsFor returns table's rules from cfg, keyed by the columns' names
// in schema. A rule that can't apply to its column is an error: no such
// column, a primary key, a hash on a column that isn't text, null on a NOT
// NULL column, default or set on a column in a unique index.
func TransformsFor(cfg map[string]map[string]string, schema TableSchema) (map[string]Transform, error) {
	var out map[string]Transform
	for k, cols := range cfg {
		if tableKey(k) != tableKey(schema.Name) {
			continue
		}
		for name, rule := range cols {
			t, err := ParseTransform(rule)
			if err != nil {
				return nil, fmt.Errorf("transform %s.%s: %w", schema.Name, name, err)
			}
			col := findColumn(schema, name)
			if col == nil {
				return nil, fmt.Errorf("transform %s.%s: no such column", schema.Name, name)
			}
			if err := t.fits(schema, *col); err != nil {
				return nil, fmt.Errorf("transform %s.%s (%s): %w", schema.Name, col.Name, t, err)
			}
			if _, dup := out[col.Name]; dup {
				return nil, fmt.Errorf("transform %s.%s: given twice", schema.Name, col.Name)
			}
			if out == nil {
				out = map[string]Transform{}
			}
			out[col.Name] = t
		}
	}
	return out, nil
}

func (t Transform) fits(schema TableSchema, col ColumnDef) error {
	if col.PrimaryKey {
		return fmt.Errorf("a primary key column can't be transformed")
	}
	switch t.Kind {
	case TransformSHA256, TransformSHA512:
		if !isTextType(col.Type) {
			return fmt.Errorf("%s needs a text column, not %s", t.Kind, col.Type)
		}
	case TransformNull:
		if !col.Nullable {
			return fmt.Errorf("the column is NOT NULL")
		}
	case TransformDefault, TransformSet:
		for _, ix := range schema.Indexes {
			if ix.Unique && usesAny(ix.Columns, map[string]bool{col.Name: true}) {
				return fmt.Errorf("the column is in unique index %s, which one repeated value would break", ix.Name)
			}
		}
	}
	return nil
}

var typeBase = regexp.MustCompile(`^\s*([a-z][a-z0-9 ]*?)\s*(\(\s*(\d+)[^)]*\))?\s*$`)

// textTypes are the text types, by their base name, in every dialect a
// source reports.
var textTypes = map[string]bool{
	"text": true, "tinytext": true, "mediumtext": true, "longtext": true,
	"varchar": true, "character varying": true, "char": true, "character": true,
	"bpchar": true, "nchar": true, "nvarchar": true, "varchar2": true,
	"nvarchar2": true, "clob": true, "nclob": true, "citext": true, "string": true,
	"national character varying": true, "national character": true,
}

func isTextType(typ string) bool {
	m := typeBase.FindStringSubmatch(strings.ToLower(typ))
	return m != nil && textTypes[m[1]]
}

// hashWidth is the length of each hash rule's hex output.
var hashWidth = map[string]int{TransformSHA256: 64, TransformSHA512: 128}

// widenForHash returns typ made wide enough for a hash of width characters:
// a declared length under width becomes width.
func widenForHash(typ string, width int) string {
	m := typeBase.FindStringSubmatchIndex(strings.ToLower(typ))
	if m == nil || m[6] < 0 {
		return typ
	}
	n, err := strconv.Atoi(typ[m[6]:m[7]])
	if err != nil || n >= width {
		return typ
	}
	return typ[:m[6]] + strconv.Itoa(width) + typ[m[7]:]
}

// WithTransforms returns schema as the target is to make it once rules
// apply: hashed columns wide enough for the hash, and without the foreign keys
// and CHECK constraints that use a transformed column. (Other tables' foreign
// keys that reference one are dropped by WithoutReferencesTo.)
func WithTransforms(schema TableSchema, rules map[string]Transform) TableSchema {
	if len(rules) == 0 {
		return schema
	}
	used := make(map[string]bool, len(rules))
	for c := range rules {
		used[c] = true
	}
	out := schema
	out.Columns = append([]ColumnDef(nil), schema.Columns...)
	for i, c := range out.Columns {
		if t, ok := rules[c.Name]; ok && hashWidth[t.Kind] > 0 {
			out.Columns[i].Type = widenForHash(c.Type, hashWidth[t.Kind])
		}
	}
	out.ForeignKeys = nil
	for _, fk := range schema.ForeignKeys {
		if !usesAny(fk.Columns, used) {
			out.ForeignKeys = append(out.ForeignKeys, fk)
		}
	}
	out.Checks = nil
	for _, ck := range schema.Checks {
		if !mentionsAny(ck.Expression, used) {
			out.Checks = append(out.Checks, ck)
		}
	}
	return out
}

// Apply returns v with the rule applied.
func (t Transform) Apply(v interface{}) interface{} {
	switch t.Kind {
	case TransformSHA256:
		if v == nil {
			return nil
		}
		sum := sha256.Sum256(valueBytes(v))
		return hex.EncodeToString(sum[:])
	case TransformSHA512:
		if v == nil {
			return nil
		}
		sum := sha512.Sum512(valueBytes(v))
		return hex.EncodeToString(sum[:])
	case TransformNull:
		return nil
	case TransformDefault:
		if v == nil {
			return t.Value
		}
		return v
	case TransformSet:
		return t.Value
	}
	return v
}

// valueBytes is the text the hash rules hash: a string or []byte as it is, a
// time in RFC 3339, anything else as fmt prints it.
func valueBytes(v interface{}) []byte {
	switch x := v.(type) {
	case string:
		return []byte(x)
	case []byte:
		return x
	case time.Time:
		return []byte(x.Format(time.RFC3339Nano))
	}
	return []byte(fmt.Sprint(v))
}

// ApplyTransforms applies rules to every record of b. A column a record
// lacks (a MongoDB document without the field) is taken as NULL.
func ApplyTransforms(b *Batch, rules map[string]Transform) {
	if b == nil || len(rules) == 0 {
		return
	}
	for _, r := range b.Records {
		for c, t := range rules {
			r[c] = t.Apply(r[c])
		}
	}
}

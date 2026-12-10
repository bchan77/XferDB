package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// keyAlias names the extra columns a keyset read selects: the key's text
// forms, which become the batch's LastKey and are removed from the rows.
const keyAlias = "xferdb_key_"

// keyCol is one primary key column a keyset read pages by.
type keyCol struct {
	name     string
	integer  bool // compared as a number; else as text in the column's collation
	unsigned bool
}

// KeyColumns implements adapters.KeysetSource (#323): the primary key's
// columns in key order, or none when the table has no primary key or a key
// column whose text form can't be compared back exactly (see pageableKey),
// which leaves the table to OFFSET paging as before.
func (s *Source) KeyColumns(ctx context.Context, table string) ([]string, error) {
	cols, err := s.keyCols(ctx, table)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.name
	}
	return names, nil
}

func (s *Source) keyCols(ctx context.Context, table string) ([]keyCol, error) {
	s.keyMu.Lock()
	defer s.keyMu.Unlock()
	if cols, ok := s.keys[table]; ok {
		return cols, nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT k.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE
		FROM information_schema.KEY_COLUMN_USAGE k
		JOIN information_schema.COLUMNS c
		  ON c.TABLE_SCHEMA = k.TABLE_SCHEMA AND c.TABLE_NAME = k.TABLE_NAME AND c.COLUMN_NAME = k.COLUMN_NAME
		WHERE k.TABLE_SCHEMA = DATABASE() AND k.TABLE_NAME = ? AND k.CONSTRAINT_NAME = 'PRIMARY'
		ORDER BY k.ORDINAL_POSITION`, table)
	if err != nil {
		return nil, fmt.Errorf("primary key of %s: %w", table, err)
	}
	defer rows.Close()
	var cols []keyCol
	ok := true
	for rows.Next() {
		var name, dataType, colType string
		if err := rows.Scan(&name, &dataType, &colType); err != nil {
			return nil, err
		}
		c, pageable := pageableKey(name, dataType, colType)
		ok = ok && pageable
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !ok {
		cols = nil
	}
	if s.keys == nil {
		s.keys = make(map[string][]keyCol)
	}
	s.keys[table] = cols
	return cols, nil
}

// pageableKey reports whether a key column can be paged by: integers,
// compared as numbers (a text parameter against an integer column is
// compared as a double, wrong past 2^53), and character columns, compared
// as text in the column's own collation, the one ORDER BY sorts by. Other
// types (binary, decimal, temporal, ...) would need their text form parsed
// back exactly, and are left to OFFSET.
func pageableKey(name, dataType, colType string) (keyCol, bool) {
	c := keyCol{name: name}
	switch strings.ToLower(dataType) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
		c.integer = true
		c.unsigned = strings.Contains(strings.ToLower(colType), "unsigned")
		return c, true
	case "char", "varchar":
		return c, true
	}
	return c, false
}

// arg is a key's text form as a parameter compared with c.
func (c keyCol) arg(v string) (interface{}, error) {
	if !c.integer {
		return v, nil
	}
	if c.unsigned {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("key %s: %w", c.name, err)
		}
		return n, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("key %s: %w", c.name, err)
	}
	return n, nil
}

// MaxKey implements adapters.KeysetSource.
func (s *Source) MaxKey(ctx context.Context, table string) ([]string, error) {
	cols, err := s.keyCols(ctx, table)
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("%s has no primary key to page by", table)
	}
	texts, desc := make([]string, len(cols)), make([]string, len(cols))
	for i, c := range cols {
		texts[i] = fmt.Sprintf("CAST(%s AS CHAR) AS %s%d", quote(c.name), keyAlias, i)
		desc[i] = quote(c.name) + " DESC"
	}
	key := make([]string, len(cols))
	ptrs := make([]interface{}, len(cols))
	for i := range key {
		ptrs[i] = &key[i]
	}
	err = s.db.QueryRowContext(ctx, fmt.Sprintf("SELECT %s FROM %s ORDER BY %s LIMIT 1",
		strings.Join(texts, ", "), s.rel(table), strings.Join(desc, ", "))).Scan(ptrs...)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("largest key of %s: %w", table, err)
	}
	return key, nil
}

// keyCompare is the condition "key op bound" for a key of cols, spelled out
// column by column, (a > ? OR (a = ? AND b > ?)), which MySQL and MariaDB
// both read as a range of the primary key, with its parameters.
func keyCompare(cols []keyCol, op string, bound []string) (string, []interface{}, error) {
	strict, last := op, op // op is ">" or "<="
	if op == "<=" {
		strict = "<"
	}
	var ors []string
	var args []interface{}
	for i := range cols {
		var ands []string
		for j := 0; j < i; j++ {
			ands = append(ands, quote(cols[j].name)+" = ?")
			a, err := cols[j].arg(bound[j])
			if err != nil {
				return "", nil, err
			}
			args = append(args, a)
		}
		cmp := strict
		if i == len(cols)-1 {
			cmp = last
		}
		ands = append(ands, quote(cols[i].name)+" "+cmp+" ?")
		a, err := cols[i].arg(bound[i])
		if err != nil {
			return "", nil, err
		}
		args = append(args, a)
		ors = append(ors, "("+strings.Join(ands, " AND ")+")")
	}
	return "(" + strings.Join(ors, " OR ") + ")", args, nil
}

// readKeyset reads the rows after opts.KeyAfter up to opts.KeyUpTo in key
// order.
func (s *Source) readKeyset(ctx context.Context, table string, opts adapters.BatchOptions) (*adapters.Batch, error) {
	cols, err := s.keyCols(ctx, table)
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("%s has no primary key to page by", table)
	}
	if opts.KeyUpTo == nil {
		return &adapters.Batch{}, nil // an empty table
	}
	if len(opts.KeyUpTo) != len(cols) {
		return nil, fmt.Errorf("%s: key bound has %d columns, the primary key %d", table, len(opts.KeyUpTo), len(cols))
	}
	where, args, err := keyCompare(cols, "<=", opts.KeyUpTo)
	if err != nil {
		return nil, err
	}
	if opts.KeyAfter != nil {
		if len(opts.KeyAfter) != len(cols) {
			return nil, fmt.Errorf("%s: resume key has %d columns, the primary key %d", table, len(opts.KeyAfter), len(cols))
		}
		after, afterArgs, err := keyCompare(cols, ">", opts.KeyAfter)
		if err != nil {
			return nil, err
		}
		where += " AND " + after
		args = append(args, afterArgs...)
	}
	texts, order := make([]string, len(cols)), make([]string, len(cols))
	for i, c := range cols {
		texts[i] = fmt.Sprintf("CAST(%s AS CHAR) AS %s%d", quote(c.name), keyAlias, i)
		order[i] = quote(c.name)
	}
	query := fmt.Sprintf("SELECT *, %s FROM %s WHERE %s ORDER BY %s LIMIT %d",
		strings.Join(texts, ", "), s.rel(table), where, strings.Join(order, ", "), opts.Limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read batch from %s: %w", table, err)
	}
	records, err := adapters.ScanRecords(rows)
	rows.Close()
	if err != nil {
		return nil, err
	}
	batch := &adapters.Batch{Records: records, Size: len(records)}
	for i, rec := range records {
		var last []string
		if i == len(records)-1 {
			last = make([]string, len(cols))
		}
		for k := range cols {
			name := fmt.Sprintf("%s%d", keyAlias, k)
			if last != nil {
				last[k] = keyText(rec[name])
			}
			delete(rec, name)
		}
		if last != nil {
			batch.LastKey = adapters.EncodeKey(last)
		}
	}
	return batch, nil
}

func keyText(v interface{}) string {
	switch x := v.(type) {
	case []byte:
		return string(x)
	case string:
		return x
	}
	return fmt.Sprint(v)
}

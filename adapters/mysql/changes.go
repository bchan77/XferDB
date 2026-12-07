package mysql

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// changeStateTable holds a live migration's applied positions. MySQL has no
// schemas within a database, so it sits beside the migrated tables.
const changeStateTable = "xferdb_cdc_applied"

// PrepareChangeState implements adapters.ChangeApplier.
func (t *Target) PrepareChangeState(ctx context.Context) error {
	_, err := t.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS `+changeStateTable+` (
			stream     VARCHAR(64)  NOT NULL,
			table_name VARCHAR(255) NOT NULL,
			seq        BIGINT       NOT NULL,
			updated_at TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (stream, table_name)
		) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin`)
	if err != nil {
		return fmt.Errorf("create %s: %w", changeStateTable, err)
	}
	return nil
}

// AppliedSeqs implements adapters.ChangeApplier.
func (t *Target) AppliedSeqs(ctx context.Context, stream string) (map[string]uint64, error) {
	return adapters.QueryAppliedSeqs(ctx, t.db,
		`SELECT table_name, seq FROM `+changeStateTable+` WHERE stream = ?`, stream)
}

// ClearChangeState implements adapters.ChangeApplier.
func (t *Target) ClearChangeState(ctx context.Context, stream string) error {
	var n int
	if err := t.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?`, changeStateTable).Scan(&n); err != nil || n == 0 {
		return err // never prepared: nothing to clear
	}
	_, err := t.db.ExecContext(ctx, `DELETE FROM `+changeStateTable+` WHERE stream = ?`, stream)
	return err
}

// BeginChanges implements adapters.ChangeApplier.
func (t *Target) BeginChanges(ctx context.Context) (adapters.ChangeTx, error) {
	tx, err := t.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	return &adapters.SQLChangeTx{
		Tx:          tx,
		QuoteTable:  quote,
		QuoteColumn: quote,
		Placeholder: func(int) string { return "?" },
		UpsertRows:  t.upsertTx,
		Bind:        t.bindKey,
		// TRUNCATE commits the transaction in MySQL.
		TruncateSQL: "DELETE FROM %s",
		SetAppliedSQL: `INSERT INTO ` + changeStateTable + ` (stream, table_name, seq) VALUES (?, ?, ?)
			ON DUPLICATE KEY UPDATE seq = VALUES(seq)`,
		MaxParams: 30000,
	}, nil
}

// bindKey binds an integer compared with a string column (CHAR, VARCHAR, the
// TEXTs, ENUM, SET) as its text. MySQL compares a string column with a
// number numerically: it matches '07' for 7 and, in strict mode, fails a
// DELETE or UPDATE with "Truncated incorrect DOUBLE value" on the first
// stored value that isn't a number. A MongoDB _id of mixed types is a text
// column whose numeric values arrive as numbers (#237).
func (t *Target) bindKey(ctx context.Context, table, col string, v interface{}) (interface{}, error) {
	var text string
	switch n := v.(type) {
	case int64:
		text = strconv.FormatInt(n, 10)
	case int32:
		text = strconv.FormatInt(int64(n), 10)
	case int:
		text = strconv.Itoa(n)
	default:
		// A float is left as it is: the text MySQL stored for it depends on
		// how the driver sent it, so a rendering here could silently miss.
		return v, nil
	}
	types, err := t.bindTypes(ctx, table)
	if err != nil {
		return nil, err
	}
	switch types[strings.ToLower(col)] {
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext", "enum", "set":
		return text, nil
	}
	return v, nil
}

// bindTypes is columnDataTypes for table, read once per table.
func (t *Target) bindTypes(ctx context.Context, table string) (map[string]string, error) {
	t.mu.RLock()
	types, ok := t.keyTypes[table]
	t.mu.RUnlock()
	if ok {
		return types, nil
	}
	types, err := t.columnDataTypes(ctx, table)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	if t.keyTypes == nil {
		t.keyTypes = map[string]map[string]string{}
	}
	t.keyTypes[table] = types
	t.mu.Unlock()
	return types, nil
}

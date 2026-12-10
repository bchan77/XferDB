package engine

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/lib/pq"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// hasPgTools returns true when pg_dump and psql are on PATH.
func hasPgTools() bool {
	for _, tool := range []string{"pg_dump", "psql"} {
		if _, err := exec.LookPath(tool); err != nil {
			return false
		}
	}
	return true
}

// pgDumpPreData transfers the pre-data schema section from source to target.
func (e *Engine) pgDumpPreData(ctx context.Context, src, tgt adapters.ConnectionConfig, recreate bool) (bool, error) {
	if !hasPgTools() {
		return false, nil
	}
	schemaArgs, ok := pgDumpSchemaArgs(src, tgt)
	if !ok {
		return false, nil
	}
	args := append([]string{"--section=pre-data", "--no-owner", "--no-privileges", "--no-comments"}, schemaArgs...)
	if recreate {
		args = append(args, "--clean", "--if-exists")
	}
	args = append(args, pgConnStr(src))
	return e.runPgDumpPsql(ctx, args, src, tgt)
}

// pgDumpSchemaArgs reconciles pg_dump with the postgres adapter's table
// names. pg_dump keeps every object in its source schema (its DDL is schema-
// qualified), while the engine names a table in the source's own schema
// bare and writes it to the target's own schema; ConnectionConfig.Schema,
// or public, on each side. The two agree only when those schemas are the
// same, so otherwise ok is false and the caller falls back to CreateTable.
// A source limited to one schema dumps only that schema; with no Schema the
// whole database is dumped, matching the adapter listing every schema.
func pgDumpSchemaArgs(src, tgt adapters.ConnectionConfig) (args []string, ok bool) {
	own := func(c adapters.ConnectionConfig) string {
		if c.Schema != "" {
			return c.Schema
		}
		return "public"
	}
	if own(src) != own(tgt) {
		return nil, false
	}
	if src.Schema != "" {
		// Double quotes make pg_dump match the name literally, not as a pattern.
		args = append(args, `--schema="`+strings.ReplaceAll(src.Schema, `"`, `""`)+`"`)
	} else {
		// The server image's own schemas (#317): the target's image has
		// made its own, perhaps of another version.
		for _, s := range adapters.PostgresPlatformSchemas {
			args = append(args, `--exclude-schema="`+s+`"`)
		}
	}
	if src.Type == adapters.TypeYugabyte {
		// A live migration's heartbeat table (adapters/postgres
		// yugabyte_cdc.go) isn't migrated: pre-data would create it on
		// the target, and post-data add its key to a table that isn't there.
		args = append(args, `--exclude-table=*.xferdb_heartbeat`)
	}
	return args, true
}

// pgDumpPostData transfers the post-data schema section (indexes, FK constraints,
// triggers) one statement at a time. Executing sequentially avoids the catalog
// version conflicts YugabyteDB raises when concurrent DDL modifies catalog state.
// Each object emits an EventPostSchemaItem before execution so the CLI shows
// what is running instead of appearing to hang.
//
// keep, when set, runs only the statements it returns true for: a live
// migration runs post-data in stages (stageOfBlock).
//
// An object that already exists is skipped rather than failed, as psql
// skips one in pre-data: a migration that doesn't recreate the schema runs
// into a target that kept its keys and indexes from an earlier run, and a
// live stage may run again after a restart.
func (e *Engine) pgDumpPostData(ctx context.Context, src, tgt adapters.ConnectionConfig, keep func(ddlBlock) bool) (bool, error) {
	if !hasPgTools() {
		return false, nil
	}

	schemaArgs, ok := pgDumpSchemaArgs(src, tgt)
	if !ok {
		return false, nil
	}
	// Capture the post-data SQL from the source.
	dumpArgs := append([]string{
		"--section=post-data",
		"--no-owner",
		"--no-privileges",
		"--no-comments",
	}, schemaArgs...)
	dumpArgs = append(dumpArgs, pgConnStr(src))
	dumpCmd := exec.CommandContext(ctx, "pg_dump", dumpArgs...)
	dumpCmd.Env = withPGPassword(src)
	var dumpOut, dumpErr bytes.Buffer
	dumpCmd.Stdout = &dumpOut
	dumpCmd.Stderr = &dumpErr
	if err := dumpCmd.Run(); err != nil {
		return false, fmt.Errorf("pg_dump: %w: %s", err, strings.TrimSpace(dumpErr.String()))
	}

	// Open a direct connection to the target for one-by-one execution.
	db, err := sql.Open("postgres", pgConnStr(tgt))
	if err != nil {
		return false, fmt.Errorf("open target connection: %w", err)
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return false, fmt.Errorf("ping target: %w", err)
	}

	// Parse the dump into named DDL blocks and execute each one individually.
	blocks := parsePgDumpBlocks(dumpOut.Bytes())
	keep = withAttachParents(blocks, keep)
	var execErr error
	for _, stmt := range blocks {
		if keep != nil && !keep(stmt) {
			continue
		}
		e.emit(ProgressEvent{
			Kind:          EventPostSchemaItem,
			PostSchemaMsg: fmt.Sprintf("%-16s %s", strings.ToLower(stmt.Type)+":", stmt.Name),
			Timestamp:     time.Now(),
		})
		if _, err := db.ExecContext(ctx, stmt.SQL); err != nil {
			if alreadyExists(err) {
				continue
			}
			// Surface the first real DDL error but keep going so the rest of
			// the schema is attempted (mirrors ON_ERROR_STOP=off behaviour).
			if execErr == nil {
				execErr = fmt.Errorf("%s %s: %w", stmt.Type, stmt.Name, err)
			}
		}
	}
	return true, execErr
}

// isPrimaryKey reports whether a post-data block adds a primary key.
func isPrimaryKey(b ddlBlock) bool {
	return b.Type == "CONSTRAINT" && strings.Contains(strings.ToUpper(b.SQL), "PRIMARY KEY")
}

// withAttachParents makes keep decide an INDEX ATTACH block (a partition's
// index joining its partitioned table's index, #320) as it decides the block
// creating that parent index: the attach must run with it, as a partitioned
// table's key or unique index stays invalid, and unusable by a foreign key or
// ON CONFLICT, until every partition's index is attached. pg_dump writes each
// attach after both indexes, so running it in the parent's stage finds both.
func withAttachParents(blocks []ddlBlock, keep func(ddlBlock) bool) func(ddlBlock) bool {
	if keep == nil {
		return nil
	}
	creates := map[string]ddlBlock{} // schema.index -> the block creating it
	for _, b := range blocks {
		switch b.Type {
		case "INDEX", "UNIQUE INDEX":
			creates[b.Schema+"."+b.Name] = b
		case "CONSTRAINT":
			// "table constraint": a key or unique constraint's index has the
			// constraint's name.
			if _, name, ok := strings.Cut(b.Name, " "); ok {
				creates[b.Schema+"."+name] = b
			}
		}
	}
	return func(b ddlBlock) bool {
		if b.Type == "INDEX ATTACH" {
			if parent, ok := creates[attachParent(b.SQL)]; ok {
				return keep(parent)
			}
		}
		return keep(b)
	}
}

// attachParent is the schema-qualified, unquoted parent index of an
// "ALTER INDEX parent ATTACH PARTITION child" statement, "" if it isn't one.
func attachParent(sql string) string {
	rest, ok := strings.CutPrefix(strings.TrimSpace(sql), "ALTER INDEX ")
	if !ok {
		return ""
	}
	var parts []string
	var cur strings.Builder
	quoted := false
	for i := 0; i < len(rest); i++ {
		c := rest[i]
		switch {
		case c == '"' && quoted && i+1 < len(rest) && rest[i+1] == '"':
			cur.WriteByte('"')
			i++
		case c == '"':
			quoted = !quoted
		case c == '.' && !quoted:
			parts = append(parts, cur.String())
			cur.Reset()
		case c == ' ' && !quoted:
			parts = append(parts, cur.String())
			if len(parts) != 2 {
				return ""
			}
			return parts[0] + "." + parts[1]
		default:
			cur.WriteByte(c)
		}
	}
	return ""
}

// alreadyExists reports a PostgreSQL error for creating an object that is
// already there: a relation or index (42P07), a constraint or trigger
// (42710), or a second primary key (42P16).
func alreadyExists(err error) bool {
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) {
		return false
	}
	switch pqErr.Code {
	case "42P07", "42710", "42P16":
		return true
	}
	return false
}

// ddlBlock is a parsed DDL statement from a pg_dump plain-SQL output.
type ddlBlock struct {
	Name   string // e.g. "idx_orders_customer_id"
	Schema string // the object's schema, from the header
	Type   string // e.g. "INDEX", "FK CONSTRAINT"
	SQL    string // the actual DDL text to execute
}

// parsePgDumpBlocks splits pg_dump plain-SQL output into individual DDL
// statements. Each block is introduced by a "-- Name: X; Type: Y" comment.
// SET statements are skipped — they are session-config hints that are often
// unrecognised by non-standard targets (e.g. YugabyteDB rejects
// "SET transaction_timeout = 0" from PG17 dumps).
func parsePgDumpBlocks(data []byte) []ddlBlock {
	relevant := map[string]bool{
		"INDEX": true, "UNIQUE INDEX": true,
		"INDEX ATTACH":  true, // a partition's index joining its parent's (#320)
		"FK CONSTRAINT": true, "CONSTRAINT": true,
		"TRIGGER": true, "RULE": true,
		"SEQUENCE SET": false, // skip — data-level, not schema
	}

	var blocks []ddlBlock
	var cur ddlBlock
	var sqlBuf strings.Builder
	inSQL := false

	flush := func() {
		sql := strings.TrimSpace(sqlBuf.String())
		if cur.Name != "" && sql != "" && relevant[cur.Type] {
			cur.SQL = sql
			blocks = append(blocks, cur)
		}
		cur = ddlBlock{}
		sqlBuf.Reset()
		inSQL = false
	}

	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := scanner.Text()
		trimmed := strings.TrimSpace(line)

		// Block header: "-- Name: X; Type: Y; Schema: Z; Owner: W"
		if strings.HasPrefix(trimmed, "-- Name:") {
			flush()
			obj, ok := parsePgDumpHeader(trimmed)
			if ok {
				cur = ddlBlock{Name: obj.Name, Type: obj.Type, Schema: obj.Schema}
			}
			continue
		}

		// Skip comment lines (including the "-- " separator lines).
		if strings.HasPrefix(trimmed, "--") || trimmed == "" {
			continue
		}

		// Skip SET statements and psql metacommands — these are session-config
		// hints or client-only commands. SET is unrecognised by some targets
		// (e.g. YugabyteDB rejects "SET transaction_timeout = 0" from PG17
		// dumps). Lines starting with "\" are psql metacommands (\connect,
		// \encoding, etc.) that are only valid inside psql; sent to a direct
		// database connection they produce a syntax error.
		if strings.HasPrefix(trimmed, "SET ") ||
			strings.HasPrefix(trimmed, `\`) ||
			strings.HasPrefix(trimmed, "SELECT pg_catalog.set_config(") {
			continue
		}

		// Accumulate SQL content.
		inSQL = true
		sqlBuf.WriteString(line)
		sqlBuf.WriteByte('\n')
		_ = inSQL
	}
	flush()
	return blocks
}

// parsePgDumpHeader parses a "-- Name: X; Type: Y; Schema: Z; Owner: W" line.
func parsePgDumpHeader(line string) (pgDumpObject, bool) {
	line = strings.TrimPrefix(line, "-- ")
	var obj pgDumpObject
	for _, field := range strings.Split(line, "; ") {
		k, v, ok := strings.Cut(field, ": ")
		if !ok {
			continue
		}
		switch k {
		case "Name":
			obj.Name = v
		case "Type":
			obj.Type = v
		case "Schema":
			obj.Schema = v
		}
	}
	return obj, obj.Name != "" && obj.Type != ""
}

// pgDumpObject is a named DDL object extracted from a pg_dump header comment.
type pgDumpObject struct {
	Name, Type, Schema string
}

// runPgDumpPsql runs pg_dump with the given args and pipes its output into psql.
// Used for pre-data (plain SQL piped to psql with ON_ERROR_STOP=off).
func (e *Engine) runPgDumpPsql(ctx context.Context, dumpArgs []string, src, tgt adapters.ConnectionConfig) (bool, error) {
	dumpCmd := exec.CommandContext(ctx, "pg_dump", dumpArgs...)
	dumpCmd.Env = withPGPassword(src)
	var dumpOut, dumpErr bytes.Buffer
	dumpCmd.Stdout = &dumpOut
	dumpCmd.Stderr = &dumpErr
	if err := dumpCmd.Run(); err != nil {
		return false, fmt.Errorf("pg_dump: %w: %s", err, strings.TrimSpace(dumpErr.String()))
	}

	psqlArgs := []string{"--set", "ON_ERROR_STOP=off", "--quiet", pgConnStr(tgt)}
	psqlCmd := exec.CommandContext(ctx, "psql", psqlArgs...)
	psqlCmd.Env = withPGPassword(tgt)
	psqlCmd.Stdin = &dumpOut
	var psqlErr bytes.Buffer
	psqlCmd.Stderr = &psqlErr
	if err := psqlCmd.Run(); err != nil {
		return false, fmt.Errorf("psql schema restore: %w: %s", err, strings.TrimSpace(psqlErr.String()))
	}
	return true, nil
}

// pgConnStr returns the connection string for pg_dump / psql / sql.Open.
func pgConnStr(cfg adapters.ConnectionConfig) string {
	if cfg.DSN != "" {
		// pg_dump and psql know postgres:// URLs, not yugabyte://.
		for _, scheme := range []string{"yugabyte://", "yugabytedb://"} {
			if len(cfg.DSN) > len(scheme) && strings.EqualFold(cfg.DSN[:len(scheme)], scheme) {
				return "postgres://" + cfg.DSN[len(scheme):]
			}
		}
		return cfg.DSN
	}
	if cfg.Port == 0 && cfg.Type == adapters.TypeYugabyte {
		cfg.Port = 5433
	}
	var b strings.Builder
	b.WriteString("postgres://")
	if cfg.Username != "" {
		b.WriteString(cfg.Username)
		if cfg.Password != "" {
			b.WriteString(":" + cfg.Password)
		}
		b.WriteString("@")
	}
	host := cfg.Host
	if host == "" {
		host = "localhost"
	}
	b.WriteString(host)
	if cfg.Port != 0 {
		b.WriteString(fmt.Sprintf(":%d", cfg.Port))
	}
	if cfg.Database != "" {
		b.WriteString("/" + cfg.Database)
	}
	if cfg.SSLMode != "" {
		b.WriteString("?sslmode=" + cfg.SSLMode)
	}
	return b.String()
}

// withPGPassword returns the current environment plus PGPASSWORD when set.
func withPGPassword(cfg adapters.ConnectionConfig) []string {
	env := os.Environ()
	if cfg.Password != "" {
		env = append(env, "PGPASSWORD="+cfg.Password)
	}
	return env
}

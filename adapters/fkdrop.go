package adapters

import "context"

// ForeignKeyDropper is implemented by targets that enforce foreign keys
// (PostgreSQL, MySQL; SQLite connections leave them off). A truncate-mode
// rerun keeps the target's tables, foreign keys included, so rows copied
// in any other order than parents first are refused, and PostgreSQL won't
// even truncate a referenced table (#192). The engine therefore drops the
// source's foreign keys among the tables it copies before emptying them and
// recreates them after the copy, as a first run creates them.
type ForeignKeyDropper interface {
	// DropForeignKeys drops table's foreign keys of these names, those it
	// has; a name it doesn't have is no error.
	DropForeignKeys(ctx context.Context, table string, names []string) error
}

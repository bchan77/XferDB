package adapters

import "context"

// Extensions (#311). A PostgreSQL schema can use what an extension
// provides: an index's operator class (gin_trgm_ops from pg_trgm, a gist
// index on a scalar from btree_gist), a column's type (citext, vector).
// pg_dump's pre-data creates the source's extensions; when the adapters
// make the target schema, the engine creates them first.

// Extension is an extension installed on the source.
type Extension struct {
	Name   string
	Schema string // the schema its objects live in
}

// ExtensionSource is implemented by sources that can list their
// extensions.
type ExtensionSource interface {
	Extensions(ctx context.Context) ([]Extension, error)
}

// ExtensionCreator is implemented by targets that can create them.
type ExtensionCreator interface {
	// CreateExtensions creates each extension the target doesn't have,
	// in its source schema. One the server can't create (not installed
	// there, needs shared_preload_libraries, not allowed) is returned in
	// skipped with the reason, not as an error: only what uses it fails.
	CreateExtensions(ctx context.Context, exts []Extension) (skipped []string, err error)
}

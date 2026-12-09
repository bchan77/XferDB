package adapters

// PostgresPlatformSchemas are schemas a PostgreSQL server image makes for
// itself at startup, in every database (#317): Spilo and the KubeBlocks
// images built on it make metric_helpers (bloat and pg_stat_statements
// views, which differ between PostgreSQL versions) and user_management
// (role helper functions). Like pg_catalog, they belong to the server, not
// to the data: a whole-database source doesn't list their tables or
// objects, a target's inventory leaves out the ones its own image made, and
// the pg_dump schema copy excludes them. A connection whose own schema is
// one of them still migrates it.
var PostgresPlatformSchemas = []string{"metric_helpers", "user_management"}

// Package registry maps adapter type strings to concrete implementations
// and parses connection strings into ConnectionConfig values.
// It is a separate package to avoid the import cycle that would arise if
// adapters/ imported its own sub-packages.
package registry

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	mongoadapter "gitea.homelab.local/nextdevops/XferDB/adapters/mongo"
	"gitea.homelab.local/nextdevops/XferDB/adapters/mysql"
	"gitea.homelab.local/nextdevops/XferDB/adapters/oracle"
	"gitea.homelab.local/nextdevops/XferDB/adapters/postgres"
	"gitea.homelab.local/nextdevops/XferDB/adapters/sqlite"
	"gitea.homelab.local/nextdevops/XferDB/cdc"
)

// YugabyteDB (its PostgreSQL-compatible YSQL API) runs the postgres
// adapter, which tells the two apart by ConnectionConfig.Type where they
// differ (#158).
var sourceFactories = map[string]func() adapters.SourceAdapter{
	"postgres": postgres.NewSource,
	"yugabyte": postgres.NewSource,
	"mysql":    mysql.NewSource,
	"mariadb":  mysql.NewSource, // the mysql adapter, MariaDB flavour (#100)
	"sqlite":   sqlite.NewSource,
	"mongodb":  mongoadapter.NewSource,
	"oracle":   oracle.NewSource, // a source only (#190)
}

var targetFactories = map[string]func() adapters.TargetAdapter{
	"postgres": postgres.NewTarget,
	"yugabyte": postgres.NewTarget,
	"mysql":    mysql.NewTarget,
	"mariadb":  mysql.NewTarget,
	"sqlite":   sqlite.NewTarget,
	// MongoDB is source-only for this feature; no mongo target adapter planned
}

// changeSourceFactories are the source types a live migration (#102) can
// stream changes from. YugabyteDB streams through the postgres change
// source, with hybrid-time positions and heartbeats (#158).
var changeSourceFactories = map[string]func(ctx context.Context, cfg adapters.ConnectionConfig, stream string) (cdc.ChangeSource, error){
	"postgres": newPostgresChangeSource,
	"yugabyte": newPostgresChangeSource,
	"mongodb":  newMongoChangeSource,
	"oracle":   newOracleChangeSource,
}

func newOracleChangeSource(ctx context.Context, cfg adapters.ConnectionConfig, stream string) (cdc.ChangeSource, error) {
	return oracle.NewChangeSource(ctx, cfg, stream)
}

func newMongoChangeSource(ctx context.Context, cfg adapters.ConnectionConfig, stream string) (cdc.ChangeSource, error) {
	return mongoadapter.NewChangeSource(ctx, cfg, stream)
}

func newPostgresChangeSource(ctx context.Context, cfg adapters.ConnectionConfig, stream string) (cdc.ChangeSource, error) {
	return postgres.NewChangeSource(ctx, cfg, stream)
}

// typeAliases are other names in common use for a registered type: libpq's
// own URI scheme is postgresql://, and sqlite3 is SQLite's CLI and file
// extension (#258). NormalizeType maps them onto the registered name.
var typeAliases = map[string]string{
	"postgresql": "postgres",
	"sqlite3":    "sqlite",
}

// NormalizeType returns the registered adapter type for t: lower-cased, with
// an alias replaced by the name it stands for. Unknown names are returned
// lower-cased, for the caller to reject.
func NormalizeType(t string) string {
	t = strings.ToLower(t)
	if canonical, ok := typeAliases[t]; ok {
		return canonical
	}
	return t
}

// SupportsLive reports whether a source type can be live-migrated.
func SupportsLive(sourceType string) bool {
	_, ok := changeSourceFactories[sourceType]
	return ok
}

// NewChangeSource connects a live migration's change stream to cfg.
func NewChangeSource(ctx context.Context, cfg adapters.ConnectionConfig, stream string) (cdc.ChangeSource, error) {
	factory, ok := changeSourceFactories[cfg.Type]
	if !ok {
		return nil, fmt.Errorf("live migration from %s isn't supported yet (supported: postgres, yugabyte, mongodb, oracle)", cfg.Type)
	}
	return factory(ctx, cfg, stream)
}

// NewSource returns a SourceAdapter for the given adapter type string.
func NewSource(adapterType string) (adapters.SourceAdapter, error) {
	factory, ok := sourceFactories[NormalizeType(adapterType)]
	if !ok {
		return nil, fmt.Errorf("unsupported source adapter %q (supported: %s)",
			adapterType, supportedTypes())
	}
	return factory(), nil
}

// NewTarget returns a TargetAdapter for the given adapter type string.
func NewTarget(adapterType string) (adapters.TargetAdapter, error) {
	factory, ok := targetFactories[NormalizeType(adapterType)]
	if !ok {
		return nil, fmt.Errorf("unsupported target adapter %q (supported: %s)",
			adapterType, supportedTypes())
	}
	return factory(), nil
}

// ParseConnectionString parses a DSN into a ConnectionConfig.
//
// Supported formats:
//
//	postgres://user:pass@host:5432/dbname?sslmode=require (or postgresql://)
//	yugabyte://user:pass@host:5433/dbname (YugabyteDB YSQL)
//	mysql://user:pass@host:3306/dbname
//	mariadb://user:pass@host:3306/dbname
//	sqlite:///absolute/path/to/file.db
//	mongodb://user:pass@host:27017/dbname?replicaSet=rs0&authSource=admin
//	mongodb+srv://user:pass@cluster.example.net/dbname
//
// MongoDB URIs are stored verbatim in ConnectionConfig.DSN and are never
// decomposed into individual fields. See parseMongoDBConnectionString for
// the rationale.
func ParseConnectionString(dsn string) (adapters.ConnectionConfig, error) {
	// MongoDB URIs must be detected before the generic factory-scheme check
	// because (a) mongodb+srv is not a registered type name and (b) these
	// URIs must not be decomposed — see parseMongoDBConnectionString.
	lower := strings.ToLower(dsn)
	if strings.HasPrefix(lower, "mongodb://") || strings.HasPrefix(lower, "mongodb+srv://") {
		return parseMongoDBConnectionString(dsn)
	}

	u, err := url.Parse(dsn)
	if err != nil {
		return adapters.ConnectionConfig{}, fmt.Errorf("invalid connection string: %w", err)
	}

	scheme := NormalizeType(u.Scheme)
	if _, ok := sourceFactories[scheme]; !ok {
		return adapters.ConnectionConfig{}, fmt.Errorf("unknown scheme %q in connection string (supported: %s)",
			strings.ToLower(u.Scheme), supportedTypes())
	}

	cfg := adapters.ConnectionConfig{
		Type: scheme,
		Host: u.Hostname(),
	}

	if u.User != nil {
		cfg.Username = u.User.Username()
		cfg.Password, _ = u.User.Password()
	}

	if portStr := u.Port(); portStr != "" {
		port, err := strconv.Atoi(portStr)
		if err != nil {
			return adapters.ConnectionConfig{}, fmt.Errorf("invalid port %q: %w", portStr, err)
		}
		cfg.Port = port
	}

	if scheme == "sqlite" {
		// sqlite:///path/to/file.db → u.Path is /path/to/file.db
		cfg.Database = u.Path
		cfg.DSN = u.Path
	} else {
		cfg.Database = strings.TrimPrefix(u.Path, "/")
		cfg.DSN = dsn
		if sslMode := u.Query().Get("sslmode"); sslMode != "" {
			cfg.SSLMode = sslMode
		}
	}

	return cfg, nil
}

// parseMongoDBConnectionString handles mongodb:// and mongodb+srv:// URIs.
//
// Why we do not decompose the URI:
//
// MongoDB connection strings carry options that have no equivalent field in
// ConnectionConfig: multiple hosts (replica sets), replicaSet, authSource,
// readPreference, write concern, and the mongodb+srv scheme which triggers a
// DNS SRV lookup inside the driver. Breaking the URI apart and reassembling it
// later would silently drop these options.
//
// The MongoDB Go driver accepts the full URI directly via
// options.Client().ApplyURI(uri), so the adapter reads cfg.DSN and passes it
// straight through — no reconstruction needed.
//
// We only extract Database from the URI path so that commands like
// `xferdb project list` can display a human-readable database name without
// exposing the full URI (which may contain credentials).
func parseMongoDBConnectionString(dsn string) (adapters.ConnectionConfig, error) {
	cfg := adapters.ConnectionConfig{
		Type: "mongodb",
		DSN:  dsn, // full URI passed to the driver unchanged via ApplyURI
	}

	// Extract database name from the path for display only. Not url.Parse:
	// it rejects userinfo the driver accepts, and the driver is what reports
	// a malformed URI, when it connects.
	cfg.Database = mongoadapter.DatabaseFromURI(dsn)

	return cfg, nil
}

// SupportedAdapters returns the registered adapter type names, sorted: an
// error message listing them reads the same from one run to the next.
func SupportedAdapters() []string {
	types := make([]string, 0, len(sourceFactories))
	for k := range sourceFactories {
		types = append(types, k)
	}
	sort.Strings(types)
	return types
}

func supportedTypes() string {
	return strings.Join(SupportedAdapters(), ", ")
}

// InferTypeFromDSN extracts the adapter type from a DSN scheme.
// Returns an empty string if the DSN is empty or the scheme is unrecognized.
func InferTypeFromDSN(dsn string) string {
	if dsn == "" {
		return ""
	}
	lower := strings.ToLower(dsn)
	if strings.HasPrefix(lower, "mongodb://") || strings.HasPrefix(lower, "mongodb+srv://") {
		return "mongodb"
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return ""
	}
	scheme := NormalizeType(u.Scheme)
	if _, ok := sourceFactories[scheme]; ok {
		return scheme
	}
	return ""
}

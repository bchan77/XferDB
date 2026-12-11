package engine

import (
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// A run of some tables never takes the pg_dump path: its sections cover the
// whole schema, and --recreate-schema's --clean emptied tables the run
// never selected (PostgreSQL to PostgreSQL, --tables orders: notes 700 -> 0).
func TestNativeSchemaNotForATableSubset(t *testing.T) {
	project := func(tables ...string) *adapters.Project {
		return &adapters.Project{
			SourceConfig:   adapters.ConnectionConfig{Type: "postgres"},
			TargetConfig:   adapters.ConnectionConfig{Type: "postgres"},
			TransferConfig: adapters.TransferConfig{Tables: tables},
		}
	}
	if nativeSchemaFor(project("orders"), nil) {
		t.Error("--tables orders: native schema, want CreateTable")
	}
	if !hasPgTools() {
		t.Skip("pg_dump/psql not on PATH: the whole-schema case can't take the native path here")
	}
	if !nativeSchemaFor(project(), nil) {
		t.Error("every table: want native schema")
	}
}

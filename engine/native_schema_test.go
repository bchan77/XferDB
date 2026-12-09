package engine

import (
	"reflect"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

func TestPgDumpSchemaArgs(t *testing.T) {
	pg := func(schema string) adapters.ConnectionConfig {
		return adapters.ConnectionConfig{Type: "postgres", Schema: schema}
	}
	// A whole-database dump leaves out the server image's schemas (#317).
	platform := []string{`--exclude-schema="metric_helpers"`, `--exclude-schema="user_management"`}
	for _, c := range []struct {
		src, tgt string
		args     []string
		ok       bool
	}{
		{"", "", platform, true},       // all schemas into the same layout
		{"", "public", platform, true}, // public is the default own schema
		{"loadtest", "loadtest", []string{`--schema="loadtest"`}, true},
		{`we"ird`, `we"ird`, []string{`--schema="we""ird"`}, true},
		{"loadtest", "", nil, false}, // bare names would land in public
		{"", "staging", nil, false},  // public tables would land in public, not staging
	} {
		args, ok := pgDumpSchemaArgs(pg(c.src), pg(c.tgt))
		if ok != c.ok || !reflect.DeepEqual(args, c.args) {
			t.Errorf("src %q tgt %q: %v %v, want %v %v", c.src, c.tgt, args, ok, c.args, c.ok)
		}
	}
}

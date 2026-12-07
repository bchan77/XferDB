package mysql

import (
	"strings"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// LOAD DATA reads JSON columns (MySQL json, or PostgreSQL json/jsonb that
// map to it) into variables converted from text; others are listed plainly
// (#254).
func TestLoadDataColumns(t *testing.T) {
	cols := []adapters.ColumnDef{{Name: "id", Type: "int"}, {Name: "j", Type: "jsonb"}, {Name: "b", Type: "longblob"}, {Name: "k", Type: "JSON"}}
	list, set := loadDataColumns(cols, false)
	if got := strings.Join(list, ", "); got != "`id`, @xferdb_c1, `b`, @xferdb_c3" {
		t.Errorf("list = %s", got)
	}
	if want := " SET `j` = CONVERT(@xferdb_c1 USING utf8mb4), `k` = CONVERT(@xferdb_c3 USING utf8mb4)"; set != want {
		t.Errorf("SET = %q, want %q", set, want)
	}
	list, set = loadDataColumns(cols[:1], false)
	if strings.Join(list, ", ") != "`id`" || set != "" {
		t.Errorf("no JSON: %v %q", list, set)
	}
}

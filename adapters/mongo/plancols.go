package mongo

import (
	"strings"

	"gitea.homelab.local/nextdevops/XferDB/state"
)

// columnRows returns the plan rows of one collection that are target
// columns: not skipped, not flattened (a flattened field's children are the
// columns), and not inside a field kept whole. A child of a field stored as
// jsonb, or of one skipped, is part of that field's value (or of nothing):
// convertDoc only reaches a child through a flattened parent, so a column
// for it would always be NULL (#270). A dotted name with no parent row in
// the plan stays a column: it may be a literal dotted key (#117).
func columnRows(rows []state.SchemaPlanRow) []state.SchemaPlanRow {
	strategy := make(map[string]string, len(rows))
	for _, r := range rows {
		strategy[r.FieldName] = r.Strategy
	}
	var out []state.SchemaPlanRow
	for _, r := range rows {
		if r.Strategy == "skip" || r.Strategy == "flatten" || insideKeptField(r.FieldName, strategy) {
			continue
		}
		out = append(out, r)
	}
	return out
}

// insideKeptField reports whether one of field's ancestors is in the plan
// with a strategy other than flatten.
func insideKeptField(field string, strategy map[string]string) bool {
	for i := strings.LastIndexByte(field, '.'); i > 0; i = strings.LastIndexByte(field[:i], '.') {
		if s, ok := strategy[field[:i]]; ok && s != "flatten" {
			return true
		}
	}
	return false
}

package engine

import "gitea.homelab.local/nextdevops/XferDB/adapters"

// indexDefinitions keeps or drops the PostgreSQL index definitions the
// postgres family's source reports (#311, adapters.IndexDef.Definition).
// Only a PostgreSQL target of a PostgreSQL source creates indexes from
// them: their methods, operator classes and functions are the source
// server's, and YugabyteDB names its methods otherwise (lsm, ybgin), as do
// other databases. Without them an index is its plain key columns, as
// before; one on expressions only has none and is left out. tables is
// returned as a copy when anything changes.
func indexDefinitions(src, tgt string, tables []adapters.TableSchema) []adapters.TableSchema {
	if src == adapters.TypePostgres && tgt == adapters.TypePostgres {
		return tables
	}
	var out []adapters.TableSchema
	for i, t := range tables {
		changed := false
		for _, ix := range t.Indexes {
			if ix.Definition != "" {
				changed = true
				break
			}
		}
		if !changed {
			continue
		}
		if out == nil {
			out = append([]adapters.TableSchema(nil), tables...)
		}
		var keep []adapters.IndexDef
		for _, ix := range t.Indexes {
			ix.Definition = ""
			if len(ix.Columns) > 0 {
				keep = append(keep, ix)
			}
		}
		out[i].Indexes = keep
	}
	if out == nil {
		return tables
	}
	return out
}

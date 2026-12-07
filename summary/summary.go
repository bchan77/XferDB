// Package summary compares a migration's source and target object by
// object (GET /migrations/:id/summary): for each kind of object, how many
// the source has, how many the target has, and which of the source's the
// target lacks. Matching is by name, ignoring case, so it holds whatever
// created the target's objects (XferDB's copy, pg_dump, or the user).
package summary

import (
	"strings"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// MaxNames caps each list of names kept per kind; counts stay exact.
const MaxNames = 200

// Inventories is what a summary keeps of one capture: both sides' objects
// compared. A side whose inventory failed has its error and no counts.
type Inventories struct {
	CapturedAt  time.Time `json:"captured_at"`
	SourceType  string    `json:"source_type"`
	TargetType  string    `json:"target_type"`
	SourceError string    `json:"source_error,omitempty"`
	TargetError string    `json:"target_error,omitempty"`
	Objects     []Object  `json:"objects"`
}

// Object is one kind of object on both sides.
type Object struct {
	Kind string `json:"kind"`
	// Source and Target count the kind on each side; nil when that side
	// has no such kind (SQLite has no functions) or wasn't inventoried.
	Source *int `json:"source"`
	Target *int `json:"target"`
	// Missing counts the source's objects the target lacks, NotSelected
	// those of tables this migration didn't copy (left out of Missing).
	Missing     int `json:"missing"`
	NotSelected int `json:"not_selected,omitempty"`
	// Copied reports whether XferDB creates this kind on the target;
	// others (views, functions, triggers…) are left for the user.
	Copied bool `json:"copied"`
	// NoTargetKind is set when the target's database has no such kind of
	// object at all (MySQL has no sequences or schemas): nothing can be
	// missing, there is nothing to put them in.
	NoTargetKind bool     `json:"no_target_kind,omitempty"`
	SourceNames  []string `json:"source_names,omitempty"`
	MissingNames []string `json:"missing_names,omitempty"`
	// Truncated is set when a name list was cut at MaxNames.
	Truncated bool `json:"truncated,omitempty"`
}

// copiedKinds are the kinds XferDB itself creates on a target. A
// PostgreSQL→PostgreSQL copy through pg_dump creates more (types,
// functions, views…); the comparison shows that, as nothing is missing.
var copiedKinds = map[string]bool{
	adapters.KindSchema:     true,
	adapters.KindTable:      true,
	adapters.KindPrimaryKey: true,
	adapters.KindIndex:      true,
	adapters.KindForeignKey: true,
	adapters.KindCheck:      true,
}

// tableScoped are the kinds named "table.object" (a primary key is named
// by its table).
var tableScoped = map[string]bool{
	adapters.KindIndex:      true,
	adapters.KindForeignKey: true,
	adapters.KindCheck:      true,
	adapters.KindTrigger:    true,
}

// Compare compares src with tgt (either may be nil: not inventoried), one
// Object per kind the source has. With selected set (the tables the
// migration copied), a table outside it, and its objects, count as
// NotSelected rather than Missing. renamed maps tables the migration
// renamed (#106, TransferConfig.RenameTables) to their target names: their
// objects are looked for under that name.
func Compare(src, tgt *adapters.Inventory, selected map[string]bool, renamed map[string]string) []Object {
	targetName := renamer(renamed)
	var out []Object
	for _, kind := range adapters.InventoryKinds {
		srcNames, inSrc := names(src, kind)
		tgtNames, inTgt := names(tgt, kind)
		if !inSrc {
			continue // the target's own kinds aren't the migration's
		}
		o := Object{Kind: kind, Copied: copiedKinds[kind]}
		n := len(srcNames)
		o.Source = &n
		o.SourceNames, o.Truncated = capNames(srcNames)
		if inTgt {
			n := len(tgtNames)
			o.Target = &n
		}
		o.NoTargetKind = tgt != nil && !inTgt
		if inTgt {
			have := make(map[string]bool, len(tgtNames))
			for _, n := range tgtNames {
				have[strings.ToLower(n)] = true
			}
			var missing []string
			for _, n := range srcNames {
				if have[strings.ToLower(targetName(kind, n))] {
					continue
				}
				if selected != nil && ownedByTable(kind) && !selected[strings.ToLower(tableOf(kind, n))] {
					o.NotSelected++
					continue
				}
				missing = append(missing, n)
			}
			o.Missing = len(missing)
			var cut bool
			o.MissingNames, cut = capNames(missing)
			o.Truncated = o.Truncated || cut
		}
		out = append(out, o)
	}
	return out
}

// renamer returns what an object of a source table is called on the
// target once its table is renamed.
func renamer(renamed map[string]string) func(kind, name string) string {
	key := func(t string) string { return strings.TrimPrefix(strings.ToLower(t), "public.") }
	to := make(map[string]string, len(renamed))
	for from, t := range renamed {
		to[key(from)] = t
	}
	return func(kind, name string) string {
		if len(to) == 0 || !ownedByTable(kind) {
			return name
		}
		table := tableOf(kind, name)
		t, ok := to[key(table)]
		if !ok {
			return name
		}
		return t + name[len(table):]
	}
}

// ownedByTable reports whether kind's objects belong to one table, so a
// table the migration didn't select takes them out of Missing too.
func ownedByTable(kind string) bool {
	return kind == adapters.KindTable || kind == adapters.KindPrimaryKey || tableScoped[kind]
}

// tableOf returns the table an object of kind named name belongs to.
func tableOf(kind, name string) string {
	if tableScoped[kind] {
		if i := strings.LastIndexByte(name, '.'); i > 0 {
			return name[:i]
		}
	}
	return name
}

func names(inv *adapters.Inventory, kind string) ([]string, bool) {
	if inv == nil {
		return nil, false
	}
	n, ok := inv.Objects[kind]
	return n, ok
}

func capNames(names []string) ([]string, bool) {
	if len(names) > MaxNames {
		return append([]string(nil), names[:MaxNames]...), true
	}
	return names, false
}

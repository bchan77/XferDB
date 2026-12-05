package adapters

import (
	"context"
	"sort"
)

// Object kinds a database inventory counts, in the order a summary lists
// them. Objects that belong to a table (indexes, keys, constraints,
// triggers) are named "table.object", so two tables' objects of one name
// stay apart and a source's objects can be matched with the target's.
const (
	KindSchema           = "schema"
	KindTable            = "table" // MongoDB: collections
	KindView             = "view"
	KindMaterializedView = "materialized_view"
	KindPrimaryKey       = "primary_key"
	KindIndex            = "index" // secondary indexes, unique ones included
	KindForeignKey       = "foreign_key"
	KindCheck            = "check"
	KindTrigger          = "trigger"
	KindSequence         = "sequence"
	KindFunction         = "function"
	KindProcedure        = "procedure"
	KindPackage          = "package"
	KindType             = "type" // enums, composite types, domains, object types
	KindExtension        = "extension"
	KindEvent            = "event"
	KindSynonym          = "synonym"
)

// InventoryKinds lists every kind in summary order.
var InventoryKinds = []string{
	KindSchema, KindTable, KindView, KindMaterializedView, KindPrimaryKey, KindIndex,
	KindForeignKey, KindCheck, KindTrigger, KindSequence, KindFunction, KindProcedure,
	KindPackage, KindType, KindExtension, KindEvent, KindSynonym,
}

// Inventory is the objects of a database (the part a connection migrates:
// its schema, or every non-system schema), by kind. A kind the database
// has no such thing as is left out; one it has none of is present and
// empty.
type Inventory struct {
	Objects map[string][]string `json:"objects"`
}

// Add records objects of kind; Add with no names records that the
// database has the kind but none of it.
func (inv *Inventory) Add(kind string, names ...string) {
	if inv.Objects == nil {
		inv.Objects = map[string][]string{}
	}
	if _, ok := inv.Objects[kind]; !ok {
		inv.Objects[kind] = []string{}
	}
	inv.Objects[kind] = append(inv.Objects[kind], names...)
}

// Sort orders each kind's names.
func (inv *Inventory) Sort() {
	for _, names := range inv.Objects {
		sort.Strings(names)
	}
}

// InventoryLister is a source or target that can list its objects for a
// migration's summary (GET /migrations/:id/summary).
type InventoryLister interface {
	Inventory(ctx context.Context) (*Inventory, error)
}

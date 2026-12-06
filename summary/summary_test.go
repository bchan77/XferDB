package summary

import (
	"fmt"
	"reflect"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

func inv(objects map[string][]string) *adapters.Inventory {
	i := &adapters.Inventory{}
	for k, names := range objects {
		i.Add(k, names...)
	}
	return i
}

func byKind(objs []Object) map[string]Object {
	m := map[string]Object{}
	for _, o := range objs {
		m[o.Kind] = o
	}
	return m
}

func TestCompare(t *testing.T) {
	src := inv(map[string][]string{
		adapters.KindTable:      {"customers", "orders", "audit_log"},
		adapters.KindPrimaryKey: {"customers", "orders"},
		adapters.KindIndex:      {"orders.orders_customer_idx", "audit_log.audit_at_idx"},
		adapters.KindView:       {"order_totals"},
		adapters.KindFunction:   {"recalc", "Touch"},
		adapters.KindSequence:   {},
	})
	tgt := inv(map[string][]string{
		adapters.KindTable:      {"CUSTOMERS", "orders"}, // case doesn't matter
		adapters.KindPrimaryKey: {"customers", "orders"},
		adapters.KindIndex:      {"orders.orders_customer_idx", "orders.extra_on_target"},
		adapters.KindView:       {},
		adapters.KindEvent:      {"nightly"},
	})
	// audit_log wasn't selected for this migration.
	selected := map[string]bool{"customers": true, "orders": true}
	got := byKind(Compare(src, tgt, selected, nil))

	check := func(kind string, source, target *int, missing, notSelected int, missingNames []string) {
		t.Helper()
		o, ok := got[kind]
		if !ok {
			t.Fatalf("%s: no row", kind)
		}
		if fmt.Sprint(deref(o.Source)) != fmt.Sprint(deref(source)) || fmt.Sprint(deref(o.Target)) != fmt.Sprint(deref(target)) {
			t.Errorf("%s: source %v target %v, want %v %v", kind, deref(o.Source), deref(o.Target), deref(source), deref(target))
		}
		if o.Missing != missing || o.NotSelected != notSelected || !reflect.DeepEqual(o.MissingNames, missingNames) {
			t.Errorf("%s: missing %d %v not selected %d, want %d %v %d", kind, o.Missing, o.MissingNames, o.NotSelected, missing, missingNames, notSelected)
		}
	}
	check(adapters.KindTable, ip(3), ip(2), 0, 1, nil)
	check(adapters.KindPrimaryKey, ip(2), ip(2), 0, 0, nil)
	check(adapters.KindIndex, ip(2), ip(2), 0, 1, nil)
	check(adapters.KindView, ip(1), ip(0), 1, 0, []string{"order_totals"})
	// The target has no functions at all (as MySQL has no sequences):
	// nothing is missing, there is nowhere to put them.
	check(adapters.KindFunction, ip(2), nil, 0, 0, nil)
	if !got[adapters.KindFunction].NoTargetKind || got[adapters.KindView].NoTargetKind {
		t.Error("no_target_kind: set for functions, not for views")
	}
	check(adapters.KindSequence, ip(0), nil, 0, 0, nil)
	// Kinds only the target has aren't the migration's.
	for _, k := range []string{adapters.KindEvent, adapters.KindTrigger} {
		if _, ok := got[k]; ok {
			t.Errorf("%s: a kind the source doesn't have got a row", k)
		}
	}
	if !got[adapters.KindTable].Copied || got[adapters.KindView].Copied {
		t.Error("copied: tables are, views aren't")
	}

	// In summary order.
	var kinds []string
	for _, o := range Compare(src, tgt, selected, nil) {
		kinds = append(kinds, o.Kind)
	}
	want := []string{"table", "view", "primary_key", "index", "sequence", "function"}
	if !reflect.DeepEqual(kinds, want) {
		t.Errorf("order %v, want %v", kinds, want)
	}
}

func TestCompareWithoutTarget(t *testing.T) {
	src := inv(map[string][]string{adapters.KindTable: {"a", "b"}})
	o := byKind(Compare(src, nil, nil, nil))[adapters.KindTable]
	if deref(o.Source) != 2 || o.Target != nil || o.Missing != 0 {
		t.Errorf("got source %d target %v missing %d; a target not inventoried has nothing missing", deref(o.Source), o.Target, o.Missing)
	}
}

func TestCompareCapsNames(t *testing.T) {
	var many []string
	for i := 0; i < MaxNames+50; i++ {
		many = append(many, fmt.Sprintf("f%04d", i))
	}
	o := byKind(Compare(inv(map[string][]string{adapters.KindFunction: many}), inv(map[string][]string{adapters.KindFunction: {}}), nil, nil))[adapters.KindFunction]
	if deref(o.Source) != MaxNames+50 || o.Missing != MaxNames+50 {
		t.Errorf("counts %d/%d, want both %d", deref(o.Source), o.Missing, MaxNames+50)
	}
	if len(o.SourceNames) != MaxNames || len(o.MissingNames) != MaxNames || !o.Truncated {
		t.Errorf("names %d/%d truncated %v, want %d each and truncated", len(o.SourceNames), len(o.MissingNames), o.Truncated, MaxNames)
	}
}

func ip(n int) *int { return &n }

func deref(p *int) int {
	if p == nil {
		return -1
	}
	return *p
}

// A renamed table (#106) and its objects are looked for under the new name.
func TestCompareRenamed(t *testing.T) {
	src := inv(map[string][]string{adapters.KindTable: {"users", "orders"}, adapters.KindIndex: {"users.users_email", "orders.orders_pkey"}})
	tgt := inv(map[string][]string{adapters.KindTable: {"customers", "orders"}, adapters.KindIndex: {"customers.users_email", "orders.orders_pkey"}})
	for _, o := range Compare(src, tgt, nil, map[string]string{"public.Users": "customers"}) {
		if o.Missing != 0 {
			t.Errorf("%s: missing %v", o.Kind, o.MissingNames)
		}
	}
	if o := byKind(Compare(src, tgt, nil, nil))[adapters.KindTable]; o.Missing != 1 {
		t.Errorf("without the rename, users should be missing: %+v", o)
	}
}

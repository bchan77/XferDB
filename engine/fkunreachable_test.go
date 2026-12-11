package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// listingDDLTarget is a ddlTarget whose ListTables returns tables (or err).
type listingDDLTarget struct {
	ddlTarget
	tables []string
	err    error
	lists  int
}

func (t *listingDDLTarget) ListTables(context.Context) ([]adapters.TableSchema, error) {
	t.lists++
	if t.err != nil {
		return nil, t.err
	}
	out := make([]adapters.TableSchema, len(t.tables))
	for i, n := range t.tables {
		out[i] = adapters.TableSchema{Name: n}
	}
	return out, nil
}

// #257: --tables orders,lines without things: orders' key to things can only
// fail after every row is copied, so it is skipped (recorded as such); a key
// to a selected table, a self-reference, and a key to a table the target
// already has are created.
func TestForeignKeyToUnselectedTableIsSkipped(t *testing.T) {
	tgt := &listingDDLTarget{ddlTarget: ddlTarget{busy: map[string]int{}}, tables: []string{"Countries"}}
	eng, db, cleanup := newTestEngine(t, &offsetSource{}, tgt)
	defer cleanup()
	ctx := context.Background()
	tables := []adapters.TableSchema{
		{Name: "orders", ForeignKeys: []adapters.ForeignKey{
			{Name: "orders_thing_fk", Columns: []string{"thing_id"}, RefTable: "things", RefColumns: []string{"id"}},
			{Name: "orders_country_fk", Columns: []string{"cc"}, RefTable: "countries", RefColumns: []string{"code"}},
			{Name: "orders_parent_fk", Columns: []string{"parent"}, RefTable: "orders", RefColumns: []string{"id"}},
		}},
		{Name: "lines", ForeignKeys: []adapters.ForeignKey{
			{Name: "lines_order_fk", Columns: []string{"order_id"}, RefTable: "Orders", RefColumns: []string{"id"}},
		}},
	}
	if err := eng.createPostSchema(ctx, tables, 2); err != nil {
		t.Fatalf("post-schema failed: %v", err)
	}
	ran := strings.Join(tgt.order, ",")
	for _, want := range []string{"fk:orders_country_fk", "fk:orders_parent_fk", "fk:lines_order_fk"} {
		if !strings.Contains(ran, want) {
			t.Errorf("%s not created (ran %s)", want, ran)
		}
	}
	if strings.Contains(ran, "orders_thing_fk") {
		t.Errorf("the key to things ran: %s", ran)
	}
	if tgt.lists != 1 {
		t.Errorf("target listed %d times, want once", tgt.lists)
	}
	steps, _ := db.ListSchemaSteps(ctx, eng.migrationID)
	var skipped []string
	for _, st := range steps {
		if st.Status == "skipped" {
			skipped = append(skipped, st.Name)
			if !strings.Contains(st.Error, "things") || !strings.Contains(st.Error, "didn't select") {
				t.Errorf("skipped step's reason: %q", st.Error)
			}
		}
	}
	if strings.Join(skipped, ",") != "orders_thing_fk" {
		t.Errorf("skipped steps %v, want orders_thing_fk", skipped)
	}
}

// When the target can't be listed, every key is attempted, as before.
func TestForeignKeysKeptWhenTargetCantBeListed(t *testing.T) {
	tgt := &listingDDLTarget{ddlTarget: ddlTarget{busy: map[string]int{}}, err: errors.New("boom")}
	eng, _, cleanup := newTestEngine(t, &offsetSource{}, tgt)
	defer cleanup()
	tables := []adapters.TableSchema{{Name: "orders", ForeignKeys: []adapters.ForeignKey{
		{Name: "orders_thing_fk", Columns: []string{"thing_id"}, RefTable: "things", RefColumns: []string{"id"}}}}}
	if err := eng.createPostSchema(context.Background(), tables, 1); err != nil {
		t.Fatal(err)
	}
	if strings.Join(tgt.order, ",") != "fk:orders_thing_fk" {
		t.Errorf("ran %v, want the key attempted", tgt.order)
	}
}

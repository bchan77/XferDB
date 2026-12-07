package adapters

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseExcludeColumns(t *testing.T) {
	got, err := ParseExcludeColumns([]string{"users.ssn", " users.pw ", "", "app.orders.note"})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{"users": {"ssn", "pw"}, "app.orders": {"note"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for _, bad := range []string{"ssn", ".ssn", "users."} {
		if _, err := ParseExcludeColumns([]string{bad}); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}

func users() TableSchema {
	return TableSchema{
		Name: "users",
		Columns: []ColumnDef{
			{Name: "id", PrimaryKey: true}, {Name: "Email"}, {Name: "ssn"}, {Name: "ssn_note"},
		},
		Indexes: []IndexDef{
			{Name: "users_email", Columns: []string{"Email"}},
			{Name: "users_ssn", Columns: []string{"id", "ssn"}},
		},
		ForeignKeys: []ForeignKey{{Name: "fk_ssn", Columns: []string{"ssn"}, RefTable: "people", RefColumns: []string{"ssn"}}},
		Checks: []CheckConstraint{
			{Name: "ssn_len", Expression: "(length((ssn)::text) = 9)"},
			{Name: "note_len", Expression: "length(ssn_note) < 100"},
		},
	}
}

func TestExcludedFor(t *testing.T) {
	// Table names match as --tables does; column names exactly, else
	// case-insensitively.
	got, err := ExcludedFor(map[string][]string{"public.USERS": {"email", "ssn"}, "other": {"x"}}, users())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, map[string]bool{"Email": true, "ssn": true}) {
		t.Fatalf("got %v", got)
	}
	if got, err := ExcludedFor(map[string][]string{"other": {"x"}}, users()); got != nil || err != nil {
		t.Fatalf("another table's: got %v, %v", got, err)
	}
	for _, c := range []struct {
		cols []string
		msg  string
	}{
		{[]string{"nope", "ssn"}, "no such column"},
		{[]string{"id"}, "primary key"},
		{[]string{"email", "ssn", "ssn_note"}, ""}, // leaves id
	} {
		got, err := ExcludedFor(map[string][]string{"users": c.cols}, users())
		if c.msg == "" {
			if err != nil {
				t.Errorf("%v: %v", c.cols, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), c.msg) {
			t.Errorf("%v: got %v, want %q", c.cols, err, c.msg)
		}
		// The columns that matched come back with the error.
		if c.cols[0] == "nope" && !got["ssn"] {
			t.Errorf("%v: want ssn among the matched, got %v", c.cols, got)
		}
	}
	one := TableSchema{Name: "t", Columns: []ColumnDef{{Name: "a"}, {Name: "b"}}}
	if _, err := ExcludedFor(map[string][]string{"t": {"a", "B"}}, one); err == nil || !strings.Contains(err.Error(), "every column") {
		t.Errorf("all columns: got %v", err)
	}
}

func TestWithoutColumns(t *testing.T) {
	in := users()
	got := WithoutColumns(in, map[string]bool{"ssn": true})
	var cols []string
	for _, c := range got.Columns {
		cols = append(cols, c.Name)
	}
	if !reflect.DeepEqual(cols, []string{"id", "Email", "ssn_note"}) {
		t.Errorf("columns %v", cols)
	}
	if len(got.Indexes) != 1 || got.Indexes[0].Name != "users_email" {
		t.Errorf("indexes %v", got.Indexes)
	}
	if len(got.ForeignKeys) != 0 {
		t.Errorf("foreign keys %v", got.ForeignKeys)
	}
	// ssn_note's check stays: ssn is matched as a whole word.
	if len(got.Checks) != 1 || got.Checks[0].Name != "note_len" {
		t.Errorf("checks %v", got.Checks)
	}
	if len(in.Columns) != 4 || len(in.Indexes) != 2 {
		t.Errorf("the input changed: %+v", in)
	}
}

func TestWithoutReferencesTo(t *testing.T) {
	orders := TableSchema{Name: "orders", ForeignKeys: []ForeignKey{
		{Name: "by_id", Columns: []string{"user_id"}, RefTable: "public.users", RefColumns: []string{"id"}},
		{Name: "by_email", Columns: []string{"user_email"}, RefTable: "public.users", RefColumns: []string{"email"}},
	}}
	got := WithoutReferencesTo(orders, map[string]map[string]bool{"users": {"Email": true}})
	if len(got.ForeignKeys) != 1 || got.ForeignKeys[0].Name != "by_id" {
		t.Errorf("foreign keys %v", got.ForeignKeys)
	}
}

func TestDropColumns(t *testing.T) {
	b := &Batch{Records: []map[string]interface{}{{"id": 1, "ssn": "x"}, {"id": 2}}}
	DropColumns(b, map[string]bool{"ssn": true})
	if !reflect.DeepEqual(b.Records, []map[string]interface{}{{"id": 1}, {"id": 2}}) {
		t.Errorf("records %v", b.Records)
	}
	DropColumns(nil, map[string]bool{"ssn": true})
}

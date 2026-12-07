package adapters

import (
	"reflect"
	"strings"
	"testing"
)

func TestNewRowFilters(t *testing.T) {
	f, err := NewRowFilters(map[string]string{
		"public.Orders": "  WHERE created_at > '2024-01-01'",
		"users":         "status = 'it''s; -- fine' AND (a OR b)",
		"notes":         `"weird;col" = 1 AND x <> -1`,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := RowFilters{"orders": "created_at > '2024-01-01'", "users": "status = 'it''s; -- fine' AND (a OR b)", "notes": `"weird;col" = 1 AND x <> -1`}
	if !reflect.DeepEqual(f, want) {
		t.Fatalf("got %v", f)
	}
	if got := f.From("ORDERS", `"orders"`); got != `(SELECT * FROM "orders" WHERE (created_at > '2024-01-01')) xf` {
		t.Errorf("From: %s", got)
	}
	if got := f.From("other", `"other"`); got != `"other"` {
		t.Errorf("unfiltered From: %s", got)
	}
	if got := RowFilters(nil).From("t", "t"); got != "t" {
		t.Errorf("nil From: %s", got)
	}
	for cond, msg := range map[string]string{
		"":                  "empty",
		"WHERE ":            "empty",
		"1=1; DROP TABLE x": "semicolon",
		"1=1) OR (1=1":      "parentheses",
		"(a = 1":            "parentheses",
		"a = 1 -- rest":     "comments",
		"a = 1 /* x */":     "comments",
		"a = 1 # x":         "comments",
		"a = 'open":         "unterminated",
		`a = "open`:         "unterminated",
	} {
		if _, err := NewRowFilters(map[string]string{"t": cond}); err == nil || !strings.Contains(err.Error(), msg) {
			t.Errorf("%q: got %v, want %q", cond, err, msg)
		}
	}
	if _, err := NewRowFilters(map[string]string{"t": "a", "public.T": "b"}); err == nil {
		t.Error("the same table twice: want an error")
	}
	if u := want.Unknown([]TableSchema{{Name: "public.orders"}, {Name: "users"}}); !reflect.DeepEqual(u, []string{"notes"}) {
		t.Errorf("Unknown: %v", u)
	}
}

func TestParseRowFilters(t *testing.T) {
	got, err := ParseRowFilters([]string{"orders: created_at::date > '2024-01-01'", " app.users :status = 'a:b'"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, map[string]string{"orders": "created_at::date > '2024-01-01'", "app.users": "status = 'a:b'"}) {
		t.Fatalf("got %v", got)
	}
	// No table: the only --tables table.
	got, err = ParseRowFilters([]string{"created_at::date > '2024-01-01'"}, []string{"orders"})
	if err != nil || got["orders"] != "created_at::date > '2024-01-01'" {
		t.Fatalf("got %v, %v", got, err)
	}
	for _, c := range []struct {
		specs, tables []string
	}{
		{[]string{"id > 1"}, nil},
		{[]string{"id > 1"}, []string{"a", "b"}},
		{[]string{"a: x", "a: y"}, nil},
		{[]string{"a:"}, nil},
	} {
		if _, err := ParseRowFilters(c.specs, c.tables); err == nil {
			t.Errorf("%v %v: want an error", c.specs, c.tables)
		}
	}
}

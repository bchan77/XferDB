package adapters

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseRenames(t *testing.T) {
	tables, err := ParseRenameTables([]string{"users=customers", " public.orders = sales "})
	if err != nil || !reflect.DeepEqual(tables, map[string]string{"users": "customers", "public.orders": "sales"}) {
		t.Errorf("tables: %v %v", tables, err)
	}
	for _, bad := range []string{"users", "=x", "users="} {
		if _, err := ParseRenameTables([]string{bad}); err == nil {
			t.Errorf("rename table %q: no error", bad)
		}
	}
	cols, err := ParseRenameColumns([]string{"users.email=mail", "public.orders.qty=quantity"})
	if err != nil || !reflect.DeepEqual(cols, map[string]map[string]string{"users": {"email": "mail"}, "public.orders": {"qty": "quantity"}}) {
		t.Errorf("columns: %v %v", cols, err)
	}
	for _, bad := range []string{"email=mail", "users.=x", ".email=x", "users.email=", "users.email"} {
		if _, err := ParseRenameColumns([]string{bad}); err == nil {
			t.Errorf("rename column %q: no error", bad)
		}
	}
}

func renameSchemas() []TableSchema {
	return []TableSchema{
		{Name: "users", Columns: []ColumnDef{{Name: "id", PrimaryKey: true}, {Name: "Email"}, {Name: "ssn"}},
			Indexes: []IndexDef{{Name: "users_email", Columns: []string{"Email"}, Unique: true}},
			Checks:  []CheckConstraint{{Name: "ssn_len", Expression: `length(ssn) = 3 AND ssn <> 'ssn' AND "Email" LIKE '%@%'`}}},
		{Name: "orders", Columns: []ColumnDef{{Name: "id", PrimaryKey: true}, {Name: "user_email"}},
			ForeignKeys: []ForeignKey{{Name: "fk_user", Columns: []string{"user_email"}, RefTable: "users", RefColumns: []string{"email"}}}},
	}
}

func TestNewRenamesErrors(t *testing.T) {
	for _, c := range []struct {
		tables  map[string]string
		columns map[string]map[string]string
		err     string
	}{
		{map[string]string{"nope": "x"}, nil, "not a table this migration copies"},
		{map[string]string{"users": " "}, nil, "new name is empty"},
		{map[string]string{"users": "ORDERS"}, nil, "would both be"},
		{map[string]string{"users": "t", "orders": "T"}, nil, "would both be"},
		{nil, map[string]map[string]string{"nope": {"a": "b"}}, "not a table this migration copies"},
		{nil, map[string]map[string]string{"users": {"nope": "b"}}, "no such column"},
		{nil, map[string]map[string]string{"users": {"email": ""}}, "new name is empty"},
		{nil, map[string]map[string]string{"users": {"email": "SSN"}}, "would both be"},
	} {
		_, err := NewRenames(c.tables, c.columns, renameSchemas())
		if err == nil || !strings.Contains(err.Error(), c.err) {
			t.Errorf("%v %v: %v, want %q", c.tables, c.columns, err, c.err)
		}
	}
	// Swapping two names is fine; renaming to the same name is nothing.
	r, err := NewRenames(nil, map[string]map[string]string{"users": {"email": "ssn", "ssn": "email"}}, renameSchemas())
	if err != nil || r.Column("users", "Email") != "ssn" || r.Column("users", "ssn") != "email" {
		t.Errorf("swap: %v %v", r, err)
	}
	if r, err := NewRenames(map[string]string{"public.users": "users"}, nil, renameSchemas()); r != nil || err != nil {
		t.Errorf("no-op rename: %v %v", r, err)
	}
}

func TestRenamesSchema(t *testing.T) {
	schemas := renameSchemas()
	r, err := NewRenames(map[string]string{"Users": "customers"},
		map[string]map[string]string{"users": {"email": "Mail Address", "ssn": "tax_id"}, "orders": {"user_email": "customer_mail"}}, schemas)
	if err != nil {
		t.Fatal(err)
	}
	u := r.Schema(schemas[0])
	if u.Name != "customers" || u.Columns[1].Name != "Mail Address" || u.Columns[2].Name != "tax_id" || u.Indexes[0].Columns[0] != "Mail Address" {
		t.Errorf("users: %+v", u)
	}
	want := `length(tax_id) = 3 AND tax_id <> 'ssn' AND "Mail Address" LIKE '%@%'`
	if u.Checks[0].Expression != want {
		t.Errorf("check: %s\nwant   %s", u.Checks[0].Expression, want)
	}
	o := r.Schema(schemas[1])
	fk := o.ForeignKeys[0]
	if o.Name != "orders" || fk.RefTable != "customers" || fk.Columns[0] != "customer_mail" || fk.RefColumns[0] != "Mail Address" {
		t.Errorf("orders: %+v", o)
	}
	if schemas[0].Name != "users" || schemas[0].Columns[1].Name != "Email" || schemas[0].Checks[0].Expression[:10] != "length(ssn" || schemas[1].ForeignKeys[0].RefTable != "users" {
		t.Error("Schema changed the source's schema")
	}
	b := &Batch{Records: []map[string]interface{}{{"id": 1, "Email": "a", "ssn": "1"}, {"id": 2, "Email": nil}}}
	r.RenameBatch(b, "users")
	if !reflect.DeepEqual(b.Records, []map[string]interface{}{{"id": 1, "Mail Address": "a", "tax_id": "1"}, {"id": 2, "Mail Address": nil}}) {
		t.Errorf("batch: %v", b.Records)
	}
	var none *Renames
	if none.Table("users") != "users" || none.Column("users", "x") != "x" || none.Schema(schemas[0]).Name != "users" {
		t.Error("nil renames renamed something")
	}
	one, err := RenamesForTable(map[string]string{"users": "customers", "nope": "x"}, nil, schemas[0])
	if err != nil || one.Table("users") != "customers" {
		t.Errorf("RenamesForTable: %v %v", one, err)
	}
}

func TestRenameInExpr(t *testing.T) {
	for in, want := range map[string]string{
		`a > 0`:                 `b > 0`,
		`"a" > 0 AND a_x > 0`:   `b > 0 AND a_x > 0`,
		`A IN ('a', 'it''s a')`: `b IN ('a', 'it''s a')`,
		`coalesce(a, c) > a`:    `coalesce(b, "C") > b`,
		`a>c`:                   `b>"C"`,
		`'unterminated a`:       `'unterminated a`,
	} {
		if got := renameInExpr(in, map[string]string{"a": "b", "c": "C"}); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
	// Chained renames apply once: a->b and b->c don't make a into c.
	if got := renameInExpr("a < b", map[string]string{"a": "b", "b": "c"}); got != "b < c" {
		t.Errorf("chained: %s", got)
	}
}

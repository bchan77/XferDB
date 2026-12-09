package adapters

import (
	"reflect"
	"testing"
)

func TestDefaultSequences(t *testing.T) {
	pg := func(s string) *string { return &s }
	tables := []TableSchema{
		{Name: "audit.change_log", Columns: []ColumnDef{
			{Name: "id", DefaultValue: pg("nextval('audit.change_log_seq'::regclass)"), DefaultDialect: DialectPostgres},
			{Name: "at", DefaultValue: pg("clock_timestamp()"), DefaultDialect: DialectPostgres},
		}},
		{Name: "invoices", Columns: []ColumnDef{
			// Inside an expression, quoted names, and a repeat.
			{Name: "number", DefaultValue: pg("('INV-'::text || NEXTVAL('finance.invoice_number_seq'::regclass))"), DefaultDialect: DialectPostgres},
			{Name: "b", DefaultValue: pg(`nextval('"My Schema"."it''s_seq"'::regclass)`), DefaultDialect: DialectPostgres},
			{Name: "c", DefaultValue: pg("nextval('audit.change_log_seq'::regclass)"), DefaultDialect: DialectPostgres},
		}},
		{Name: "other", Columns: []ColumnDef{
			// A serial/identity column's sequence is the target's own.
			{Name: "id", DefaultValue: pg("nextval('other_id_seq'::regclass)"), DefaultDialect: DialectPostgres, Identity: true},
			// Not PostgreSQL SQL.
			{Name: "x", DefaultValue: pg("nextval('mysql_seq')"), DefaultDialect: DialectMySQL},
			{Name: "y", DefaultValue: pg("'nextval'")},
		}},
	}
	want := []string{`"My Schema"."it's_seq"`, "audit.change_log_seq", "finance.invoice_number_seq"}
	if got := DefaultSequences(tables); !reflect.DeepEqual(got, want) {
		t.Fatalf("DefaultSequences = %q, want %q", got, want)
	}
}

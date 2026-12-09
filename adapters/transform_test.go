package adapters

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParseTransform(t *testing.T) {
	for _, c := range []struct {
		in   string
		want Transform
		err  string
	}{
		{"sha256", Transform{Kind: TransformSHA256}, ""},
		{" SHA256 ", Transform{Kind: TransformSHA256}, ""},
		{"SHA512", Transform{Kind: TransformSHA512}, ""},
		{"sha512:salt", Transform{}, "takes no value"},
		{"null", Transform{Kind: TransformNull}, ""},
		{"default:unknown", Transform{Kind: TransformDefault, Value: "unknown"}, ""},
		{"default:", Transform{Kind: TransformDefault, Value: ""}, ""},
		{"set:a:b=c", Transform{Kind: TransformSet, Value: "a:b=c"}, ""},
		{"sha256:salt", Transform{}, "takes no value"},
		{"default", Transform{}, "default:<value>"},
		{"upper", Transform{}, "unknown rule"},
	} {
		got, err := ParseTransform(c.in)
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("%q: err %v, want %q", c.in, err, c.err)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%q: got %+v, %v", c.in, got, err)
		}
		if again, _ := ParseTransform(got.String()); again != got {
			t.Errorf("%q: String() %q doesn't parse back", c.in, got.String())
		}
	}
}

func TestParseTransformSpecs(t *testing.T) {
	got, err := ParseTransformSpecs([]string{"users.email=sha256", "public.users.note = default:a=b", "orders.memo=null"})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]map[string]string{"users": {"email": "sha256"}, "public.users": {"note": "default:a=b"}, "orders": {"memo": "null"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v", got)
	}
	for _, bad := range [][]string{{"email=sha256"}, {"users.email"}, {"users.=null"}, {"users.email=upper"}, {"users.email=null", "users.email=sha256"}} {
		if _, err := ParseTransformSpecs(bad); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
}

func TestTransformsFor(t *testing.T) {
	s := TableSchema{Name: "public.Users", Columns: []ColumnDef{
		{Name: "id", Type: "integer", PrimaryKey: true},
		{Name: "Email", Type: "character varying(20)", Nullable: true},
		{Name: "code", Type: "varchar(10)"},
		{Name: "n", Type: "bigint", Nullable: true},
	}, Indexes: []IndexDef{{Name: "users_code", Columns: []string{"code"}, Unique: true}}}

	got, err := TransformsFor(map[string]map[string]string{"users": {"email": "sha256", "n": "default:0"}, "other": {"x": "null"}}, s)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Transform{"Email": {Kind: TransformSHA256}, "n": {Kind: TransformDefault, Value: "0"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %v", got)
	}
	if got, err := TransformsFor(map[string]map[string]string{"other": {"x": "null"}}, s); got != nil || err != nil {
		t.Errorf("no rules: %v %v", got, err)
	}
	for _, c := range []struct {
		col, rule, msg string
	}{
		{"id", "null", "primary key"},
		{"n", "sha256", "text column"},
		{"n", "sha512", "sha512 needs a text column"},
		{"code", "null", "NOT NULL"},
		{"code", "set:x", "unique index users_code"},
		{"code", "default:x", "unique index"},
		{"zz", "null", "no such column"},
	} {
		if _, err := TransformsFor(map[string]map[string]string{"users": {c.col: c.rule}}, s); err == nil || !strings.Contains(err.Error(), c.msg) {
			t.Errorf("%s=%s: err %v, want %q", c.col, c.rule, err, c.msg)
		}
	}
	// code's unique index doesn't stop sha256 or null on it.
	if _, err := TransformsFor(map[string]map[string]string{"users": {"code": "sha256"}}, s); err != nil {
		t.Errorf("sha256 on a unique column: %v", err)
	}
}

func TestWidenForHash(t *testing.T) {
	for in, want := range map[string]string{
		"varchar(20)":           "varchar(64)",
		"character varying(32)": "character varying(64)",
		"VARCHAR2(30 BYTE)":     "VARCHAR2(64 BYTE)",
		"char(10)":              "char(64)",
		"varchar(255)":          "varchar(255)",
		"text":                  "text",
		"nvarchar2(64)":         "nvarchar2(64)",
	} {
		if got := widenForHash(in, 64); got != want {
			t.Errorf("%s: got %s, want %s", in, got, want)
		}
	}
	// sha512's 128 characters (#278).
	for in, want := range map[string]string{
		"varchar(64)":  "varchar(128)",
		"varchar(255)": "varchar(255)",
		"char(128)":    "char(128)",
	} {
		if got := widenForHash(in, hashWidth[TransformSHA512]); got != want {
			t.Errorf("%s: got %s, want %s", in, got, want)
		}
	}
	for typ, want := range map[string]bool{"text": true, "VARCHAR(10)": true, "character varying": true, "longtext": true, "CLOB": true, "integer": false, "jsonb": false, "bytea": false} {
		if isTextType(typ) != want {
			t.Errorf("isTextType(%s) = %v", typ, !want)
		}
	}
}

func TestWithTransforms(t *testing.T) {
	s := TableSchema{Name: "orders", Columns: []ColumnDef{
		{Name: "id", Type: "int", PrimaryKey: true},
		{Name: "email", Type: "varchar(20)"},
		{Name: "user_id", Type: "int"},
	},
		Indexes:     []IndexDef{{Name: "o_email", Columns: []string{"email"}}},
		ForeignKeys: []ForeignKey{{Name: "fk_email", Columns: []string{"email"}, RefTable: "users", RefColumns: []string{"email"}}, {Name: "fk_user", Columns: []string{"user_id"}, RefTable: "users", RefColumns: []string{"id"}}},
		Checks:      []CheckConstraint{{Name: "ck_email", Expression: "email LIKE '%@%'"}, {Name: "ck_id", Expression: "id > 0"}},
	}
	got := WithTransforms(s, map[string]Transform{"email": {Kind: TransformSHA256}})
	if got.Columns[1].Type != "varchar(64)" || s.Columns[1].Type != "varchar(20)" {
		t.Errorf("types: got %s, original now %s", got.Columns[1].Type, s.Columns[1].Type)
	}
	if w := WithTransforms(s, map[string]Transform{"email": {Kind: TransformSHA512}}); w.Columns[1].Type != "varchar(128)" || len(w.ForeignKeys) != 1 {
		t.Errorf("sha512: got %s, %d foreign keys", w.Columns[1].Type, len(w.ForeignKeys))
	}
	if len(got.Indexes) != 1 || len(got.ForeignKeys) != 1 || got.ForeignKeys[0].Name != "fk_user" || len(got.Checks) != 1 || got.Checks[0].Name != "ck_id" {
		t.Errorf("got %+v", got)
	}
}

func TestApplyTransforms(t *testing.T) {
	ts := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	b := &Batch{Records: []map[string]interface{}{
		{"id": 1, "e": "a@x", "b": []byte("a@x"), "t": ts, "d": nil, "s": "keep", "n": "x"},
		{"id": 2, "e": nil, "b": nil, "t": nil, "s": nil},
	}}
	ApplyTransforms(b, map[string]Transform{
		"e": {Kind: TransformSHA256}, "b": {Kind: TransformSHA256}, "t": {Kind: TransformSHA256},
		"d": {Kind: TransformDefault, Value: "dflt"}, "s": {Kind: TransformSet, Value: "S"}, "n": {Kind: TransformNull},
	})
	r0, r1 := b.Records[0], b.Records[1]
	if r0["e"] != r0["b"] || len(r0["e"].(string)) != 64 {
		t.Errorf("string and []byte hash differently: %v %v", r0["e"], r0["b"])
	}
	if r0["t"] != (Transform{Kind: TransformSHA256}).Apply("2024-01-02T03:04:05Z") {
		t.Errorf("time hashed as %v", r0["t"])
	}
	if r0["d"] != "dflt" || r0["s"] != "S" || r0["n"] != nil || r0["id"] != 1 {
		t.Errorf("row 0: %v", r0)
	}
	if r1["e"] != nil || r1["d"] != "dflt" || r1["s"] != "S" || r1["n"] != nil {
		t.Errorf("row 1: %v", r1)
	}
	if _, ok := r1["n"]; !ok {
		t.Error("a missing column wasn't written as NULL")
	}
}

func TestSHA512(t *testing.T) {
	sha := Transform{Kind: TransformSHA512}
	// sha512("abc"), FIPS 180-2's test vector.
	want := "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"
	if got := sha.Apply("abc"); got != want {
		t.Errorf("sha512(abc) = %v", got)
	}
	if got := sha.Apply([]byte("abc")); got != want {
		t.Errorf("sha512([]byte abc) = %v", got)
	}
	if sha.Apply(nil) != nil {
		t.Errorf("NULL hashed")
	}
}

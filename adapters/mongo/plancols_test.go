package mongo

import (
	"context"
	"reflect"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/state"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func nestedPlan() []state.SchemaPlanRow {
	row := func(field, col, typ, strategy string) state.SchemaPlanRow {
		return state.SchemaPlanRow{Collection: "users", FieldName: field, PgColumn: col, PgType: typ, Strategy: strategy, Nullable: true, IsPK: field == "_id"}
	}
	return []state.SchemaPlanRow{
		row("_id", "_id", "integer", "direct"),
		row("email", "email", "text", "direct"),
		row("profile", "profile", "jsonb", "as_jsonb"),
		row("profile.city", "profile_city", "text", "direct"),
		row("profile.geo", "profile_geo", "", "flatten"),
		row("profile.geo.lat", "profile_geo_lat", "double precision", "direct"),
		row("addr", "addr", "", "flatten"),
		row("addr.home", "addr_home", "", "flatten"),
		row("addr.home.city", "addr_home_city", "text", "direct"),
		row("addr.work", "addr_work", "jsonb", "as_jsonb"),
		row("addr.work.city", "addr_work_city", "text", "direct"),
		row("junk", "junk", "text", "skip"),
		row("junk.x", "junk_x", "text", "direct"),
		row("a.b", "a_b", "text", "direct"), // a literal dotted key: no "a" row
	}
}

// #270: a field inside one kept whole (jsonb) or skipped gets no column;
// only flattened parents make their children columns.
func TestColumnRows(t *testing.T) {
	var got []string
	for _, r := range columnRows(nestedPlan()) {
		got = append(got, r.PgColumn)
	}
	want := []string{"_id", "email", "profile", "addr_home_city", "addr_work", "a_b"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("columns %v, want %v", got, want)
	}
}

// The target table GetSchema describes is exactly what ConvertDocument
// fills: no column is always NULL, and no value lacks a column.
func TestSchemaMatchesConvertedDocument(t *testing.T) {
	s := &Source{}
	if err := s.SetPlan(nestedPlan()); err != nil {
		t.Fatal(err)
	}
	schema, err := s.GetSchema(context.Background(), "users")
	if err != nil {
		t.Fatal(err)
	}
	cols := map[string]bool{}
	for _, c := range schema.Columns {
		cols[c.Name] = true
	}
	doc := bson.D{
		{Key: "_id", Value: int32(1)}, {Key: "email", Value: "a@x"},
		{Key: "profile", Value: bson.D{{Key: "city", Value: "c1"}, {Key: "geo", Value: bson.D{{Key: "lat", Value: 1.5}}}}},
		{Key: "addr", Value: bson.D{{Key: "home", Value: bson.D{{Key: "city", Value: "h"}}}, {Key: "work", Value: bson.D{{Key: "city", Value: "w"}}}}},
		{Key: "junk", Value: "j"}, {Key: "a.b", Value: "literal"}, {Key: "unplanned", Value: "u"},
	}
	rec, err := ConvertDocument(doc, nestedPlan(), "_extra")
	if err != nil {
		t.Fatal(err)
	}
	for k := range rec {
		if !cols[k] {
			t.Errorf("value %s=%v has no column", k, rec[k])
		}
	}
	for c := range cols {
		if _, ok := rec[c]; !ok {
			t.Errorf("column %s gets no value from a document that has every field", c)
		}
	}
	c := &ChangeSource{}
	if err := c.SetPlan(nestedPlan()); err != nil {
		t.Fatal(err)
	}
	var schemaCols []string
	for _, col := range schema.Columns {
		schemaCols = append(schemaCols, col.Name)
	}
	if !reflect.DeepEqual(c.columns["users"], schemaCols) {
		t.Errorf("live stream columns %v, snapshot schema %v", c.columns["users"], schemaCols)
	}
}

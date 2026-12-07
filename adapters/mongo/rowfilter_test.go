package mongo

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

func mustFilters(t *testing.T, m map[string]string) adapters.RowFilters {
	t.Helper()
	f, err := adapters.NewRowFilters(m)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// A row filter is parsed as Extended JSON and combined with a read's own
// filter.
func TestWhere(t *testing.T) {
	s := &Source{}
	s.SetRowFilters(mustFilters(t, map[string]string{
		"Items": `{"status": "active", "n": {"$gte": 10}}`,
		"bad":   `status = 'active'`,
		"arr":   `[1, 2]`,
	}))
	own := bson.D{{Key: "_id", Value: bson.D{{Key: "$gt", Value: int32(5)}}}}
	cond := bson.D{{Key: "status", Value: "active"}, {Key: "n", Value: bson.D{{Key: "$gte", Value: int32(10)}}}}

	if got, err := s.where("items", nil); err != nil || !reflect.DeepEqual(got, cond) {
		t.Errorf("no own filter: %v, %v", got, err)
	}
	got, err := s.where("public.items", own)
	if want := (bson.D{{Key: "$and", Value: bson.A{cond, own}}}); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("with own filter: %v, %v", got, err)
	}
	if got, err := s.where("other", own); err != nil || !reflect.DeepEqual(got, own) {
		t.Errorf("unfiltered table: %v, %v", got, err)
	}
	for _, table := range []string{"bad", "arr"} {
		if _, err := s.where(table, nil); err == nil || !strings.Contains(err.Error(), "query document") {
			t.Errorf("%s: err %v", table, err)
		}
	}
	d, err := (&Source{filters: mustFilters(t, map[string]string{"t": `{"at": {"$gte": {"$date": "2024-01-01T00:00:00Z"}}}`})}).rowFilter("t")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := d[0].Value.(bson.D)[0].Value.(bson.DateTime); !ok {
		t.Errorf("$date not read as a date: %#v", d)
	}
}

// Every read of a filtered collection sees only the matching documents:
// counts, ReadBatch paging (across an _id type boundary), StreamTable,
// IntKeyBounds and StreamKeyRange.
//
// Requires a live MongoDB; skipped unless XFERDB_TEST_MONGO_DSN is set.
func TestRowFiltersLive(t *testing.T) {
	dsn := os.Getenv("XFERDB_TEST_MONGO_DSN")
	if dsn == "" {
		t.Skip("XFERDB_TEST_MONGO_DSN not set — skipping MongoDB integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(dsn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	db := client.Database(DatabaseFromURI(dsn))

	coll := fmt.Sprintf("xferdb_it106_%d", time.Now().UnixNano())
	var docs []interface{}
	for i := 0; i < 100; i++ {
		docs = append(docs, bson.D{{Key: "_id", Value: int64(i)}, {Key: "n", Value: int32(i)}, {Key: "even", Value: i%2 == 0}})
	}
	// Non-numeric _ids after the numbers: paging crosses a type boundary.
	for i := 100; i < 110; i++ {
		docs = append(docs, bson.D{{Key: "_id", Value: fmt.Sprintf("s%d", i)}, {Key: "n", Value: int32(i)}, {Key: "even", Value: i%2 == 0}})
	}
	if _, err := db.Collection(coll).InsertMany(ctx, docs); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Collection(coll).Drop(context.Background()) })

	src := &Source{}
	if err := src.Connect(ctx, adapters.ConnectionConfig{DSN: dsn}); err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if err := src.SetPlan([]state.SchemaPlanRow{
		{Collection: coll, FieldName: "_id", PgColumn: "_id", PgType: "text", Strategy: "direct", IsPK: true},
		{Collection: coll, FieldName: "n", PgColumn: "n", PgType: "integer", Strategy: "direct"},
		{Collection: coll, FieldName: "even", PgColumn: "even", PgType: "boolean", Strategy: "direct"},
	}); err != nil {
		t.Fatal(err)
	}
	src.SetRowFilters(mustFilters(t, map[string]string{coll: `{"even": true, "n": {"$gte": 20}}`}))
	want := 40 + 5 // 20..98 even, and s100..s108 even

	if n, err := src.GetRowCount(ctx, coll); err != nil || n != int64(want) {
		t.Errorf("GetRowCount = %d, %v; want %d", n, err, want)
	}
	check := func(name string, seen map[int64]int) {
		t.Helper()
		if len(seen) != want {
			t.Errorf("%s: read %d documents, want %d", name, len(seen), want)
		}
		for n, c := range seen {
			if n%2 != 0 || n < 20 || c != 1 {
				t.Errorf("%s: n=%d read %d time(s)", name, n, c)
			}
		}
	}

	seen := map[int64]int{}
	last := ""
	for page := 0; page < 50; page++ {
		b, err := src.ReadBatch(ctx, coll, adapters.BatchOptions{Limit: 7, LastPK: last})
		if err != nil {
			t.Fatal(err)
		}
		if b.Size == 0 {
			break
		}
		for _, r := range b.Records {
			seen[r["n"].(int64)]++
		}
		last = b.LastKey
	}
	check("ReadBatch", seen)

	seen = map[int64]int{}
	if err := src.StreamTable(ctx, coll, func(r map[string]interface{}) error { seen[r["n"].(int64)]++; return nil }); err != nil {
		t.Fatal(err)
	}
	check("StreamTable", seen)

	lo, hi, ok, err := src.IntKeyBounds(ctx, coll, "_id")
	if err != nil {
		t.Fatal(err)
	}
	// The largest _id overall is a string; with the filter as well, the
	// numbers still don't make the whole collection, so no range read.
	if ok {
		t.Errorf("IntKeyBounds = %d..%d, ok; want not ok (string _ids match too)", lo, hi)
	}
	src.SetRowFilters(mustFilters(t, map[string]string{coll: `{"even": true, "n": {"$gte": 20, "$lt": 100}}`}))
	lo, hi, ok, err = src.IntKeyBounds(ctx, coll, "_id")
	if err != nil || !ok || lo != 20 || hi != 98 {
		t.Errorf("IntKeyBounds = %d..%d, %v, %v; want 20..98", lo, hi, ok, err)
	}
	seen = map[int64]int{}
	l, h := int64(0), int64(50)
	if err := src.StreamKeyRange(ctx, coll, "_id", &l, &h, func(r map[string]interface{}) error { seen[r["n"].(int64)]++; return nil }); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 15 { // 20..48 even
		t.Errorf("StreamKeyRange read %d, want 15", len(seen))
	}
}

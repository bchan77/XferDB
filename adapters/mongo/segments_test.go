package mongo

import (
	"reflect"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func ints(lo, hi int) []interface{} {
	var out []interface{}
	for i := lo; i < hi; i++ {
		out = append(out, int32(i))
	}
	return out
}

// A sample of one type group is cut at its quantiles; the types it hasn't
// seen get a segment of their own at the end.
func TestSplitSampleOneGroup(t *testing.T) {
	segs := splitSample(ints(0, 400), 4)
	if len(segs) != 5 {
		t.Fatalf("%d segments, want 4 + the rest: %+v", len(segs), segs)
	}
	nums := idTypeOrder[2]
	want := []idSegment{
		{Types: nums, Hi: int32(100), HasHi: true},
		{Types: nums, Lo: int32(100), HasLo: true, Hi: int32(200), HasHi: true},
		{Types: nums, Lo: int32(200), HasLo: true, Hi: int32(300), HasHi: true},
		{Types: nums, Lo: int32(300), HasLo: true},
	}
	if !reflect.DeepEqual(segs[:4], want) {
		t.Fatalf("got %+v\nwant %+v", segs[:4], want)
	}
	rest := segs[4]
	if rest.HasLo || rest.HasHi {
		t.Fatalf("the rest has bounds: %+v", rest)
	}
	for _, typ := range nums {
		for _, r := range rest.Types {
			if r == typ {
				t.Fatalf("the rest takes %s too", typ)
			}
		}
	}
	if len(rest.Types)+len(nums) != countTypes() {
		t.Fatalf("the rest takes %v", rest.Types)
	}
}

func countTypes() int {
	n := 0
	for _, g := range idTypeOrder {
		n += len(g)
	}
	return n
}

// Each group gets segments by its share of the sample; a small group is
// one segment.
func TestSplitSampleMixed(t *testing.T) {
	var ids []interface{}
	ids = append(ids, ints(0, 300)...)
	ids = append(ids, "a", "b", "c")
	for i := 0; i < 100; i++ {
		ids = append(ids, bson.ObjectID{11: byte(i)})
	}
	segs := splitSample(ids, 4)
	byGroup := map[string]int{}
	for _, s := range segs[:len(segs)-1] {
		byGroup[s.Types[0]]++
	}
	if byGroup["int"] != 3 || byGroup["string"] != 1 || byGroup["objectId"] != 1 {
		t.Fatalf("segments by group: %v (%+v)", byGroup, segs)
	}
}

// Repeated values never make an empty or a backwards segment, and a
// sample that can't be cut isn't split at all.
func TestSplitSampleRepeats(t *testing.T) {
	// $sample can return an _id twice: a quantile that falls on the
	// group's first _id is no boundary.
	ids := []interface{}{int32(0), int32(0), int32(0), int32(1), int32(2), int32(3), int32(4), int32(5)}
	segs := splitSample(ids, 4)
	if len(segs) != 4 || segs[0].Hi != int32(2) || segs[1].Lo != int32(2) || segs[1].Hi != int32(4) || segs[2].Lo != int32(4) {
		t.Fatalf("got %+v", segs)
	}
	if segs := splitSample(ints(0, 1), 4); segs != nil {
		t.Fatalf("one _id split into %+v", segs)
	}
	if segs := splitSample(nil, 4); segs != nil {
		t.Fatalf("no sample split into %+v", segs)
	}
	nulls := []interface{}{nil, nil, nil, nil, nil, nil}
	if segs := splitSample(nulls, 4); segs != nil {
		t.Fatalf("equal _ids split into %+v", segs)
	}
	// 3 and 3.0 are one key.
	if segs := splitSample([]interface{}{int32(3), int32(3), float64(3), float64(3)}, 2); segs != nil {
		t.Fatalf("3 and 3.0 split into %+v", segs)
	}
}

func TestSegmentToken(t *testing.T) {
	for _, g := range []idSegment{
		{Types: []string{"objectId"}, Lo: bson.ObjectID{1}, HasLo: true, Hi: bson.ObjectID{2}, HasHi: true},
		{Types: []string{"int", "long", "double", "decimal"}, Hi: int64(5), HasHi: true},
		{Types: []string{"null", "undefined"}, Lo: nil, HasLo: true},
		{Types: []string{"object"}, Lo: bson.D{{Key: "a", Value: int32(1)}}, HasLo: true},
	} {
		tok, err := g.encode()
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeSegment(tok)
		if err != nil {
			t.Fatalf("%s: %v", tok, err)
		}
		if !reflect.DeepEqual(got, g) {
			t.Fatalf("%s:\ngot  %+v\nwant %+v", tok, got, g)
		}
	}
	for _, bad := range []string{"", "ejson:{}", "mseg:{", `mseg:{"t":[]}`, `mseg:{"t":"int"}`, `mseg:{"t":[1]}`} {
		if _, err := decodeSegment(bad); err == nil {
			t.Errorf("decoded %q", bad)
		}
	}
}

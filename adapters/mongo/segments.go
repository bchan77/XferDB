package mongo

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// A collection is copied by several workers at once by cutting it into _id
// ranges (adapters.SegmentSplitter, #201). The boundaries are quantiles of
// a sample of _ids that the server sorts in BSON order, so segments hold
// about as many documents each whatever the _ids look like (ObjectIds that
// grow with time, strings, compound _ids). $gte/$lt never cross a BSON type
// group ("type bracketing"), so ranges are cut within one group: each group
// the sample saw is split by its share of the sample, and one more segment
// takes every type the sample didn't see, so no document is left out.

// segmentPrefix marks a segment token: canonical Extended JSON of
// {t: [$type aliases], lo: <first _id>, hi: <_id after the last>}, lo and
// hi left out at a group's ends.
const segmentPrefix = "mseg:"

// samplesPerSegment _ids are sampled per segment wanted, up to maxSamples.
const (
	samplesPerSegment = 100
	maxSamples        = 10000
)

// idSegment is one segment: the _ids of the given types, from Lo (when
// HasLo) up to but not including Hi (when HasHi).
type idSegment struct {
	Types        []string
	Lo, Hi       interface{}
	HasLo, HasHi bool
}

func (g idSegment) encode() (string, error) {
	types := bson.A{}
	for _, t := range g.Types {
		types = append(types, t)
	}
	d := bson.D{{Key: "t", Value: types}}
	if g.HasLo {
		d = append(d, bson.E{Key: "lo", Value: g.Lo})
	}
	if g.HasHi {
		d = append(d, bson.E{Key: "hi", Value: g.Hi})
	}
	b, err := bson.MarshalExtJSON(d, true, false)
	if err != nil {
		return "", fmt.Errorf("encode segment: %w", err)
	}
	return segmentPrefix + string(b), nil
}

func decodeSegment(tok string) (idSegment, error) {
	var g idSegment
	ext, ok := strings.CutPrefix(tok, segmentPrefix)
	if !ok {
		return g, fmt.Errorf("mongo: %q is not a segment", tok)
	}
	var d bson.D
	if err := bson.UnmarshalExtJSON([]byte(ext), true, &d); err != nil {
		return g, fmt.Errorf("mongo: parse segment %q: %w", tok, err)
	}
	for _, e := range d {
		switch e.Key {
		case "t":
			a, ok := e.Value.(bson.A)
			if !ok {
				return g, fmt.Errorf("mongo: segment %q: types are not an array", tok)
			}
			for _, t := range a {
				s, ok := t.(string)
				if !ok {
					return g, fmt.Errorf("mongo: segment %q: type %v is not a string", tok, t)
				}
				g.Types = append(g.Types, s)
			}
		case "lo":
			g.Lo, g.HasLo = e.Value, true
		case "hi":
			g.Hi, g.HasHi = e.Value, true
		}
	}
	if len(g.Types) == 0 {
		return g, fmt.Errorf("mongo: segment %q has no types", tok)
	}
	return g, nil
}

// SplitSegments implements adapters.SegmentSplitter.
func (s *Source) SplitSegments(ctx context.Context, table string, n int) ([]string, error) {
	if err := s.requirePlan(); err != nil {
		return nil, err
	}
	if n < 2 {
		return nil, nil
	}
	size := n * samplesPerSegment
	if size > maxSamples {
		size = maxSamples
	}
	coll := s.client.Database(s.database).Collection(s.collectionFor(table))
	cursor, err := coll.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$sample", Value: bson.D{{Key: "size", Value: size}}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
	})
	if err != nil {
		return nil, fmt.Errorf("sample %s _ids: %w", coll.Name(), err)
	}
	defer cursor.Close(ctx)
	var ids []interface{}
	for cursor.Next(ctx) {
		var doc bson.D
		if err := cursor.Decode(&doc); err != nil {
			return nil, fmt.Errorf("decode sampled _id: %w", err)
		}
		for _, e := range doc {
			if e.Key == "_id" {
				ids = append(ids, e.Value)
			}
		}
	}
	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("sample %s _ids: %w", coll.Name(), err)
	}
	segs := splitSample(ids, n)
	if segs == nil {
		return nil, nil
	}
	out := make([]string, len(segs))
	for i, g := range segs {
		if out[i], err = g.encode(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// splitSample cuts the _id space into about n segments by a sample of
// _ids in BSON order: each type group the sample has gets segments by its
// share of the sample, cut at the sample's quantiles, and a last segment
// takes the types the sample doesn't have. nil when no group could be cut,
// which leaves nothing to copy in parallel.
func splitSample(ids []interface{}, n int) []idSegment {
	var segs []idSegment
	seen := map[int]bool{}
	cut := false
	for a := 0; a < len(ids); {
		g := idTypeGroup(ids[a])
		b := a + 1
		for b < len(ids) && idTypeGroup(ids[b]) == g {
			b++
		}
		if g < 0 {
			// A type this adapter doesn't know: left to the last segment.
			a = b
			continue
		}
		seen[g] = true
		run := ids[a:b]
		m := int(math.Round(float64(n) * float64(len(run)) / float64(len(ids))))
		if m < 1 {
			m = 1
		}
		if m > len(run) {
			m = len(run)
		}
		var bounds []interface{}
		for j := 1; j < m; j++ {
			v := run[j*len(run)/m]
			if len(bounds) > 0 && equalID(bounds[len(bounds)-1], v) || equalID(run[0], v) {
				continue
			}
			bounds = append(bounds, v)
		}
		types := idTypeOrder[g]
		seg := idSegment{Types: types}
		for _, v := range bounds {
			seg.Hi, seg.HasHi = v, true
			segs = append(segs, seg)
			seg = idSegment{Types: types, Lo: v, HasLo: true}
			cut = true
		}
		segs = append(segs, seg)
		a = b
	}
	if !cut {
		return nil
	}
	var rest []string
	for g, types := range idTypeOrder {
		if !seen[g] {
			rest = append(rest, types...)
		}
	}
	if len(rest) > 0 {
		segs = append(segs, idSegment{Types: rest})
	}
	return segs
}

// equalID reports whether two _ids are one key to MongoDB's _id index:
// numbers by value (3 and 3.0 are one), anything else as sameID compares
// documents.
func equalID(a, b interface{}) bool {
	if x, ok := idNumber(a); ok {
		y, ok := idNumber(b)
		return ok && x == y
	}
	return sameID(bson.D{{Key: "_id", Value: a}}, bson.D{{Key: "_id", Value: b}})
}

func idNumber(v interface{}) (float64, bool) {
	switch n := v.(type) {
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case float64:
		return n, true
	case bson.Decimal128:
		f, err := strconv.ParseFloat(n.String(), 64)
		return f, err == nil
	}
	return 0, false
}

// readSegment is ReadBatch for one segment: its documents after
// opts.LastPK, in _id order.
func (s *Source) readSegment(ctx context.Context, table string, opts adapters.BatchOptions) (*adapters.Batch, error) {
	seg, err := decodeSegment(opts.Segment)
	if err != nil {
		return nil, err
	}
	collection := s.collectionFor(table)
	plan := s.planByCollection[collection]
	extraCol := s.extraColByCollection[collection]
	coll := s.client.Database(s.database).Collection(collection)

	var last interface{}
	hasLast := false
	if lastKey, ok := opts.LastPK.(string); ok && lastKey != "" {
		if last, err = decodeLastKey(lastKey, plan); err != nil {
			return nil, fmt.Errorf("decode resume key: %w", err)
		}
		hasLast = true
	}
	filter := func(types []string, from bson.E, hasFrom bool) bson.D {
		cond := bson.D{{Key: "$type", Value: types}}
		if hasFrom {
			cond = append(cond, from)
		}
		if seg.HasHi {
			cond = append(cond, bson.E{Key: "$lt", Value: seg.Hi})
		}
		return bson.D{{Key: "_id", Value: cond}}
	}
	var f bson.D
	switch {
	case hasLast:
		f = filter(seg.Types, bson.E{Key: "$gt", Value: last}, true)
	case seg.HasLo:
		f = filter(seg.Types, bson.E{Key: "$gte", Value: seg.Lo}, true)
	default:
		f = filter(seg.Types, bson.E{}, false)
	}
	limit := int64(opts.Limit)
	records, lastDoc, err := s.findBatch(ctx, coll, f, limit, plan, extraCol)
	if err != nil {
		return nil, err
	}
	// As in ReadBatch: $gt stays in last's type group, so the segment's
	// later groups (only a segment of several groups has any) come next.
	if len(records) == 0 && hasLast {
		if later := intersectTypes(laterIDTypes(last), seg.Types); len(later) > 0 {
			if records, lastDoc, err = s.findBatch(ctx, coll, filter(later, bson.E{}, false), limit, plan, extraCol); err != nil {
				return nil, err
			}
		}
	}
	return keysetBatch(records, lastDoc)
}

// keysetBatch makes a findBatch page a Batch whose LastKey is its last _id.
func keysetBatch(records []map[string]interface{}, lastDoc bson.D) (*adapters.Batch, error) {
	if len(records) == 0 {
		return &adapters.Batch{}, nil
	}
	lastKey, err := encodeLastKey(lastDoc)
	if err != nil {
		return nil, fmt.Errorf("encode last key: %w", err)
	}
	return &adapters.Batch{Records: records, Size: len(records), LastKey: lastKey}, nil
}

func intersectTypes(a, b []string) []string {
	in := map[string]bool{}
	for _, t := range b {
		in[t] = true
	}
	var out []string
	for _, t := range a {
		if in[t] {
			out = append(out, t)
		}
	}
	return out
}

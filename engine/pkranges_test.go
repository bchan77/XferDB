package engine

import (
	"context"
	"errors"
	"math"
	"reflect"
	"sync"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// rangeSource is a table of rows with ids 1..n, read by PK range. With failAt
// set, a read that would return that id fails instead.
type rangeSource struct {
	offsetSource
	n      int64
	failAt int64
	mu     sync.Mutex
	read   map[int64]int
}

func (s *rangeSource) GetRowCount(context.Context, string) (int64, error) { return s.n, nil }

func (s *rangeSource) GetPKRange(context.Context, string, string) (int64, int64, error) {
	return 1, s.n, nil
}

func (s *rangeSource) ReadBatch(ctx context.Context, table string, opts adapters.BatchOptions) (*adapters.Batch, error) {
	if opts.PKCol == "" {
		return s.offsetSource.ReadBatch(ctx, table, opts)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.read == nil {
		s.read = map[int64]int{}
	}
	var recs []map[string]interface{}
	id := opts.PKMin
	for ; id <= opts.PKMax && id <= s.n && len(recs) < opts.Limit; id++ {
		if id == s.failAt {
			return nil, errors.New("connection lost")
		}
		recs = append(recs, map[string]interface{}{"id": int(id)})
	}
	if len(recs) == 0 {
		return &adapters.Batch{}, nil
	}
	for i := opts.PKMin; i < id; i++ {
		s.read[i]++
	}
	return &adapters.Batch{Records: recs, Size: len(recs), LastPK: id - 1}, nil
}

var pkTable = adapters.TableSchema{Name: "events", Columns: []adapters.ColumnDef{
	{Name: "id", Type: "integer", PrimaryKey: true}, {Name: "note", Type: "text"},
}}

// Several workers copy every row once, a PK range each, and every range
// ends with a finished checkpoint (#290).
func TestPKRangeCopy(t *testing.T) {
	src, tgt := &rangeSource{n: 10000}, &idTarget{}
	eng, db, cleanup := newTestEngine(t, src, tgt)
	defer cleanup()
	eng.project.TransferConfig.BatchSize = 300
	eng.project.TransferConfig.SegmentWorkers = 4
	ctx := context.Background()

	if err := eng.transferTable(ctx, pkTable); err != nil {
		t.Fatal(err)
	}
	if len(tgt.writes) != 10000 {
		t.Fatalf("%d rows written, want 10000", len(tgt.writes))
	}
	for id, n := range tgt.writes {
		if n != 1 {
			t.Fatalf("row %d written %d times", id, n)
		}
	}
	cps, _ := db.ListCheckpoints(ctx, eng.migrationID)
	if len(cps) != 4 {
		t.Errorf("%d checkpoints, want one per range (4)", len(cps))
	}
	var rows int64
	for _, cp := range cps {
		c, ok := parseSegCheckpoint(cp.LastPK)
		if !ok || !c.Done {
			t.Errorf("checkpoint %q: not a finished range", cp.LastPK)
		}
		rows += c.Rows
	}
	if rows != 10000 {
		t.Errorf("checkpoints count %d rows, want 10000", rows)
	}
	tp, err := db.GetTableProgress(ctx, eng.migrationID)
	if err != nil || len(tp) != 1 || tp[0].Status != adapters.StatusCompleted || tp[0].RowsTransferred != 10000 {
		t.Fatalf("table progress = %+v, %v", tp, err)
	}
}

// A resumed copy keeps the first run's ranges, skips the finished ones and
// goes on from each range's last key, even with no segment workers now.
func TestPKRangeResume(t *testing.T) {
	src, tgt := &rangeSource{n: 3000}, &idTarget{}
	eng, db, cleanup := newTestEngine(t, src, tgt)
	defer cleanup()
	eng.project.TransferConfig.BatchSize = 100
	eng.project.TransferConfig.SegmentWorkers = 0
	ctx := context.Background()

	// The first run cut 3 ranges: the first finished, the second copied up
	// to id 1450, the third not started.
	for _, c := range []segCheckpoint{
		{Count: 3, Index: 0, Segment: pkRangeSegment(1, 1000), LastKey: "1000", Rows: 1000, Done: true},
		{Count: 3, Index: 1, Segment: pkRangeSegment(1001, 2000), LastKey: "1450", Rows: 450},
		{Count: 3, Index: 2, Segment: pkRangeSegment(2001, 3000)},
	} {
		if err := eng.saveSegCheckpoint(ctx, "events", c, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := eng.transferTable(ctx, pkTable); err != nil {
		t.Fatal(err)
	}
	if len(tgt.writes) != 1550 {
		t.Errorf("%d rows written on resume, want 1550 (1451..3000)", len(tgt.writes))
	}
	for id, n := range tgt.writes {
		if id <= 1450 || n != 1 {
			t.Fatalf("row %d written %d times on resume", id, n)
		}
	}
	tp, _ := db.GetTableProgress(ctx, eng.migrationID)
	if len(tp) != 1 || tp[0].Status != adapters.StatusCompleted || tp[0].RowsTransferred != 3000 {
		t.Fatalf("table progress = %+v", tp)
	}
}

// A copy that fails part way leaves checkpoints that a second run goes on
// from: no row the first run checkpointed is read again, and every row is
// written.
func TestPKRangeFailThenResume(t *testing.T) {
	src, tgt := &rangeSource{n: 8000, failAt: 5555}, &idTarget{}
	eng, db, cleanup := newTestEngine(t, src, tgt)
	defer cleanup()
	eng.project.TransferConfig.BatchSize = 200
	eng.project.TransferConfig.SegmentWorkers = 4
	ctx := context.Background()

	if err := eng.transferTable(ctx, pkTable); err == nil {
		t.Fatal("first run: want the read error")
	}
	cps, _ := db.ListCheckpoints(ctx, eng.migrationID)
	checkpointed := map[int64]bool{}
	var saved int64
	for _, cp := range cps {
		c, ok := parseSegCheckpoint(cp.LastPK)
		if !ok {
			t.Fatalf("checkpoint %q", cp.LastPK)
		}
		from, _, _ := parsePKRange(c.Segment)
		for i := from; i < from+c.Rows; i++ {
			checkpointed[i] = true
		}
		saved += c.Rows
	}
	if saved == 0 {
		t.Fatal("the failed run saved no progress")
	}

	src.failAt = 0
	src.read = nil
	if err := eng.transferTable(ctx, pkTable); err != nil {
		t.Fatal(err)
	}
	for id := range src.read {
		if checkpointed[id] {
			t.Fatalf("row %d read again on resume", id)
		}
	}
	if len(src.read) != 8000-int(saved) {
		t.Errorf("resume read %d rows, want %d", len(src.read), 8000-saved)
	}
	if len(tgt.writes) != 8000 {
		t.Errorf("%d distinct rows written, want 8000", len(tgt.writes))
	}
	tp, _ := db.GetTableProgress(ctx, eng.migrationID)
	if len(tp) != 1 || tp[0].Status != adapters.StatusCompleted || tp[0].RowsTransferred != 8000 {
		t.Fatalf("table progress = %+v", tp)
	}
}

func TestCutPKRange(t *testing.T) {
	for _, c := range []struct {
		min, max int64
		n        int
		want     [][2]int64
	}{
		{1, 10, 4, [][2]int64{{1, 3}, {4, 6}, {7, 9}, {10, 10}}},
		{1, 8, 4, [][2]int64{{1, 2}, {3, 4}, {5, 6}, {7, 8}}},
		{5, 5, 4, [][2]int64{{5, 5}}},
		{1, 3, 8, [][2]int64{{1, 1}, {2, 2}, {3, 3}}},
		{-5, 4, 2, [][2]int64{{-5, -1}, {0, 4}}},
		{math.MinInt64, math.MaxInt64, 2, [][2]int64{{math.MinInt64, -1}, {0, math.MaxInt64}}},
		{math.MaxInt64 - 2, math.MaxInt64, 2, [][2]int64{{math.MaxInt64 - 2, math.MaxInt64 - 1}, {math.MaxInt64, math.MaxInt64}}},
	} {
		if got := cutPKRange(c.min, c.max, c.n); !reflect.DeepEqual(got, c.want) {
			t.Errorf("cutPKRange(%d, %d, %d) = %v, want %v", c.min, c.max, c.n, got, c.want)
		}
	}
}

func TestParsePKRange(t *testing.T) {
	for _, r := range [][2]int64{{1, 1}, {-9, -2}, {math.MinInt64, math.MaxInt64}} {
		from, to, ok := parsePKRange(pkRangeSegment(r[0], r[1]))
		if !ok || from != r[0] || to != r[1] {
			t.Errorf("round trip %v: %d %d %v", r, from, to, ok)
		}
	}
	for _, bad := range []string{"", "pk:", "pk:1", "pk:a:2", "pk:5:1", "mseg:{}"} {
		if _, _, ok := parsePKRange(bad); ok {
			t.Errorf("parsed %q", bad)
		}
	}
}

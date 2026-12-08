package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// segSource is a table of rows 0..n-1 that it cuts into ranges "lo-hi"
// ([lo, hi)) of the given width, paging a range by its last id.
type segSource struct {
	offsetSource
	n, width int
	mu       sync.Mutex
	reads    []adapters.BatchOptions
	splits   int
}

func (s *segSource) GetRowCount(context.Context, string) (int64, error) { return int64(s.n), nil }

func (s *segSource) SplitSegments(_ context.Context, _ string, n int) ([]string, error) {
	s.mu.Lock()
	s.splits++
	s.mu.Unlock()
	var out []string
	for lo := 0; lo < s.n; lo += s.width {
		out = append(out, fmt.Sprintf("%d-%d", lo, min(lo+s.width, s.n)))
	}
	return out, nil
}

func (s *segSource) ReadBatch(ctx context.Context, table string, opts adapters.BatchOptions) (*adapters.Batch, error) {
	if opts.Segment == "" {
		return s.offsetSource.ReadBatch(ctx, table, opts)
	}
	s.mu.Lock()
	s.reads = append(s.reads, opts)
	s.mu.Unlock()
	a, b, _ := strings.Cut(opts.Segment, "-")
	lo, _ := strconv.Atoi(a)
	hi, _ := strconv.Atoi(b)
	if k, _ := opts.LastPK.(string); k != "" {
		last, _ := strconv.Atoi(k)
		lo = last + 1
	}
	var recs []map[string]interface{}
	id := lo
	for ; id < hi && len(recs) < opts.Limit; id++ {
		recs = append(recs, map[string]interface{}{"id": id})
	}
	if len(recs) == 0 {
		return &adapters.Batch{}, nil
	}
	return &adapters.Batch{Records: recs, Size: len(recs), LastKey: strconv.Itoa(id - 1)}, nil
}

// Every row is copied exactly once by several workers, a range each, with
// a checkpoint per range, and the table recorded as completed (#201).
func TestSegmentCopy(t *testing.T) {
	src, tgt := &segSource{n: 10000, width: 1500}, &idTarget{}
	eng, db, cleanup := newTestEngine(t, src, tgt)
	defer cleanup()
	eng.project.TransferConfig.BatchSize = 400
	eng.project.TransferConfig.SegmentWorkers = 4
	ctx := context.Background()

	if err := eng.transferTable(ctx, adapters.TableSchema{Name: "events"}); err != nil {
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
	if len(cps) != 7 {
		t.Errorf("%d checkpoints, want one per range (7)", len(cps))
	}
	for _, cp := range cps {
		if c, ok := parseSegCheckpoint(cp.LastPK); !ok || !c.Done {
			t.Errorf("checkpoint %q: not a finished range", cp.LastPK)
		}
	}
	tp, err := db.GetTableProgress(ctx, eng.migrationID)
	if err != nil || len(tp) != 1 || tp[0].Status != adapters.StatusCompleted || tp[0].RowsTransferred != 10000 {
		t.Fatalf("table progress = %+v, %v", tp, err)
	}
}

// A resumed copy keeps the first run's ranges, skips the finished ones and
// goes on from each range's last copied row, whatever the workers now.
func TestSegmentResume(t *testing.T) {
	src, tgt := &segSource{n: 3000, width: 500}, &idTarget{}
	eng, db, cleanup := newTestEngine(t, src, tgt)
	defer cleanup()
	eng.project.TransferConfig.BatchSize = 100
	eng.project.TransferConfig.SegmentWorkers = 0 // resumed with fewer workers
	ctx := context.Background()

	// The first run cut 3 ranges of 1000: the first finished, the second
	// copied up to row 1449, the third not started.
	first := []segCheckpoint{
		{Count: 3, Index: 0, Segment: "0-1000", LastKey: "999", Rows: 1000, Done: true},
		{Count: 3, Index: 1, Segment: "1000-2000", LastKey: "1449", Rows: 450},
		{Count: 3, Index: 2, Segment: "2000-3000"},
	}
	for _, c := range first {
		if err := eng.saveSegCheckpoint(ctx, "events", c, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := eng.transferTable(ctx, adapters.TableSchema{Name: "events"}); err != nil {
		t.Fatal(err)
	}
	if src.splits != 0 {
		t.Errorf("cut the table again on resume")
	}
	if len(tgt.writes) != 1550 {
		t.Errorf("%d rows written on resume, want 1550 (1450..2999)", len(tgt.writes))
	}
	for id, n := range tgt.writes {
		if id < 1450 || n != 1 {
			t.Fatalf("row %d written %d times on resume", id, n)
		}
	}
	tp, _ := db.GetTableProgress(ctx, eng.migrationID)
	if len(tp) != 1 || tp[0].Status != adapters.StatusCompleted || tp[0].RowsTransferred != 3000 {
		t.Fatalf("table progress = %+v", tp)
	}
}

// Without segment workers, a small table, a table the source won't split,
// or one a previous run began copying with one reader, is copied with one
// reader.
func TestSegmentOneReader(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name          string
		workers, n    int
		width         int
		keyCheckpoint bool
	}{
		{"no segment workers", 0, 5000, 1000, false},
		{"small table", 4, 150, 50, false},
		{"one range", 4, 5000, 5000, false},
		{"began with one reader", 4, 5000, 1000, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := &segSource{offsetSource: offsetSource{totalRows: c.n, batchSize: 100}, n: c.n, width: c.width}
			eng, db, cleanup := newTestEngine(t, src, &devNullTarget{})
			defer cleanup()
			eng.project.TransferConfig.BatchSize = 100
			eng.project.TransferConfig.SegmentWorkers = c.workers
			if c.keyCheckpoint {
				if err := db.SaveCheckpoint(ctx, adapters.Checkpoint{
					MigrationID: eng.migrationID, TableName: "events", BatchID: 1, RowsInBatch: 100, CreatedAt: time.Now(),
				}); err != nil {
					t.Fatal(err)
				}
				// An offset checkpoint has no key: make it one that isn't a range.
				if err := db.SaveCheckpoint(ctx, adapters.Checkpoint{
					MigrationID: eng.migrationID, TableName: "events", BatchID: 2, LastPK: "ejson:x", RowsInBatch: 100, CreatedAt: time.Now(),
				}); err != nil {
					t.Fatal(err)
				}
				if eng.segmentSplitter(ctx, "events") != nil {
					t.Fatal("a table begun with one reader switched to ranges")
				}
				return
			}
			if err := eng.transferTable(ctx, adapters.TableSchema{Name: "events"}); err != nil {
				t.Fatal(err)
			}
			if len(src.reads) != 0 {
				t.Errorf("read %d range batches, want none", len(src.reads))
			}
			if len(src.calls) == 0 {
				t.Errorf("never read with one reader")
			}
		})
	}
}

func TestParseSegCheckpoint(t *testing.T) {
	c := segCheckpoint{Count: 4, Index: 2, Segment: "mseg:{}", LastKey: "ejson:{}", Rows: 7}
	got, ok := parseSegCheckpoint(c.encode())
	if !ok || got != c {
		t.Fatalf("round trip: %+v %v", got, ok)
	}
	for _, bad := range []string{"", "ejson:{}", "seg:", "seg:{", `seg:{"n":2,"i":2,"seg":"x"}`, `seg:{"n":2,"i":0}`} {
		if _, ok := parseSegCheckpoint(bad); ok {
			t.Errorf("parsed %q", bad)
		}
	}
}

// recTarget keeps every record written, by the table it was written to.
type recTarget struct {
	devNullTarget
	mu   sync.Mutex
	rows map[string][]map[string]interface{}
}

func (t *recTarget) WriteBatch(_ context.Context, table string, b *adapters.Batch) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.rows == nil {
		t.rows = map[string][]map[string]interface{}{}
	}
	t.rows[table] = append(t.rows[table], b.Records...)
	return nil
}

// emailSource is segSource with an email and a note in every row.
type emailSource struct{ segSource }

func (s *emailSource) ReadBatch(ctx context.Context, table string, opts adapters.BatchOptions) (*adapters.Batch, error) {
	b, err := s.segSource.ReadBatch(ctx, table, opts)
	if b != nil {
		for _, r := range b.Records {
			r["email"] = fmt.Sprintf("user%d@example.com", r["id"])
			r["note"] = "secret"
		}
	}
	return b, err
}

// A table copied by ranges goes through the same write rules as every
// other copy path (#296): excluded columns left out, transforms applied, table
// and columns renamed. Before, the range copy wrote the source's rows as
// they were, so a masked column reached the target in clear text.
func TestSegmentCopyWriteRules(t *testing.T) {
	src := &emailSource{segSource{n: 2000, width: 500}}
	tgt := &recTarget{}
	eng, _, cleanup := newTestEngine(t, src, tgt)
	defer cleanup()
	eng.project.TransferConfig.BatchSize = 100
	eng.project.TransferConfig.SegmentWorkers = 4
	ctx := context.Background()

	sha, err := adapters.ParseTransform("sha256")
	if err != nil {
		t.Fatal(err)
	}
	schema := adapters.TableSchema{Name: "events", Columns: []adapters.ColumnDef{
		{Name: "id", Type: "integer", PrimaryKey: true}, {Name: "email", Type: "text"}, {Name: "note", Type: "text"},
	}}
	eng.excluded = map[string]map[string]bool{"events": {"note": true}}
	eng.transforms = map[string]map[string]adapters.Transform{"events": {"email": sha}}
	eng.renames, err = adapters.NewRenames(map[string]string{"events": "audit"},
		map[string]map[string]string{"events": {"email": "email_hash"}}, []adapters.TableSchema{schema})
	if err != nil {
		t.Fatal(err)
	}

	if err := eng.transferTable(ctx, schema); err != nil {
		t.Fatal(err)
	}
	if len(src.reads) == 0 {
		t.Fatal("not copied by ranges")
	}
	if n := len(tgt.rows["events"]); n != 0 {
		t.Fatalf("%d rows written under the source's table name", n)
	}
	rows := tgt.rows["audit"]
	if len(rows) != 2000 {
		t.Fatalf("%d rows written to audit, want 2000", len(rows))
	}
	for _, r := range rows {
		if _, ok := r["note"]; ok {
			t.Fatalf("excluded column written: %v", r)
		}
		if _, ok := r["email"]; ok {
			t.Fatalf("column written under its source name: %v", r)
		}
		h, _ := r["email_hash"].(string)
		if len(h) != 64 || strings.Contains(h, "@") {
			t.Fatalf("email not masked: %v", r)
		}
	}
}

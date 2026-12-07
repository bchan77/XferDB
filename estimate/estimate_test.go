package estimate

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// fakeSource is a source whose sizes, counts and sample read are set by the
// test. It is a TableSizer only when sizes is set.
type fakeSource struct {
	adapters.SourceAdapter
	counts   map[string]int64
	countErr map[string]error
	counted  []string
	sampled  string
	offsets  []int
	sample   int
	readErr  error
}

func (f *fakeSource) GetRowCount(_ context.Context, table string) (int64, error) {
	f.counted = append(f.counted, table)
	return f.counts[table], f.countErr[table]
}

func (f *fakeSource) ReadBatch(_ context.Context, table string, opts adapters.BatchOptions) (*adapters.Batch, error) {
	f.sampled = table
	if f.readErr != nil {
		return nil, f.readErr
	}
	f.offsets = append(f.offsets, opts.Offset)
	n := f.sample - opts.Offset
	if n < 0 {
		n = 0
	}
	if n > opts.Limit {
		n = opts.Limit
	}
	return &adapters.Batch{Records: make([]map[string]interface{}, n)}, nil
}

type sizedSource struct {
	*fakeSource
	sizes map[string]adapters.TableSize
}

func (s *sizedSource) TableSize(_ context.Context, table string) (adapters.TableSize, error) {
	if sz, ok := s.sizes[table]; ok {
		return sz, nil
	}
	return adapters.TableSize{}, errors.New("no such table")
}

func table(name string, pk bool) adapters.TableSchema {
	return adapters.TableSchema{Name: name, Columns: []adapters.ColumnDef{{Name: "id", PrimaryKey: pk}}}
}

// clock advances by step on every call, so a sample read takes step.
func clock(step time.Duration) func() time.Time {
	t := time.Unix(0, 0)
	return func() time.Time { t = t.Add(step); return t }
}

func TestStatisticsFirstCountOtherwise(t *testing.T) {
	src := &sizedSource{
		fakeSource: &fakeSource{counts: map[string]int64{"fresh": 7, "gone": 3}, sample: 1000},
		sizes: map[string]adapters.TableSize{
			"orders": {Rows: 20_000_000, Bytes: 4 << 30},
			"fresh":  {Rows: -1, Bytes: 8192}, // never analysed
		},
	}
	res, err := Run(context.Background(), Input{
		Source: src,
		Tables: []adapters.TableSchema{table("fresh", true), table("orders", true), table("gone", false)},
		Now:    clock(time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(src.counted, ","); got != "fresh,gone" {
		t.Errorf("counted %q, want fresh,gone (orders has statistics)", got)
	}
	if res.TotalRows != 20_000_010 || res.Tables != 3 {
		t.Errorf("rows %d tables %d", res.TotalRows, res.Tables)
	}
	if res.TotalBytes != 4<<30+8192 || !res.BytesPartial {
		t.Errorf("bytes %d partial %v: gone has rows and no size", res.TotalBytes, res.BytesPartial)
	}
	if res.TableDetails[0].Name != "orders" || res.TableDetails[0].RowsFrom != FromStatistics || res.TableDetails[1].RowsFrom != FromCount {
		t.Errorf("details %+v", res.TableDetails)
	}
	types := map[string]string{}
	for _, w := range res.Warnings {
		types[w.Table+":"+w.Type] = w.Message
	}
	if _, ok := types["gone:no_pk"]; !ok {
		t.Errorf("no no_pk warning for gone: %v", types)
	}
	if m := types["orders:large_table"]; !strings.Contains(m, "20.0M") || !strings.Contains(m, "segment_workers") {
		t.Errorf("large_table message %q", m)
	}
}

func TestSampleDuration(t *testing.T) {
	src := &fakeSource{counts: map[string]int64{"a": 1_000_000, "b": 500_000, "c": 0}, sample: 5000}
	res, err := Run(context.Background(), Input{
		Source:   src,
		Tables:   []adapters.TableSchema{table("b", true), table("a", true), table("c", true)},
		Transfer: adapters.TransferConfig{TableWorkers: 8, BatchSize: 2000},
		Now:      clock(time.Second), // 2000 rows in 1s
	})
	if err != nil {
		t.Fatal(err)
	}
	if src.sampled != "a" {
		t.Errorf("sampled %q, want the largest table", src.sampled)
	}
	// 1.5M rows read at 2000 rows/s: fastest 20% of that on 2 workers (2
	// non-empty tables) -> 1875s; slowest 5% -> 15000s.
	if res.DurationBasis != BasisSample || res.Duration == nil || res.Duration.Min != 1875 || res.Duration.Max != 15000 {
		t.Errorf("basis %s duration %+v", res.DurationBasis, res.Duration)
	}
}

func TestHistoryDuration(t *testing.T) {
	src := &fakeSource{counts: map[string]int64{"a": 1_200_000}}
	hist := []state.RunThroughput{
		{Rows: 600_000, Duration: 100 * time.Second}, // 6000/s
		{Rows: 600_000, Duration: 300 * time.Second}, // 2000/s
	}
	res, err := Run(context.Background(), Input{Source: src, Tables: []adapters.TableSchema{table("a", true)}, History: hist})
	if err != nil {
		t.Fatal(err)
	}
	if src.sampled != "" {
		t.Errorf("sampled %q with history to go by", src.sampled)
	}
	if res.DurationBasis != BasisHistory || res.Duration.Min != 200 || res.Duration.Max != 600 {
		t.Errorf("basis %s duration %+v", res.DurationBasis, res.Duration)
	}

	res, _ = Run(context.Background(), Input{Source: src, Tables: []adapters.TableSchema{table("a", true)}, History: hist[:1]})
	if res.Duration.Min != 160 || res.Duration.Max != 250 {
		t.Errorf("one run: duration %+v, want 200s widened to 160-250", res.Duration)
	}
}

func TestNothingToTime(t *testing.T) {
	res, err := Run(context.Background(), Input{Source: &fakeSource{}, Tables: []adapters.TableSchema{table("a", true)}})
	if err != nil {
		t.Fatal(err)
	}
	if res.DurationBasis != BasisNone || res.Duration == nil || res.Duration.Max != 0 || len(res.Warnings) != 0 {
		t.Errorf("empty source: %+v", res)
	}

	src := &fakeSource{counts: map[string]int64{"a": 10}, readErr: errors.New("boom")}
	res, _ = Run(context.Background(), Input{Source: src, Tables: []adapters.TableSchema{table("a", true)}})
	if res.DurationBasis != BasisNone || res.Duration != nil || !strings.Contains(res.DurationNote, "boom") {
		t.Errorf("failed sample: basis %s duration %+v note %q", res.DurationBasis, res.Duration, res.DurationNote)
	}
}

func TestCountErrorIsAWarning(t *testing.T) {
	src := &fakeSource{counts: map[string]int64{"ok": 5}, countErr: map[string]error{"bad": errors.New("permission denied")}, sample: 5}
	res, err := Run(context.Background(), Input{Source: src, Tables: []adapters.TableSchema{table("ok", true), table("bad", true)}, Now: clock(time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Warnings) != 1 || res.Warnings[0].Type != WarnSizeError || !strings.Contains(res.Warnings[0].Message, "permission denied") {
		t.Errorf("warnings %+v", res.Warnings)
	}
}

// Without history the sample reads consecutive batches for about a second,
// so one batch's round trip doesn't set the rate.
func TestSampleReadsForASecond(t *testing.T) {
	src := &fakeSource{counts: map[string]int64{"a": 1_000_000}, sample: 1_000_000}
	res, err := Run(context.Background(), Input{
		Source:   src,
		Tables:   []adapters.TableSchema{table("a", true)},
		Transfer: adapters.TransferConfig{BatchSize: 500},
		Now:      clock(100 * time.Millisecond),
	})
	if err != nil {
		t.Fatal(err)
	}
	// 10 batches of 500 in 1s: 5000 rows/s; 1M rows at 20% of it -> 1000s,
	// at 5% -> 4000s.
	if len(src.offsets) != 10 || src.offsets[1] != 500 || src.offsets[9] != 4500 {
		t.Errorf("offsets %v, want 10 consecutive batches", src.offsets)
	}
	if res.Duration.Min != 1000 || res.Duration.Max != 4000 || !strings.Contains(res.DurationNote, "5000 rows of a") {
		t.Errorf("duration %+v note %q", res.Duration, res.DurationNote)
	}

	// A table smaller than a batch is read once.
	src = &fakeSource{counts: map[string]int64{"a": 300}, sample: 300}
	Run(context.Background(), Input{Source: src, Tables: []adapters.TableSchema{table("a", true)}, Now: clock(time.Millisecond)}) //nolint:errcheck
	if len(src.offsets) != 1 {
		t.Errorf("small table: offsets %v, want one read", src.offsets)
	}
}

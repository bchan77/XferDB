package estimate

import (
	"context"
	"strings"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// boundedSource is a sizedSource that can also count up to a limit.
type boundedSource struct {
	*sizedSource
	limits []int64
}

func (b *boundedSource) CountUpTo(_ context.Context, table string, limit int64) (int64, error) {
	b.limits = append(b.limits, limit)
	n := b.counts[table]
	if n > limit {
		n = limit
	}
	return n, nil
}

// TestSmallStatisticsAreChecked: statistics calling a table small are
// checked with a bounded count (#291; nightly #661: 18 rows by the
// statistics, 50,000 in the table). Big tables keep their statistics.
func TestSmallStatisticsAreChecked(t *testing.T) {
	src := &boundedSource{sizedSource: &sizedSource{
		fakeSource: &fakeSource{counts: map[string]int64{"ragged": 50_000, "tiny": 3, "close": 980, "big": 9}, sample: 1000},
		sizes: map[string]adapters.TableSize{
			"ragged": {Rows: 18, Bytes: 16384},     // stale, and bigger than the bound
			"tiny":   {Rows: 9000, Bytes: 1 << 20}, // stale, smaller
			"close":  {Rows: 1000, Bytes: 65536},   // InnoDB's usual sampling error
			"big":    {Rows: 2_000_000, Bytes: 1 << 30},
		},
	}}
	res, err := Run(context.Background(), Input{
		Source: src,
		Tables: []adapters.TableSchema{table("ragged", true), table("tiny", true), table("close", true), table("big", true)},
		Now:    clock(time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]Table{}
	for _, d := range res.TableDetails {
		rows[d.Name] = d
	}
	for name, want := range map[string]struct {
		rows  int64
		from  string
		bytes bool
	}{
		"ragged": {50_000, FromCount, false},
		"tiny":   {3, FromCount, false},
		"close":  {980, FromCount, true},
		"big":    {2_000_000, FromStatistics, true},
	} {
		got := rows[name]
		if got.Rows != want.rows || got.RowsFrom != want.from || (got.Bytes != nil) != want.bytes {
			t.Errorf("%s: rows %d from %s bytes %v; want %d from %s, bytes %v", name, got.Rows, got.RowsFrom, got.Bytes != nil, want.rows, want.from, want.bytes)
		}
	}
	if got := strings.Join(src.counted, ","); got != "ragged" {
		t.Errorf("full counts %q, want only ragged (bigger than the bound)", got)
	}
	if len(src.limits) != 3 || src.limits[0] != smallTableRows+1 {
		t.Errorf("bounded counts %v, want 3 of %d (not big)", src.limits, smallTableRows+1)
	}
	stale := map[string]string{}
	for _, w := range res.Warnings {
		if w.Type == WarnStaleStats {
			stale[w.Table] = w.Message
		}
	}
	if len(stale) != 2 || !strings.Contains(stale["ragged"], "say 18 rows, but it has 50.0K") || stale["tiny"] == "" {
		t.Errorf("stale_statistics warnings %v, want ragged (18 -> 50.0K) and tiny", stale)
	}
}

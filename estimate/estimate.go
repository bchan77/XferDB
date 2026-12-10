// Package estimate sizes a migration before it runs (#104): the rows and
// bytes of the tables it will copy, a range for how long it will take, and
// the tables likely to need attention.
//
// Sizes come from the source's statistics where it keeps them
// (adapters.TableSizer), so an estimate doesn't scan every table; a table
// the statistics say nothing about is counted. The time range comes from
// the project's own past migrations when it has some, else from timing one
// batch read from the source, which is rough and says so.
package estimate

import (
	"context"
	"fmt"
	"sort"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// LargeTableRows is the row count from which a table is reported as large.
const LargeTableRows = 10_000_000

// defaultBatchSize is the engine's batch size when the project sets none.
const defaultBatchSize = 1000

// A sample read with no history to time by reads batches until sampleFor
// has passed, at most sampleBatches of them.
const (
	sampleFor     = time.Second
	sampleBatches = 20
)

// The share of the sampled read rate a whole migration runs at, without
// history to go by. Measured on k8s (#104): postgres->postgres 12.3M rows
// ran at 9.5% of it (21.9K of 231K rows/s), mysql->postgres 150K rows at
// 7.7% (19.2K of 250K rows/s), one table worker each.
const (
	sampleFastest = 0.20
	sampleSlowest = 0.05
)

// Where a table's row count came from.
const (
	FromStatistics = "statistics"
	FromCount      = "count"
)

// Bases of a duration estimate.
const (
	BasisHistory = "history" // the project's past migrations
	BasisSample  = "sample"  // one timed batch read
	BasisNone    = "none"    // nothing to time by
)

// Warning types.
const (
	WarnNoPK       = "no_pk"
	WarnLargeTable = "large_table"
	WarnSizeError  = "size_unavailable"
	WarnStaleStats = "stale_statistics"
)

// Table is one table's size.
type Table struct {
	Name string `json:"name"`
	Rows int64  `json:"rows"`
	// Bytes is the table's size on the source (with its indexes where the
	// database says), or nil when the source doesn't give one.
	Bytes         *int64 `json:"bytes,omitempty"`
	RowsFrom      string `json:"rows_from"`
	HasPrimaryKey bool   `json:"has_primary_key"`
}

// Duration is a range of seconds.
type Duration struct {
	Min int64 `json:"min"`
	Max int64 `json:"max"`
}

// Warning is something about a table worth knowing before the run.
type Warning struct {
	Table   string `json:"table"`
	Type    string `json:"type"`
	Message string `json:"message"`
}

// Result is an estimate.
type Result struct {
	Tables     int   `json:"tables"`
	TotalRows  int64 `json:"total_rows"`
	TotalBytes int64 `json:"total_bytes"`
	// BytesPartial is set when some tables' bytes are unknown, so
	// TotalBytes counts only the others.
	BytesPartial bool `json:"bytes_partial,omitempty"`
	// Duration is nil when there was nothing to time it by.
	Duration      *Duration `json:"estimated_duration_seconds,omitempty"`
	DurationBasis string    `json:"duration_basis"`
	DurationNote  string    `json:"duration_note,omitempty"`
	Warnings      []Warning `json:"warnings"`
	// TableDetails lists the tables, largest first.
	TableDetails []Table `json:"table_details"`
}

// Input is what an estimate needs: a connected source, the tables the
// migration would copy (already filtered by the project's table list), the
// project's transfer settings and its past runs.
type Input struct {
	Source   adapters.SourceAdapter
	Tables   []adapters.TableSchema
	Transfer adapters.TransferConfig
	History  []state.RunThroughput
	// Now is the clock the sample read is timed by; nil means time.Now.
	Now func() time.Time
}

// smallTableRows: statistics under this many rows are checked with a
// bounded count (#291). In nightly #661 a MySQL table of 50,000 rows had
// statistics saying 18; a bounded count of 10,001 rows costs milliseconds.
const smallTableRows = 10000

// checkSmall counts a table its statistics call small, up to
// smallTableRows+1 rows. It returns the exact count when the table really
// is under that, -1 when it is bigger (the statistics are stale: count it
// in full), and false when the source can't count that way or the count
// failed (keep the statistics).
func checkSmall(ctx context.Context, src adapters.SourceAdapter, table string) (int64, bool) {
	bc, ok := src.(adapters.BoundedCounter)
	if !ok {
		return 0, false
	}
	n, err := bc.CountUpTo(ctx, table, smallTableRows+1)
	if err != nil {
		return 0, false
	}
	if n > smallTableRows {
		return -1, true
	}
	return n, true
}

// stale says a bounded count (-1: over smallTableRows) shows statistics
// out of date, beyond the few percent InnoDB's sampling is normally off by.
func stale(statistics, count int64) bool {
	if count < 0 {
		return true
	}
	d := count - statistics
	if d < 0 {
		d = -d
	}
	return d > 100 && d > statistics/2
}

// Run makes the estimate.
func Run(ctx context.Context, in Input) (*Result, error) {
	now := in.Now
	if now == nil {
		now = time.Now
	}
	res := &Result{Tables: len(in.Tables), Warnings: []Warning{}, TableDetails: []Table{}}
	sizer, _ := in.Source.(adapters.TableSizer)

	for _, ts := range in.Tables {
		t := Table{Name: ts.Name, HasPrimaryKey: hasPK(ts)}
		size := adapters.TableSize{Rows: -1, Bytes: -1}
		if sizer != nil {
			if s, err := sizer.TableSize(ctx, ts.Name); err == nil {
				size = s
			} else if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		counted, statRows := false, int64(-1)
		if size.Rows >= 0 && size.Rows < smallTableRows {
			// Statistics calling a table small may be stale (#291): check
			// them with a count that reads at most smallTableRows+1 rows.
			if n, ok := checkSmall(ctx, in.Source, ts.Name); ok {
				if stale(size.Rows, n) {
					statRows = size.Rows
					size.Bytes = -1 // as old as the row count beside it
				}
				size.Rows, counted = n, n >= 0
			} else if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
		switch {
		case counted:
			t.Rows, t.RowsFrom = size.Rows, FromCount
		case size.Rows >= 0:
			t.Rows, t.RowsFrom = size.Rows, FromStatistics
		default:
			n, err := in.Source.GetRowCount(ctx, ts.Name)
			if err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				res.Warnings = append(res.Warnings, Warning{Table: ts.Name, Type: WarnSizeError,
					Message: fmt.Sprintf("Couldn't size it: %v", err)})
			}
			t.Rows, t.RowsFrom = n, FromCount
		}
		if statRows >= 0 {
			res.Warnings = append(res.Warnings, Warning{Table: ts.Name, Type: WarnStaleStats,
				Message: fmt.Sprintf("The source's statistics say %s rows, but it has %s (counted): they are out of date, and ANALYZE brings them up to date",
					humanCount(statRows), humanCount(t.Rows))})
		}
		if size.Bytes >= 0 {
			b := size.Bytes
			t.Bytes = &b
			res.TotalBytes += b
		} else if t.Rows > 0 {
			res.BytesPartial = true
		}
		res.TotalRows += t.Rows
		res.TableDetails = append(res.TableDetails, t)
	}
	sort.SliceStable(res.TableDetails, func(i, j int) bool {
		return res.TableDetails[i].Rows > res.TableDetails[j].Rows
	})

	for _, t := range res.TableDetails {
		if !t.HasPrimaryKey && t.Rows > 0 {
			res.Warnings = append(res.Warnings, Warning{Table: t.Name, Type: WarnNoPK,
				Message: "No primary key: copied with OFFSET pagination, which slows down as the table gets bigger"})
		}
		if t.Rows >= LargeTableRows {
			msg := fmt.Sprintf("%s rows", humanCount(t.Rows))
			if in.Transfer.SegmentWorkers <= 1 && t.HasPrimaryKey {
				msg += "; segment_workers above 1 splits it between workers"
			}
			res.Warnings = append(res.Warnings, Warning{Table: t.Name, Type: WarnLargeTable, Message: msg})
		}
	}

	estimateDuration(ctx, in, res, now)
	return res, nil
}

// estimateDuration fills in the duration range, from history when there is
// some, else from one timed batch read.
func estimateDuration(ctx context.Context, in Input, res *Result, now func() time.Time) {
	if res.TotalRows == 0 {
		res.Duration = &Duration{}
		res.DurationBasis = BasisNone
		res.DurationNote = "No rows to copy"
		return
	}
	if len(in.History) > 0 {
		lo, hi := 0.0, 0.0
		for i, h := range in.History {
			r := float64(h.Rows) / h.Duration.Seconds()
			if i == 0 || r < lo {
				lo = r
			}
			if i == 0 || r > hi {
				hi = r
			}
		}
		min := float64(res.TotalRows) / hi
		max := float64(res.TotalRows) / lo
		if len(in.History) == 1 {
			// One run says little about the spread.
			min, max = min*0.8, max*1.25
		}
		res.Duration = &Duration{Min: secs(min), Max: secs(max)}
		res.DurationBasis = BasisHistory
		rates := humanCount(int64(lo))
		if int64(lo) != int64(hi) {
			rates += "–" + humanCount(int64(hi))
		}
		res.DurationNote = fmt.Sprintf("From this project's last %s, start to end (%s rows/s); validation afterwards isn't included. Changed workers or batch size since then change the time too.",
			plural(len(in.History), "completed migration", "completed migrations"), rates)
		return
	}

	// No history: time one batch read from the largest table.
	var largest *Table
	for i := range res.TableDetails {
		if res.TableDetails[i].Rows > 0 {
			largest = &res.TableDetails[i]
			break
		}
	}
	batch := in.Transfer.BatchSize
	if batch <= 0 {
		batch = defaultBatchSize
	}
	// Read consecutive batches until sampleFor has passed or sampleBatches
	// are read: one small batch is mostly the round trip.
	start := now()
	var read int
	var err error
	var elapsed time.Duration
	for i := 0; i < sampleBatches; i++ {
		var b *adapters.Batch
		b, err = in.Source.ReadBatch(ctx, largest.Name, adapters.BatchOptions{Offset: read, Limit: batch})
		elapsed = now().Sub(start)
		if err != nil || b == nil || len(b.Records) == 0 {
			break
		}
		read += len(b.Records)
		if len(b.Records) < batch || elapsed >= sampleFor {
			break
		}
	}
	if read > 0 {
		err = nil // a later batch failing still leaves a timed sample
	}
	if read == 0 || elapsed <= 0 {
		res.DurationBasis = BasisNone
		if err != nil {
			res.DurationNote = fmt.Sprintf("No past migrations, and a sample read of %s failed: %v", largest.Name, err)
		} else {
			res.DurationNote = "No past migrations, and a sample read returned nothing to time"
		}
		return
	}
	rate := float64(read) / elapsed.Seconds()
	readers := in.Transfer.TableWorkers
	if readers < 1 {
		readers = 1
	}
	nonEmpty := 0
	for _, t := range res.TableDetails {
		if t.Rows > 0 {
			nonEmpty++
		}
	}
	if readers > nonEmpty {
		readers = nonEmpty
	}
	// Reading is the cheap part: a migration's rows/s, start to end, is a
	// fraction of the sampled read rate (sampleFastest..sampleSlowest), the
	// fastest end on every table worker at once.
	min := float64(res.TotalRows) / (rate * sampleFastest * float64(readers))
	max := float64(res.TotalRows) / (rate * sampleSlowest)
	res.Duration = &Duration{Min: secs(min), Max: secs(max)}
	res.DurationBasis = BasisSample
	res.DurationNote = fmt.Sprintf("Rough: no past migrations, so timed by reading %d rows of %s (%s rows/s), assuming a migration runs at 5–20%% of that. A first migration calibrates later estimates.",
		read, largest.Name, humanCount(int64(rate)))
}

func hasPK(t adapters.TableSchema) bool {
	for _, c := range t.Columns {
		if c.PrimaryKey {
			return true
		}
	}
	return false
}

func secs(f float64) int64 {
	if f < 1 {
		return 1
	}
	return int64(f + 0.5)
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

// humanCount writes n with K/M/B suffixes: 15234567 -> 15.2M.
func humanCount(n int64) string {
	switch {
	case n >= 1_000_000_000:
		return fmt.Sprintf("%.1fB", float64(n)/1e9)
	case n >= 1_000_000:
		return fmt.Sprintf("%.1fM", float64(n)/1e6)
	case n >= 10_000:
		return fmt.Sprintf("%.1fK", float64(n)/1e3)
	default:
		return fmt.Sprintf("%d", n)
	}
}

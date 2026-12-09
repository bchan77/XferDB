package engine

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// A SQL table with a single integer primary key, copied with segment
// workers > 1, is cut into PK ranges [from, to] that the workers take from
// a shared queue. Like the MongoDB ranges (segments.go), every range has
// its own checkpoint, a segCheckpoint with Segment "pk:<from>:<to>" and
// LastKey the last primary key written, saved before any row is copied and
// after each batch (#290). A resumed run takes the ranges from those
// checkpoints, skips the finished ones and goes on from each range's last
// key, so it doesn't copy the table again from its first row.

const pkRangePrefix = "pk:"

func pkRangeSegment(from, to int64) string {
	return fmt.Sprintf("%s%d:%d", pkRangePrefix, from, to)
}

func parsePKRange(seg string) (from, to int64, ok bool) {
	rest, ok := strings.CutPrefix(seg, pkRangePrefix)
	if !ok {
		return 0, 0, false
	}
	a, b, ok := strings.Cut(rest, ":")
	if !ok {
		return 0, 0, false
	}
	from, err1 := strconv.ParseInt(a, 10, 64)
	to, err2 := strconv.ParseInt(b, 10, 64)
	return from, to, err1 == nil && err2 == nil && from <= to
}

// pkRangeCheckpoints returns the PK ranges an earlier run of this
// migration saved for table, nil if it saved none, or an error if they
// don't make a whole set.
func (e *Engine) pkRangeCheckpoints(ctx context.Context, table string) ([]segCheckpoint, error) {
	cps, err := e.db.ListCheckpoints(ctx, e.migrationID)
	if err != nil {
		return nil, err
	}
	var segs []segCheckpoint
	for _, cp := range cps {
		if cp.TableName != table {
			continue
		}
		c, ok := parseSegCheckpoint(cp.LastPK)
		if !ok {
			continue
		}
		if _, _, ok := parsePKRange(c.Segment); !ok {
			continue
		}
		if segs == nil {
			segs = make([]segCheckpoint, c.Count)
		}
		if c.Count == len(segs) {
			segs[c.Index] = c
		}
	}
	for _, c := range segs {
		if c.Segment == "" {
			return nil, fmt.Errorf("resume %s: its PK range checkpoints are incomplete", table)
		}
	}
	return segs, nil
}

// resumesByPKRange reports whether an earlier run of this migration began
// copying table by PK ranges: a resume carries on that way, whatever the
// segment workers now.
func (e *Engine) resumesByPKRange(ctx context.Context, table string) bool {
	cp, _ := e.db.GetLastCheckpoint(ctx, e.migrationID, table)
	if cp == nil {
		return false
	}
	c, ok := parseSegCheckpoint(cp.LastPK)
	if !ok {
		return false
	}
	_, _, ok = parsePKRange(c.Segment)
	return ok
}

// transferTableParallelPK copies table by PK ranges, workers at a time,
// with a checkpoint per range. A table whose PK range can't be read
// (empty, or the source won't say) is copied by OFFSET segments instead.
func (e *Engine) transferTableParallelPK(ctx context.Context, schema adapters.TableSchema, pkCol string, workers int) error {
	table := schema.Name
	cfg := e.project.TransferConfig
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = defaultBatchSize
	}
	if workers < 1 {
		workers = 1
	}

	now := time.Now()
	e.emit(ProgressEvent{Kind: EventTableCounting, TableName: table, Timestamp: now})
	total, err := e.source.GetRowCount(ctx, table)
	if err != nil {
		return fmt.Errorf("row count(%s): %w", table, err)
	}

	segs, err := e.pkRangeCheckpoints(ctx, table)
	if err != nil {
		return err
	}
	if segs == nil {
		pkMin, pkMax, err := e.source.GetPKRange(ctx, table, pkCol)
		if err != nil {
			// Table is empty or PK range unavailable — fall through to offset mode.
			return e.transferTableParallelOffset(ctx, schema, workers)
		}
		ranges := cutPKRange(pkMin, pkMax, workers)
		segs = make([]segCheckpoint, len(ranges))
		for i, r := range ranges {
			segs[i] = segCheckpoint{Count: len(ranges), Index: i, Segment: pkRangeSegment(r[0], r[1])}
			if err := e.saveSegCheckpoint(ctx, table, segs[i], 0); err != nil {
				return err
			}
		}
	}

	var copied int64
	queue := make(chan segCheckpoint, len(segs))
	for _, c := range segs {
		copied += c.Rows
		if !c.Done {
			queue <- c
		}
	}
	close(queue)
	if n := len(queue); n < workers {
		workers = n
	}

	if err := e.db.UpsertTableProgress(ctx, e.migrationID, adapters.TableProgress{
		TableName: table, Status: adapters.StatusInProgress,
		RowsTotal: total, RowsTransferred: copied, StartedAt: &now,
	}); err != nil {
		return err
	}
	e.emit(ProgressEvent{Kind: EventTableStart, TableName: table, RowsTotal: total, RowsTransferred: copied, Timestamp: time.Now()})

	var written atomic.Int64
	written.Store(copied)
	var progressMu sync.Mutex // checkpoints, progress rows and events in order
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range queue {
				if err := e.transferSegmentPK(workerCtx, table, pkCol, c, total, &written, &progressMu, batchSize); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = err
						cancel()
					}
					errMu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}

	done := time.Now()
	n := written.Load()
	// Validation and resume go by this status, so a table whose completed
	// write fails must fail rather than finish unrecorded (#138).
	if err := e.db.UpsertTableProgress(ctx, e.migrationID, adapters.TableProgress{
		TableName: table, Status: adapters.StatusCompleted,
		RowsTotal: total, RowsTransferred: n, CompletedAt: &done,
	}); err != nil {
		return err
	}
	e.emit(ProgressEvent{Kind: EventTableDone, TableName: table, RowsTransferred: n, RowsTotal: total, Timestamp: done})
	e.tableDone(table)
	return nil
}

// cutPKRange divides [pkMin, pkMax] into at most n ranges of equal width,
// both ends inclusive.
func cutPKRange(pkMin, pkMax int64, n int) [][2]int64 {
	if n < 1 {
		n = 1
	}
	// Width in uint64: pkMax - pkMin can overflow int64.
	span := uint64(pkMax-pkMin) + 1 // 0: the whole int64 range
	width := span / uint64(n)
	if span == 0 {
		width = (math.MaxUint64 / uint64(n)) + 1
	} else if span%uint64(n) != 0 || width == 0 {
		width++
	}
	var out [][2]int64
	for from := pkMin; ; {
		to := pkMax
		if uint64(pkMax-from) >= width {
			to = from + int64(width) - 1
		}
		out = append(out, [2]int64{from, to})
		if to == pkMax {
			return out
		}
		from = to + 1
	}
}

// transferSegmentPK copies the PK range c in batches, from its last
// written key on, saving its checkpoint and the table's progress after
// each batch and marking it done at the end.
func (e *Engine) transferSegmentPK(ctx context.Context, table, pkCol string, c segCheckpoint, total int64, written *atomic.Int64, progressMu *sync.Mutex, batchSize int) error {
	from, to, _ := parsePKRange(c.Segment)
	current := from
	doneSaved := false
	if c.LastKey != "" {
		last, err := strconv.ParseInt(c.LastKey, 10, 64)
		if err != nil {
			return fmt.Errorf("resume %s: bad PK range checkpoint %q", table, c.LastKey)
		}
		if last >= to {
			current = to
			c.Done = true
		} else {
			current = last + 1
		}
	}
	for !c.Done {
		if err := e.checkPause(ctx); err != nil {
			return err
		}

		t0 := time.Now()
		batch, err := e.source.ReadBatch(ctx, table, adapters.BatchOptions{
			Limit:     batchSize,
			PKCol:     pkCol,
			PKMin:     current,
			PKMax:     to,
			PKMaxIncl: true, // always inclusive — ranges are non-overlapping by construction
		})
		readDur := time.Since(t0)
		if err != nil {
			return fmt.Errorf("read pk-segment %s [%d, %d]: %w", table, current, to, err)
		}
		if batch.Size == 0 {
			break
		}

		t1 := time.Now()
		if err := e.writeBatch(ctx, table, batch); err != nil {
			return fmt.Errorf("write pk-segment %s [%d, %d]: %w", table, current, to, err)
		}
		writeDur := time.Since(t1)

		c.LastKey = strconv.FormatInt(batch.LastPK, 10)
		c.Rows += int64(batch.Size)
		c.Done = batch.LastPK >= to
		progressMu.Lock()
		err = e.saveSegCheckpoint(ctx, table, c, batch.Size)
		n := written.Add(int64(batch.Size))
		if err == nil {
			err = e.db.UpsertTableProgress(ctx, e.migrationID, adapters.TableProgress{
				TableName: table, Status: adapters.StatusInProgress, RowsTotal: total, RowsTransferred: n,
			})
		}
		if err == nil {
			e.emit(ProgressEvent{
				Kind: EventBatch, TableName: table, RowsTransferred: n, RowsTotal: total,
				BatchRows: batch.Size, BatchBytes: EstimateBatchBytes(batch.Records),
				ReadDuration: readDur, WriteDuration: writeDur, Timestamp: time.Now(),
			})
		}
		progressMu.Unlock()
		if err != nil {
			return err
		}
		doneSaved = c.Done
		// Advance past the last PK we just wrote.
		current = batch.LastPK + 1
	}
	if doneSaved {
		return nil // the last batch's checkpoint already says so
	}
	c.Done = true
	progressMu.Lock()
	defer progressMu.Unlock()
	return e.saveSegCheckpoint(ctx, table, c, 0)
}

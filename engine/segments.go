package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// A table of a source that can cut it into key ranges
// (adapters.SegmentSplitter: MongoDB, #201) is copied by the segment
// workers a range each, taking ranges from a shared queue. Every range has
// its own checkpoint, written before any row is copied and after each
// batch: "seg:" and segCheckpoint as JSON, batch_id the range's index + 1.
// A resumed run takes the ranges from those checkpoints rather than cutting
// the table again (a sample would cut it elsewhere), and goes on from each
// range's last key.

const segCheckpointPrefix = "seg:"

type segCheckpoint struct {
	Count   int    `json:"n"`
	Index   int    `json:"i"`
	Segment string `json:"seg"`
	LastKey string `json:"last,omitempty"`
	Rows    int64  `json:"rows"`
	Done    bool   `json:"done,omitempty"`
}

func (c segCheckpoint) encode() string {
	b, _ := json.Marshal(c)
	return segCheckpointPrefix + string(b)
}

func parseSegCheckpoint(s string) (segCheckpoint, bool) {
	var c segCheckpoint
	rest, ok := strings.CutPrefix(s, segCheckpointPrefix)
	if !ok || json.Unmarshal([]byte(rest), &c) != nil {
		return c, false
	}
	return c, c.Count > 0 && c.Index >= 0 && c.Index < c.Count && c.Segment != ""
}

// segmentSplitter returns the splitter to copy table with, or nil to copy
// it the usual way: a source that can't split, or a table with neither
// segment workers nor segment checkpoints. A table a previous run began
// copying the other way keeps that way (its checkpoint means something
// else), and one it began copying by segments keeps that, whatever the
// workers now.
func (e *Engine) segmentSplitter(ctx context.Context, table string) adapters.SegmentSplitter {
	ss, ok := e.source.(adapters.SegmentSplitter)
	if !ok {
		return nil
	}
	cp, _ := e.db.GetLastCheckpoint(ctx, e.migrationID, table)
	if cp != nil {
		if _, ok := parseSegCheckpoint(cp.LastPK); ok {
			return ss
		}
		return nil
	}
	if e.project.TransferConfig.SegmentWorkers <= 1 {
		return nil
	}
	return ss
}

// transferOneReader copies a table with one reader, pipelined when that's
// enabled.
func (e *Engine) transferOneReader(ctx context.Context, schema adapters.TableSchema) error {
	if e.project.TransferConfig.AsyncPipeline {
		return e.transferTablePipelined(ctx, schema)
	}
	return e.transferTableSequential(ctx, schema)
}

func (e *Engine) transferTableSegments(ctx context.Context, schema adapters.TableSchema, ss adapters.SegmentSplitter) error {
	table := schema.Name
	cfg := e.project.TransferConfig
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = defaultBatchSize
	}
	workers := cfg.SegmentWorkers
	if workers < 1 {
		workers = 1
	}

	now := time.Now()
	e.emit(ProgressEvent{Kind: EventTableCounting, TableName: table, Timestamp: now})
	total, err := e.source.GetRowCount(ctx, table)
	if err != nil {
		return fmt.Errorf("row count(%s): %w", table, err)
	}

	// The ranges, and how far each got, from an earlier run of this
	// migration; else cut the table now.
	var segs []segCheckpoint
	cps, err := e.db.ListCheckpoints(ctx, e.migrationID)
	if err != nil {
		return err
	}
	for _, cp := range cps {
		if cp.TableName != table {
			continue
		}
		c, ok := parseSegCheckpoint(cp.LastPK)
		if !ok {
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
			return fmt.Errorf("resume %s: its segment checkpoints are incomplete", table)
		}
	}
	if segs == nil {
		if total < int64(2*batchSize) {
			return e.transferOneReader(ctx, schema)
		}
		toks, err := ss.SplitSegments(ctx, table, workers)
		if err != nil {
			return fmt.Errorf("split %s: %w", table, err)
		}
		if len(toks) < 2 {
			return e.transferOneReader(ctx, schema)
		}
		segs = make([]segCheckpoint, len(toks))
		for i, tok := range toks {
			segs[i] = segCheckpoint{Count: len(toks), Index: i, Segment: tok}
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
	fail := func(err error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}

	copySegment := func(c segCheckpoint) error {
		for {
			if err := e.checkPause(workerCtx); err != nil {
				return err
			}
			t0 := time.Now()
			batch, err := e.source.ReadBatch(workerCtx, table, adapters.BatchOptions{
				Limit: batchSize, LastPK: c.LastKey, Segment: c.Segment,
			})
			readDur := time.Since(t0)
			if err != nil {
				return fmt.Errorf("read segment %d of %s: %w", c.Index+1, table, err)
			}
			if batch.Size == 0 {
				c.Done = true
				progressMu.Lock()
				err := e.saveSegCheckpoint(workerCtx, table, c, 0)
				progressMu.Unlock()
				return err
			}
			t1 := time.Now()
			// Through writeBatch, like every other copy path: it leaves out
			// excluded columns, applies transforms and renames.
			if err := e.writeBatch(workerCtx, table, batch); err != nil {
				return fmt.Errorf("write segment %d of %s: %w", c.Index+1, table, err)
			}
			writeDur := time.Since(t1)

			c.LastKey = batch.LastKey
			c.Rows += int64(batch.Size)
			progressMu.Lock()
			err = e.saveSegCheckpoint(workerCtx, table, c, batch.Size)
			n := written.Add(int64(batch.Size))
			if err == nil {
				err = e.db.UpsertTableProgress(workerCtx, e.migrationID, adapters.TableProgress{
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
			if batch.LastKey == "" {
				return fmt.Errorf("segment %d of %s: the source gave no key to go on from", c.Index+1, table)
			}
		}
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range queue {
				if err := copySegment(c); err != nil {
					fail(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}

	finished := time.Now()
	n := written.Load()
	if err := e.db.UpsertTableProgress(ctx, e.migrationID, adapters.TableProgress{
		TableName: table, Status: adapters.StatusCompleted,
		RowsTotal: total, RowsTransferred: n, CompletedAt: &finished,
	}); err != nil {
		return err
	}
	e.emit(ProgressEvent{Kind: EventTableDone, TableName: table, RowsTransferred: n, RowsTotal: total, Timestamp: finished})
	e.tableDone(table)
	return nil
}

func (e *Engine) saveSegCheckpoint(ctx context.Context, table string, c segCheckpoint, rows int) error {
	if err := e.db.SaveCheckpoint(ctx, adapters.Checkpoint{
		MigrationID: e.migrationID, TableName: table, BatchID: c.Index + 1,
		LastPK: c.encode(), RowsInBatch: rows, CreatedAt: time.Now(),
	}); err != nil {
		return fmt.Errorf("checkpoint %s: %w", table, err)
	}
	return nil
}

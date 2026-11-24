package stats

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/engine"
)

// resourceSampleInterval is how often the collector samples process resource usage.
const resourceSampleInterval = 3 * time.Second

// statsPersistInterval is how often the collector persists stats to storage.
const statsPersistInterval = 5 * time.Second

// StatsSaver is an interface for persisting stats snapshots.
// Implemented by state.MetaDB.
type StatsSaver interface {
	SaveMigrationStats(ctx context.Context, rec StatsRecord) error
}

// StatsRecord is the data persisted for each stats snapshot.
// Matches state.MigrationStatsRecord but defined here to avoid import cycle.
type StatsRecord struct {
	MigrationID      string
	Timestamp        time.Time
	ElapsedSecs      float64
	Phase            string
	RowsTotal        int64
	RowsTransferred  int64
	RatePerSec       float64
	ReadRate         float64
	WriteRate        float64
	TablesTotal      int
	TablesDone       int
	TablesFailed     int
	Goroutines       int
	MemAllocMB       float64
	MemSysMB         float64
	CPUPercent       float64
	BytesTransferred int64
	BytesPerSecond   float64
	ReadTimePercent  float64
	WriteTimePercent float64
}

// LatencyProbe is a function that probes connection latency to source and target.
// Returns latency in milliseconds, or nil if the probe failed.
type LatencyProbe func(ctx context.Context) (sourceMs, targetMs *float64)

// Collector consumes a stream of engine.ProgressEvents and maintains a
// thread-safe rolling snapshot of the migration's current statistics.
type Collector struct {
	migrationID string
	projectID   string
	events      <-chan engine.ProgressEvent
	log         *slog.Logger
	saver       StatsSaver   // optional; if set, stats are persisted periodically
	observer    Observer     // optional; sees every event after it is applied
	latency     LatencyProbe // optional; probes connection latency

	mu        sync.RWMutex
	snapshot  StatsSnapshot
	startedAt time.Time

	// per-table tracking — order preserved, status updated as events arrive
	tableIndex    map[string]int // name → index in snapshot.TableDetails
	tableRows     map[string]int64
	tableStarted  map[string]time.Time // for per-table elapsed logging

	// rolling rate calculation
	lastSampleTime  time.Time
	lastSampleRows  int64
	lastSampleBytes int64

	// bytes and I/O balance tracking
	bytesTransferred int64
	readTimePercent  float64 // EMA of % of batch time spent reading
	writeTimePercent float64 // EMA of % of batch time spent writing

	// latency tracking
	lastLatencyProbe time.Time
	sourceLatencyMs  *float64
	targetLatencyMs  *float64
}

// NewCollector creates a Collector for the given migration event stream.
// config carries the effective transfer settings (batch size, worker counts) for display.
func NewCollector(migrationID, projectID string, events <-chan engine.ProgressEvent, config MigrationConfig, log *slog.Logger) *Collector {
	now := time.Now()
	if log == nil {
		log = slog.Default()
	}
	return &Collector{
		migrationID:  migrationID,
		projectID:    projectID,
		events:       events,
		log:          log.With("migration_id", migrationID),
		startedAt:    now,
		tableIndex:   make(map[string]int),
		tableRows:    make(map[string]int64),
		tableStarted: make(map[string]time.Time),
		snapshot: StatsSnapshot{
			MigrationID: migrationID,
			ProjectID:   projectID,
			Phase:       "pending",
			StartedAt:   now,
			Config:      config,
		},
		lastSampleTime: now,
	}
}

// Observer is told about each event the collector applies, from the
// collector's own goroutine, and that the stream has ended. Used by the
// metrics package, which can't be called from here without an import cycle.
type Observer interface {
	Observe(ev engine.ProgressEvent)
	// Done is called once, after the engine closes its events channel.
	Done()
}

// SetObserver sets an observer for the event stream. Call before Start.
func (c *Collector) SetObserver(o Observer) {
	c.observer = o
}

// SetSaver sets the stats saver for persisting snapshots. Call before Start.
func (c *Collector) SetSaver(s StatsSaver) {
	c.saver = s
}

// SetLatencyProbe sets a function that probes connection latency. Call before Start.
// The probe is called every ~10 seconds to measure source and target latency.
func (c *Collector) SetLatencyProbe(probe LatencyProbe) {
	c.latency = probe
}

// Start begins consuming events in a background goroutine. It returns when the
// events channel is closed or ctx is cancelled.
func (c *Collector) Start(ctx context.Context) {
	// Closed once the main loop below has applied every event, including
	// whatever terminal one (EventComplete/EventError/EventCancelled) the
	// engine emits right before closing c.events. The persist goroutine
	// waits on this — rather than reacting to ctx.Done() on its own — so its
	// "final snapshot" write can't race ahead of that terminal event and
	// persist a stale in-flight phase (e.g. "paused").
	eventsDone := make(chan struct{})
	go func() {
		defer close(eventsDone)
		// Drain until the engine closes the events channel (always does, via
		// defer, on every exit path: success, failure, or cancellation) rather
		// than also racing ctx.Done() here. Cancelling a migration cancels this
		// same ctx, and if that raced ahead of the channel it could win before
		// the engine's final EventError/EventComplete was consumed, freezing
		// Snapshot() at a stale phase (e.g. "paused") forever.
		for ev := range c.events {
			c.apply(ev)
			if c.observer != nil {
				c.observer.Observe(ev)
			}
		}
		if c.observer != nil {
			c.observer.Done()
		}
	}()

	// Periodically sample resource usage in the background.
	go func() {
		ticker := time.NewTicker(resourceSampleInterval)
		defer ticker.Stop()
		sampleCount := 0
		// Fire immediately so the first stats snapshot already has resource data.
		sample := engine.SampleResource()
		// Probe latency on first sample
		if c.latency != nil {
			c.probeLatency(ctx)
			sample.SourceLatencyMs = c.sourceLatencyMs
			sample.TargetLatencyMs = c.targetLatencyMs
		}
		c.apply(engine.ProgressEvent{
			Kind:     engine.EventResourceSample,
			Resource: sample,
		})
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				sampleCount++
				sample := engine.SampleResource()
				// Probe latency every ~10 seconds (every 3-4 resource samples)
				if c.latency != nil && sampleCount%3 == 0 {
					c.probeLatency(ctx)
				}
				sample.SourceLatencyMs = c.sourceLatencyMs
				sample.TargetLatencyMs = c.targetLatencyMs
				c.apply(engine.ProgressEvent{
					Kind:     engine.EventResourceSample,
					Resource: sample,
				})
			}
		}
	}()

	// Periodically persist stats to storage if a saver is configured.
	if c.saver != nil {
		go func() {
			ticker := time.NewTicker(statsPersistInterval)
			defer ticker.Stop()
			for {
				select {
				case <-eventsDone:
					// Persist the final snapshot now that every event (including
					// the terminal one) has been applied. Use a ctx that ignores
					// ctx's own cancellation — otherwise the write silently fails
					// (e.g. on a user Cancel, which is exactly when we most want
					// the final "cancelled" data point saved).
					c.persistSnapshot(context.WithoutCancel(ctx))
					return
				case <-ticker.C:
					c.persistSnapshot(ctx)
				}
			}
		}()
	}
}

// Snapshot returns a point-in-time copy of the current statistics.
func (c *Collector) Snapshot() StatsSnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s := c.snapshot
	// Copy the slices so the caller can't reorder or edit the collector's own
	// rows: tableIndex addresses TableDetails by position (#125).
	s.TableDetails = slices.Clone(s.TableDetails)
	s.Errors = slices.Clone(s.Errors)
	s.ElapsedSeconds = time.Since(c.startedAt).Seconds()
	// Recompute Rows.Total and Rows.Transferred from per-table values.
	// This is more robust than tracking increments across multiple event handlers.
	var totalRows, totalTransferred int64
	for _, t := range s.TableDetails {
		totalRows += t.Total
		totalTransferred += t.Transferred
	}
	s.Rows.Total = totalRows
	s.Rows.Transferred = totalTransferred

	// Decay rate if no batches have arrived recently (e.g., bulk copy setup).
	// After 3s of no progress, start decaying; floor at 10% to keep ETA meaningful.
	timeSinceLastBatch := time.Since(c.lastSampleTime).Seconds()
	if timeSinceLastBatch > 3.0 && s.Rows.RatePerSecond > 0 {
		decayFactor := 1.0 - (timeSinceLastBatch-3.0)/12.0
		if decayFactor < 0.1 {
			decayFactor = 0.1 // floor at 10% to avoid showing 0
		}
		s.Rows.RatePerSecond *= decayFactor
	}

	// Recompute ETA using the freshly computed totals and decayed rate.
	if s.Rows.RatePerSecond > 0 && s.Rows.Total > s.Rows.Transferred {
		s.ETASeconds = float64(s.Rows.Total-s.Rows.Transferred) / s.Rows.RatePerSecond
	} else {
		s.ETASeconds = 0
	}

	// Add bytes and I/O balance metrics
	s.Rows.BytesTransferred = c.bytesTransferred
	s.Rows.ReadTimePercent = c.readTimePercent
	s.Rows.WriteTimePercent = c.writeTimePercent

	// Decay bytes rate alongside row rate
	if timeSinceLastBatch > 3.0 && s.Rows.BytesPerSecond > 0 {
		decayFactor := 1.0 - (timeSinceLastBatch-3.0)/12.0
		if decayFactor < 0.1 {
			decayFactor = 0.1
		}
		s.Rows.BytesPerSecond *= decayFactor
	}

	return s
}

// persistSnapshot saves the current stats snapshot to storage.
func (c *Collector) persistSnapshot(ctx context.Context) {
	if c.saver == nil {
		return
	}
	snap := c.Snapshot()

	var goroutines int
	var memAllocMB, memSysMB, cpuPercent float64
	if snap.Resource != nil {
		goroutines = snap.Resource.Goroutines
		memAllocMB = snap.Resource.MemAllocMB
		memSysMB = snap.Resource.MemSysMB
		cpuPercent = snap.Resource.CPUPercent
	}

	rec := StatsRecord{
		MigrationID:      snap.MigrationID,
		Timestamp:        time.Now(),
		ElapsedSecs:      snap.ElapsedSeconds,
		Phase:            snap.Phase,
		RowsTotal:        snap.Rows.Total,
		RowsTransferred:  snap.Rows.Transferred,
		RatePerSec:       snap.Rows.RatePerSecond,
		ReadRate:         snap.Rows.ReadRate,
		WriteRate:        snap.Rows.WriteRate,
		TablesTotal:      snap.Tables.Total,
		TablesDone:       snap.Tables.Completed,
		TablesFailed:     snap.Tables.Failed,
		Goroutines:       goroutines,
		MemAllocMB:       memAllocMB,
		MemSysMB:         memSysMB,
		CPUPercent:       cpuPercent,
		BytesTransferred: snap.Rows.BytesTransferred,
		BytesPerSecond:   snap.Rows.BytesPerSecond,
		ReadTimePercent:  snap.Rows.ReadTimePercent,
		WriteTimePercent: snap.Rows.WriteTimePercent,
	}

	if err := c.saver.SaveMigrationStats(ctx, rec); err != nil {
		c.log.Warn("failed to persist stats", "error", err)
	}
}

// apply processes a single event and updates the internal snapshot.
func (c *Collector) apply(ev engine.ProgressEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s := &c.snapshot

	switch ev.Kind {
	case engine.EventMigrationStart:
		for _, name := range ev.TableNames {
			if _, exists := c.tableIndex[name]; !exists {
				count := ev.TableCounts[name]
				s.Rows.Total += count
				idx := len(s.TableDetails)
				s.TableDetails = append(s.TableDetails, TableDetail{
					Name:   name,
					Status: "pending",
					Total:  count,
				})
				c.tableIndex[name] = idx
			}
		}
		// Log schema for each table.
		for _, schema := range ev.TableSchemas {
			cols := make([]string, len(schema.Columns))
			for i, col := range schema.Columns {
				cols[i] = col.Name + ":" + col.Type
			}
			c.log.Info("migration.table_schema",
				"table", schema.Name,
				"columns", len(schema.Columns),
				"schema", strings.Join(cols, ", "),
				"indexes", len(schema.Indexes),
				"foreign_keys", len(schema.ForeignKeys),
			)
		}

	case engine.EventTableCounting:
		// Worker picked up the table and is counting rows.
		s.Phase = "in_progress"
		s.CurrentTable = ev.TableName
		if idx, ok := c.tableIndex[ev.TableName]; ok {
			// Only update status if not already past counting.
			if s.TableDetails[idx].Status == "pending" {
				s.TableDetails[idx].Status = "counting"
				s.Tables.Total++
				s.Tables.InProgress++
			}
		} else {
			// Table not yet registered.
			idx := len(s.TableDetails)
			s.TableDetails = append(s.TableDetails, TableDetail{
				Name:   ev.TableName,
				Status: "counting",
			})
			c.tableIndex[ev.TableName] = idx
			s.Tables.Total++
			s.Tables.InProgress++
		}

	case engine.EventTableStart:
		s.Phase = "in_progress"
		s.CurrentTable = ev.TableName
		c.tableStarted[ev.TableName] = time.Now()
		if idx, ok := c.tableIndex[ev.TableName]; ok {
			// Table already registered from EventMigrationStart or EventTableCounting.
			// Update total now that counting is done.
			if s.TableDetails[idx].Total == 0 && ev.RowsTotal > 0 {
				s.Rows.Total += ev.RowsTotal
				s.TableDetails[idx].Total = ev.RowsTotal
			}
			// Only count as new in-progress if not already counted.
			if s.TableDetails[idx].Status != "in_progress" && s.TableDetails[idx].Status != "counting" {
				s.Tables.Total++
				s.Tables.InProgress++
			}
			s.TableDetails[idx].Status = "in_progress"
		} else {
			// Table not yet registered (EventMigrationStart was dropped).
			s.Rows.Total += ev.RowsTotal
			s.Tables.Total++
			s.Tables.InProgress++
			idx = len(s.TableDetails)
			s.TableDetails = append(s.TableDetails, TableDetail{
				Name:   ev.TableName,
				Status: "in_progress",
				Total:  ev.RowsTotal,
			})
			c.tableIndex[ev.TableName] = idx
		}
		c.log.Info("migration.table_started",
			"table", ev.TableName,
			"rows_total", ev.RowsTotal,
		)

	case engine.EventBatch:
		s.CurrentTable = ev.TableName
		s.Rows.Transferred = c.totalTransferred(ev)
		c.updateRate(s)
		c.updateReadWriteRates(s, ev)
		// Ensure table is in tableIndex (EventTableStart may have been dropped).
		idx, ok := c.tableIndex[ev.TableName]
		if !ok {
			// Table not registered yet. Add it but DON'T add to Rows.Total here —
			// it may have been counted in EventMigrationStart already. We'll fix
			// the total below if transferred exceeds it.
			idx = len(s.TableDetails)
			s.TableDetails = append(s.TableDetails, TableDetail{
				Name:   ev.TableName,
				Status: "in_progress",
				Total:  ev.RowsTotal,
			})
			c.tableIndex[ev.TableName] = idx
		}
		s.TableDetails[idx].Transferred = ev.RowsTransferred
		s.TableDetails[idx].Status = "in_progress"
		// Update total if transferred exceeds it (MongoDB estimates can be low).
		if ev.RowsTransferred > s.TableDetails[idx].Total {
			diff := ev.RowsTransferred - s.TableDetails[idx].Total
			s.TableDetails[idx].Total = ev.RowsTransferred
			s.Rows.Total += diff
		}
		if s.Rows.RatePerSecond > 0 && s.Rows.Total > s.Rows.Transferred {
			s.ETASeconds = float64(s.Rows.Total-s.Rows.Transferred) / s.Rows.RatePerSecond
		}

	case engine.EventTableDone:
		s.Rows.Transferred = c.totalTransferred(ev)
		// Ensure table is in tableIndex (earlier events may have been dropped).
		idx, ok := c.tableIndex[ev.TableName]
		if !ok {
			// Table not registered yet. Don't add to Rows.Total here — it may
			// have been counted in EventMigrationStart.
			idx = len(s.TableDetails)
			s.TableDetails = append(s.TableDetails, TableDetail{
				Name:  ev.TableName,
				Total: ev.RowsTotal,
			})
			c.tableIndex[ev.TableName] = idx
		} else {
			// Only decrement InProgress if we previously counted it.
			if s.TableDetails[idx].Status == "in_progress" {
				s.Tables.InProgress--
			}
		}
		s.Tables.Completed++
		s.TableDetails[idx].Status = "done"
		s.TableDetails[idx].Transferred = ev.RowsTransferred
		// When a table is done, we know the exact row count. Update Total to match
		// RowsTransferred regardless of direction (handles both under- and over-estimates).
		if s.TableDetails[idx].Total != ev.RowsTransferred {
			diff := ev.RowsTransferred - s.TableDetails[idx].Total
			s.TableDetails[idx].Total = ev.RowsTransferred
			s.Rows.Total += diff
		}
		elapsed := time.Since(c.tableStarted[ev.TableName])
		c.log.Info("migration.table_completed",
			"table", ev.TableName,
			"rows_transferred", ev.RowsTransferred,
			"elapsed", fmt.Sprintf("%.1fs", elapsed.Seconds()),
		)

	case engine.EventTableFailed:
		// Ensure table is in tableIndex (earlier events may have been dropped).
		idx, ok := c.tableIndex[ev.TableName]
		if !ok {
			// Table not registered yet. Don't add to Rows.Total here — it may
			// have been counted in EventMigrationStart.
			idx = len(s.TableDetails)
			s.TableDetails = append(s.TableDetails, TableDetail{
				Name:  ev.TableName,
				Total: ev.RowsTotal,
			})
			c.tableIndex[ev.TableName] = idx
		} else {
			if s.TableDetails[idx].Status == "in_progress" {
				s.Tables.InProgress--
			}
		}
		s.Tables.Failed++
		s.TableDetails[idx].Status = "failed"
		if ev.Err != nil {
			s.TableDetails[idx].Error = ev.Err.Error()
		}
		c.log.Error("migration.table_failed",
			"table", ev.TableName,
			"error", ev.Err,
		)

	case engine.EventTableCancelled:
		// Ensure table is in tableIndex (earlier events may have been dropped).
		idx, ok := c.tableIndex[ev.TableName]
		if !ok {
			idx = len(s.TableDetails)
			s.TableDetails = append(s.TableDetails, TableDetail{
				Name:  ev.TableName,
				Total: ev.RowsTotal,
			})
			c.tableIndex[ev.TableName] = idx
		} else {
			if s.TableDetails[idx].Status == "in_progress" {
				s.Tables.InProgress--
			}
		}
		s.Tables.Cancelled++
		s.TableDetails[idx].Status = "cancelled"
		c.log.Info("migration.table_cancelled", "table", ev.TableName)

	case engine.EventComplete:
		s.Phase = "complete"
		s.CurrentTable = ""
		s.ETASeconds = 0
		elapsed := time.Since(c.startedAt)
		c.log.Info("migration.completed",
			"rows_transferred", s.Rows.Transferred,
			"elapsed", fmt.Sprintf("%.1fs", elapsed.Seconds()),
			"tables_completed", s.Tables.Completed,
			"tables_failed", s.Tables.Failed,
		)

	case engine.EventSnapshotDone:
		// A live migration's copy is done; its stream is reported by the
		// live manager, not here.
		s.Phase = "snapshot_done"
		s.CurrentTable = ""
		s.ETASeconds = 0
		c.log.Info("migration.snapshot_done",
			"rows_transferred", s.Rows.Transferred,
			"elapsed", fmt.Sprintf("%.1fs", time.Since(c.startedAt).Seconds()),
			"tables_completed", s.Tables.Completed,
		)

	case engine.EventError:
		s.Phase = "failed"
		if ev.Err != nil {
			s.Errors = append(s.Errors, ev.Err.Error())
		}
		elapsed := time.Since(c.startedAt)
		c.log.Error("migration.failed",
			"error", ev.Err,
			"elapsed", fmt.Sprintf("%.1fs", elapsed.Seconds()),
		)

	case engine.EventCancelled:
		s.Phase = "cancelled"
		s.CurrentTable = ""
		s.ETASeconds = 0
		elapsed := time.Since(c.startedAt)
		c.log.Info("migration.cancelled_by_user", "elapsed", fmt.Sprintf("%.1fs", elapsed.Seconds()))

	case engine.EventPaused:
		s.Phase = "paused"
		c.log.Info("migration.paused")

	case engine.EventResumed:
		s.Phase = "in_progress"
		c.lastSampleTime = time.Now()
		c.lastSampleRows = s.Rows.Transferred
		c.log.Info("migration.resumed")

	case engine.EventSchemaPhase:
		s.Phase = "schema"

	case engine.EventPostSchemaPhase:
		s.Phase = "post_schema"

	case engine.EventPostSchemaItem:
		s.PostSchemaStatus = ev.PostSchemaMsg

	case engine.EventResourceSample:
		if ev.Resource == nil {
			break
		}
		s.Resource = &ResourceStats{
			Goroutines:      ev.Resource.Goroutines,
			MemAllocMB:      ev.Resource.MemAllocMB,
			MemSysMB:        ev.Resource.MemSysMB,
			GCNum:           ev.Resource.GCNum,
			CPUPercent:      ev.Resource.CPUPercent,
			SourceLatencyMs: ev.Resource.SourceLatencyMs,
			TargetLatencyMs: ev.Resource.TargetLatencyMs,
		}
	}

	s.Tables.Pending = s.Tables.Total - s.Tables.Completed - s.Tables.InProgress - s.Tables.Failed
}

// totalTransferred records the latest per-table row count from the event and
// returns the sum across all tables.
func (c *Collector) totalTransferred(ev engine.ProgressEvent) int64 {
	c.tableRows[ev.TableName] = ev.RowsTransferred
	var total int64
	for _, n := range c.tableRows {
		total += n
	}
	return total
}

// updateReadWriteRates computes per-batch EMA read and write rates, bytes rate,
// and I/O time balance from timing data.
func (c *Collector) updateReadWriteRates(s *StatsSnapshot, ev engine.ProgressEvent) {
	if ev.BatchRows <= 0 {
		return
	}
	const alpha = 0.3

	// Track bytes transferred
	if ev.BatchBytes > 0 {
		c.bytesTransferred += ev.BatchBytes
	}

	// Compute read/write rates in rows/s
	if ev.ReadDuration > 0 {
		instant := float64(ev.BatchRows) / ev.ReadDuration.Seconds()
		if s.Rows.ReadRate == 0 {
			s.Rows.ReadRate = instant
		} else {
			s.Rows.ReadRate = alpha*instant + (1-alpha)*s.Rows.ReadRate
		}
	}
	if ev.WriteDuration > 0 {
		instant := float64(ev.BatchRows) / ev.WriteDuration.Seconds()
		if s.Rows.WriteRate == 0 {
			s.Rows.WriteRate = instant
		} else {
			s.Rows.WriteRate = alpha*instant + (1-alpha)*s.Rows.WriteRate
		}
	}

	// Compute I/O time balance (% of batch time spent reading vs writing)
	totalDuration := ev.ReadDuration + ev.WriteDuration
	if totalDuration > 0 {
		instantReadPct := float64(ev.ReadDuration) / float64(totalDuration) * 100
		instantWritePct := float64(ev.WriteDuration) / float64(totalDuration) * 100
		if c.readTimePercent == 0 && c.writeTimePercent == 0 {
			c.readTimePercent = instantReadPct
			c.writeTimePercent = instantWritePct
		} else {
			c.readTimePercent = alpha*instantReadPct + (1-alpha)*c.readTimePercent
			c.writeTimePercent = alpha*instantWritePct + (1-alpha)*c.writeTimePercent
		}
	}
}

// updateRate computes an exponentially-smoothed rows/sec and bytes/sec rate.
func (c *Collector) updateRate(s *StatsSnapshot) {
	now := time.Now()
	elapsed := now.Sub(c.lastSampleTime).Seconds()
	if elapsed < 1.0 {
		return
	}
	// Compute rows/sec rate
	deltaRows := s.Rows.Transferred - c.lastSampleRows
	if deltaRows > 0 && elapsed > 0 {
		instant := float64(deltaRows) / elapsed
		if s.Rows.RatePerSecond == 0 {
			s.Rows.RatePerSecond = instant
		} else {
			s.Rows.RatePerSecond = 0.3*instant + 0.7*s.Rows.RatePerSecond
		}
	}
	// Compute bytes/sec rate
	deltaBytes := c.bytesTransferred - c.lastSampleBytes
	if deltaBytes > 0 && elapsed > 0 {
		instant := float64(deltaBytes) / elapsed
		if s.Rows.BytesPerSecond == 0 {
			s.Rows.BytesPerSecond = instant
		} else {
			s.Rows.BytesPerSecond = 0.3*instant + 0.7*s.Rows.BytesPerSecond
		}
	}
	c.lastSampleTime = now
	c.lastSampleRows = s.Rows.Transferred
	c.lastSampleBytes = c.bytesTransferred
}

// probeLatency calls the latency probe function and stores the results.
func (c *Collector) probeLatency(ctx context.Context) {
	if c.latency == nil {
		return
	}
	c.sourceLatencyMs, c.targetLatencyMs = c.latency(ctx)
	c.lastLatencyProbe = time.Now()
}

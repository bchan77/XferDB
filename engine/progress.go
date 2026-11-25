package engine

import (
	"runtime"
	"runtime/metrics"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// EventKind classifies a progress event.
type EventKind string

const (
	EventMigrationStart  EventKind = "migration_start" // emitted once with all table names
	EventTableCounting   EventKind = "table_counting"  // table picked up by worker; counting rows
	EventTableStart      EventKind = "table_start"     // row count done; data transfer starting
	EventBatch           EventKind = "batch"
	EventTableDone       EventKind = "table_done"
	EventTableFailed     EventKind = "table_failed"    // table failed; migration continues
	EventTableCancelled  EventKind = "table_cancelled" // table's transfer stopped because the migration was cancelled
	EventComplete        EventKind = "complete"
	// EventSnapshotDone ends a live migration's snapshot run (#102): the
	// rows are copied and the stream carries the migration on.
	EventSnapshotDone EventKind = "snapshot_done"
	EventError           EventKind = "error"
	EventCancelled       EventKind = "cancelled" // migration stopped by explicit user cancel/delete, not a real failure
	EventPaused          EventKind = "paused"
	EventResumed         EventKind = "resumed"
	EventSchemaPhase     EventKind = "schema_phase"
	EventPostSchemaPhase EventKind = "post_schema_phase"
	EventPostSchemaItem  EventKind = "post_schema_item" // one index/constraint being built
	EventResourceSample  EventKind = "resource_sample"
)

// ResourceSample holds a point-in-time snapshot of process resource usage.
type ResourceSample struct {
	Goroutines      int      // current number of goroutines
	MemAllocMB      float64  // heap memory currently allocated (MiB)
	MemSysMB        float64  // total memory obtained from the OS (MiB)
	GCNum           uint32   // number of completed GC cycles
	CPUPercent      float64  // % of one logical CPU; >100 means multiple cores in use
	SourceLatencyMs *float64 // connection latency to source (ms), nil if not measured recently
	TargetLatencyMs *float64 // connection latency to target (ms), nil if not measured recently
}

// ProgressEvent is emitted by the engine after each meaningful state change.
// The stats collector and WebSocket handler both consume this channel.
type ProgressEvent struct {
	MigrationID     string
	Kind            EventKind
	TableName       string
	TableNames      []string                  // set only for EventMigrationStart
	TableCounts     map[string]int64          // set only for EventMigrationStart: table → row count
	TableSchemas    []adapters.TableSchema    // set only for EventMigrationStart: full column info
	RowsTransferred int64
	RowsTotal       int64
	Timestamp       time.Time
	Err             error // set only for EventError
	// Batch timing — set only for EventBatch; used to compute separate read/write rates.
	BatchRows     int           // rows in this specific batch (not cumulative)
	BatchBytes    int64         // estimated bytes in this batch
	ReadDuration  time.Duration // time spent in source.ReadBatch
	WriteDuration time.Duration // time spent in target.WriteBatch
	// Post-schema progress — set only for EventPostSchemaItem.
	PostSchemaMsg string
	// Resource sample — set only for EventResourceSample.
	Resource *ResourceSample
}

// --- Resource sampling -------------------------------------------------------

var prevCPU struct {
	t       time.Time
	cpuSecs float64
}

// SampleResource reads current process resource usage and returns a ResourceSample.
// CPUPercent is derived from the Go runtime's scheduler CPU accounting
// (/cpu/classes/total:cpu-seconds), sampled as a delta between calls.
// Values above 100 indicate multiple cores in use (same semantics as top(1)).
func SampleResource() *ResourceSample {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	samples := []metrics.Sample{
		{Name: "/cpu/classes/total:cpu-seconds"},
		{Name: "/cpu/classes/idle:cpu-seconds"},
	}
	metrics.Read(samples)
	cpuNow := samples[0].Value.Float64() - samples[1].Value.Float64()
	wallNow := time.Now()

	var cpuPercent float64
	if !prevCPU.t.IsZero() {
		wallDelta := wallNow.Sub(prevCPU.t).Seconds()
		if wallDelta > 0 {
			cpuPercent = (cpuNow - prevCPU.cpuSecs) / wallDelta * 100
		}
	}
	prevCPU.t = wallNow
	prevCPU.cpuSecs = cpuNow

	return &ResourceSample{
		Goroutines: runtime.NumGoroutine(),
		MemAllocMB: float64(ms.Alloc) / 1024 / 1024,
		MemSysMB:   float64(ms.Sys) / 1024 / 1024,
		GCNum:      ms.NumGC,
		CPUPercent: cpuPercent,
	}
}

// EstimateBatchBytes estimates the byte size of a batch by sampling a few
// records and extrapolating. This is a heuristic; actual network/disk bytes
// will vary based on encoding and compression.
func EstimateBatchBytes(records []map[string]interface{}) int64 {
	if len(records) == 0 {
		return 0
	}
	// Sample up to 10 records evenly distributed across the batch.
	sampleSize := min(10, len(records))
	step := len(records) / sampleSize
	if step < 1 {
		step = 1
	}
	var totalBytes int64
	sampled := 0
	for i := 0; i < len(records) && sampled < sampleSize; i += step {
		totalBytes += estimateRecordSize(records[i])
		sampled++
	}
	if sampled == 0 {
		return 0
	}
	avgSize := totalBytes / int64(sampled)
	return avgSize * int64(len(records))
}

// estimateRecordSize estimates the byte size of a single record.
func estimateRecordSize(record map[string]interface{}) int64 {
	var size int64
	for _, v := range record {
		size += estimateValueSize(v)
	}
	return size
}

// estimateValueSize estimates the byte size of a value.
func estimateValueSize(v interface{}) int64 {
	switch val := v.(type) {
	case nil:
		return 0
	case bool:
		return 1
	case int:
		return 8
	case int8, uint8:
		return 1
	case int16, uint16:
		return 2
	case int32, uint32, float32:
		return 4
	case int64, uint64, float64:
		return 8
	case string:
		return int64(len(val))
	case []byte:
		return int64(len(val))
	case time.Time:
		return 8
	default:
		// For complex types (slices, maps, etc.), estimate ~100 bytes.
		return 100
	}
}

package summary

import (
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Migration is GET /migrations/:id/summary: what the run did, from
// the metadb (always current), and the source and target compared object
// by object, as captured when the run ended (or by POST .../summary).
type Migration struct {
	MigrationID string                   `json:"migration_id"`
	ProjectID   string                   `json:"project_id"`
	Mode        string                   `json:"mode"`
	Status      adapters.MigrationStatus `json:"status"`
	Error       string                   `json:"error,omitempty"`
	StartedAt   *time.Time               `json:"started_at,omitempty"`
	CompletedAt *time.Time               `json:"completed_at,omitempty"`
	// DurationSeconds runs from start to completion, or to now while the
	// migration runs.
	DurationSeconds float64 `json:"duration_seconds,omitempty"`

	Tables struct {
		Selected  int `json:"selected"`
		Completed int `json:"completed"`
		Failed    int `json:"failed"`
		Other     int `json:"other"` // pending, running, paused, cancelled
	} `json:"tables"`
	RowsTotal       int64 `json:"rows_total"`
	RowsTransferred int64 `json:"rows_transferred"`
	// FailedTables names the tables that failed, with why.
	FailedTables []adapters.TableProgress `json:"failed_tables,omitempty"`

	// SchemaSteps counts the indexes and constraints created after the
	// copy, by kind and status.
	SchemaSteps []SchemaStepCount `json:"schema_steps,omitempty"`

	// Validation is the latest validation of this migration, if any.
	Validation *Validation `json:"validation,omitempty"`

	// Objects compares the two databases; nil until captured.
	Objects *Inventories `json:"objects,omitempty"`
	// ObjectsPending says, while Objects is nil, whether this server is
	// still going to capture them: false for a run it never captured
	// (one interrupted by a server restart) or isn't capturing yet. Nil
	// from a server older than this field (#285).
	ObjectsPending *bool `json:"objects_pending,omitempty"`
}

// SchemaStepCount is how many post-schema steps of a kind ended how.
type SchemaStepCount struct {
	Kind   string `json:"kind"`
	Done   int    `json:"done"`
	Failed int    `json:"failed"`
	// Skipped: foreign keys to a table the run didn't select and the target
	// doesn't have (#257), left out rather than failing the run.
	Skipped int `json:"skipped,omitempty"`
	Other   int `json:"other,omitempty"` // running or interrupted
}

// Validation is a validation run's outcome, table results counted.
type Validation struct {
	ID      string                   `json:"id"`
	Level   string                   `json:"level"`
	Status  adapters.MigrationStatus `json:"status"`
	Results map[string]int           `json:"results"` // result -> tables
}

// Labels names each kind for people.
var Labels = map[string]string{
	adapters.KindSchema:           "Schemas",
	adapters.KindTable:            "Tables",
	adapters.KindView:             "Views",
	adapters.KindMaterializedView: "Materialized views",
	adapters.KindPrimaryKey:       "Primary keys",
	adapters.KindIndex:            "Indexes",
	adapters.KindForeignKey:       "Foreign keys",
	adapters.KindCheck:            "Check constraints",
	adapters.KindTrigger:          "Triggers",
	adapters.KindSequence:         "Sequences",
	adapters.KindFunction:         "Functions",
	adapters.KindProcedure:        "Procedures",
	adapters.KindPackage:          "Packages",
	adapters.KindType:             "Types",
	adapters.KindExtension:        "Extensions",
	adapters.KindEvent:            "Events",
	adapters.KindSynonym:          "Synonyms",
}

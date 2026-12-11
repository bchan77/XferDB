package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/cdc/live"
	"gitea.homelab.local/nextdevops/XferDB/registry"
	"gitea.homelab.local/nextdevops/XferDB/state"
	"gitea.homelab.local/nextdevops/XferDB/summary"
)

// summaryTimeout bounds one capture: both inventories, connections included.
const summaryTimeout = 2 * time.Minute

// GetSummary handles GET /api/v1/migrations/{id}/summary.
func (h *MigrationsHandler) GetSummary(w http.ResponseWriter, r *http.Request) {
	s, err := BuildSummary(r.Context(), h.DB, r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s)
}

// RefreshSummary handles POST /api/v1/migrations/{id}/summary: compares
// the source and target again now (a migration from before summaries, or
// a target changed since), then answers as GET does.
func (h *MigrationsHandler) RefreshSummary(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	mig, err := h.DB.GetMigration(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "migration not found")
		return
	}
	// The project as this migration ran it (its table selection).
	p, err := live.ProjectFor(r.Context(), h.DB, mig)
	if err != nil {
		writeError(w, http.StatusNotFound, "project not found")
		return
	}
	if err := CaptureSummary(r.Context(), h.DB, id, p); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s, err := BuildSummary(r.Context(), h.DB, id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s)
}

// summaryPending holds the migrations whose object comparison this
// server is going to capture: from the start of the run (so a client that
// sees the run end before the capture begins keeps waiting) until the
// capture is saved or has failed. A migration not in it gets no summary
// unless one is asked for (POST), so clients needn't wait for one (#285).
var summaryPending sync.Map

func markSummaryPending(id string)  { summaryPending.Store(id, struct{}{}) }
func clearSummaryPending(id string) { summaryPending.Delete(id) }

func isSummaryPending(id string) bool {
	_, ok := summaryPending.Load(id)
	return ok
}

// captureSummaryAfter captures a migration's object comparison once its
// run has ended, in the background; a failure is only logged, the GET
// still answering with the run's numbers.
func captureSummaryAfter(db *state.MetaDB, id string, p *adapters.Project, log *slog.Logger) {
	markSummaryPending(id)
	go func() {
		defer clearSummaryPending(id)
		if err := CaptureSummary(context.Background(), db, id, p); err != nil {
			log.Warn("migration.summary", "error", err)
			return
		}
		log.Info("migration.summary", "captured", true)
	}()
}

// CaptureSummaryAfter is captureSummaryAfter for the server's live
// migration hook (a cutover completing).
func CaptureSummaryAfter(db *state.MetaDB, id string, p *adapters.Project, log *slog.Logger) {
	captureSummaryAfter(db, id, p, log)
}

// CaptureSummary inventories p's source and target, compares them, with
// the migration's tables as the selection, and saves the result. A side
// that can't be inventoried is recorded with its error.
func CaptureSummary(ctx context.Context, db *state.MetaDB, id string, p *adapters.Project) error {
	ctx, cancel := context.WithTimeout(ctx, summaryTimeout)
	defer cancel()
	inv := summary.Inventories{
		CapturedAt: time.Now().UTC(),
		SourceType: p.SourceConfig.Type,
		TargetType: p.TargetConfig.Type,
	}
	src, err := sourceInventory(ctx, p.SourceConfig)
	if err != nil {
		inv.SourceError = err.Error()
	}
	tgt, err := targetInventory(ctx, p.TargetConfig)
	if err != nil {
		inv.TargetError = err.Error()
	}
	// The migration's tables; a run that failed before recording any
	// still has its table selection (--tables).
	var selected map[string]bool
	if progress, err := db.GetTableProgress(ctx, id); err == nil && len(progress) > 0 {
		selected = make(map[string]bool, len(progress))
		for _, tp := range progress {
			selected[strings.ToLower(tp.TableName)] = true
		}
	} else if len(p.TransferConfig.Tables) > 0 {
		selected = make(map[string]bool, len(p.TransferConfig.Tables))
		for _, t := range p.TransferConfig.Tables {
			selected[strings.ToLower(t)] = true
		}
	}
	inv.Objects = summary.Compare(src, tgt, selected, p.TransferConfig.RenameTables)
	b, err := json.Marshal(inv)
	if err != nil {
		return err
	}
	return db.SaveMigrationSummary(ctx, id, b, inv.CapturedAt)
}

func sourceInventory(ctx context.Context, cfg adapters.ConnectionConfig) (*adapters.Inventory, error) {
	src, err := registry.NewSource(cfg.Type)
	if err != nil {
		return nil, err
	}
	l, ok := src.(adapters.InventoryLister)
	if !ok {
		return nil, fmt.Errorf("%s sources can't list their objects", cfg.Type)
	}
	if err := src.Connect(ctx, cfg); err != nil {
		return nil, fmt.Errorf("connect source: %s", friendlyConnectError(err))
	}
	defer src.Close()
	return l.Inventory(ctx)
}

func targetInventory(ctx context.Context, cfg adapters.ConnectionConfig) (*adapters.Inventory, error) {
	tgt, err := registry.NewTarget(cfg.Type)
	if err != nil {
		return nil, err
	}
	l, ok := tgt.(adapters.InventoryLister)
	if !ok {
		return nil, fmt.Errorf("%s targets can't list their objects", cfg.Type)
	}
	if err := tgt.Connect(ctx, cfg); err != nil {
		return nil, fmt.Errorf("connect target: %s", friendlyConnectError(err))
	}
	defer tgt.Close()
	return l.Inventory(ctx)
}

// BuildSummary assembles migration id's summary from the metadb.
func BuildSummary(ctx context.Context, db *state.MetaDB, id string) (*summary.Migration, error) {
	mig, err := db.GetMigration(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("migration not found")
	}
	s := &summary.Migration{
		MigrationID: mig.ID, ProjectID: mig.ProjectID, Mode: mig.Mode, Status: mig.Status,
		Error: mig.Error, StartedAt: mig.StartedAt, CompletedAt: mig.CompletedAt,
	}
	if mig.StartedAt != nil {
		end := time.Now()
		if mig.CompletedAt != nil {
			end = *mig.CompletedAt
		}
		s.DurationSeconds = end.Sub(*mig.StartedAt).Seconds()
	}

	progress, err := db.GetTableProgress(ctx, id)
	if err != nil {
		return nil, err
	}
	s.Tables.Selected = len(progress)
	for _, tp := range progress {
		s.RowsTotal += tp.RowsTotal
		s.RowsTransferred += tp.RowsTransferred
		switch tp.Status {
		case adapters.StatusCompleted:
			s.Tables.Completed++
		case adapters.StatusFailed:
			s.Tables.Failed++
			s.FailedTables = append(s.FailedTables, tp)
		default:
			s.Tables.Other++
		}
	}

	if steps, err := db.ListSchemaSteps(ctx, id); err == nil {
		byKind := map[string]*summary.SchemaStepCount{}
		for _, st := range steps {
			c, ok := byKind[st.Kind]
			if !ok {
				c = &summary.SchemaStepCount{Kind: st.Kind}
				byKind[st.Kind] = c
				s.SchemaSteps = append(s.SchemaSteps, summary.SchemaStepCount{Kind: st.Kind})
			}
			switch st.Status {
			case "done":
				c.Done++
			case "failed":
				c.Failed++
			case "skipped":
				c.Skipped++
			default:
				c.Other++
			}
		}
		for i := range s.SchemaSteps {
			s.SchemaSteps[i] = *byKind[s.SchemaSteps[i].Kind]
		}
	}

	if vals, err := db.ListValidations(ctx, id); err == nil && len(vals) > 0 {
		v := vals[0] // newest first
		vs := &summary.Validation{ID: v.ID, Level: v.Level, Status: v.Status, Results: map[string]int{}}
		if tables, err := db.GetValidationTables(ctx, v.ID); err == nil {
			for _, t := range tables {
				vs.Results[t.Result]++
			}
		}
		s.Validation = vs
	}

	b, err := db.GetMigrationSummary(ctx, id)
	if err != nil {
		return nil, err
	}
	if b != nil {
		var inv summary.Inventories
		if err := json.Unmarshal(b, &inv); err != nil {
			return nil, fmt.Errorf("read stored summary: %w", err)
		}
		s.Objects = &inv
	} else {
		pending := isSummaryPending(id)
		s.ObjectsPending = &pending
	}
	return s, nil
}

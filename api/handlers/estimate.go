package handlers

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"gitea.homelab.local/nextdevops/XferDB/engine"
	"gitea.homelab.local/nextdevops/XferDB/estimate"
	"gitea.homelab.local/nextdevops/XferDB/registry"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// historyRuns is how many past migrations an estimate times by.
const historyRuns = 5

// Estimate handles POST /api/v1/projects/{id}/estimate (#104): the rows and
// bytes the project's next migration would copy, a time range, and tables
// worth a look first. The body may override the project's tables,
// table_workers, segment_workers and batch_size, as a migration's own run
// settings would, to see what a change does to the estimate.
func (h *ProjectsHandler) Estimate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	p, err := h.DB.GetProject(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "project not found")
		return
	}
	var req struct {
		Tables         []string `json:"tables"`
		TableWorkers   *int     `json:"table_workers"`
		SegmentWorkers *int     `json:"segment_workers"`
		BatchSize      *int     `json:"batch_size"`
	}
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			writeError(w, http.StatusBadRequest, "invalid body: "+err.Error())
			return
		}
	}
	cfg := p.TransferConfig
	if len(req.Tables) > 0 {
		cfg.Tables = req.Tables
	}
	for _, o := range []struct {
		v    *int
		dst  *int
		name string
	}{{req.TableWorkers, &cfg.TableWorkers, "table_workers"}, {req.SegmentWorkers, &cfg.SegmentWorkers, "segment_workers"}, {req.BatchSize, &cfg.BatchSize, "batch_size"}} {
		if o.v != nil {
			if *o.v < 0 {
				writeError(w, http.StatusBadRequest, o.name+" must be >= 0")
				return
			}
			*o.dst = *o.v
		}
	}

	ctx := r.Context()
	src, err := registry.NewSource(p.SourceConfig.Type)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := src.Connect(ctx, p.SourceConfig); err != nil {
		writeError(w, http.StatusBadGateway, "connect source: "+friendlyConnectError(err))
		return
	}
	defer src.Close()

	// A MongoDB source reads collections through the project's schema plan.
	if pc, ok := src.(interface {
		SetPlan([]state.SchemaPlanRow) error
	}); ok {
		plan, err := h.DB.GetPlanForProject(ctx, p.ID)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "load schema plan: "+err.Error())
			return
		}
		if len(plan) == 0 {
			writeError(w, http.StatusConflict, "no schema plan: analyze the project first (xferdb project analyze)")
			return
		}
		if err := pc.SetPlan(plan); err != nil {
			writeError(w, http.StatusInternalServerError, "set schema plan: "+err.Error())
			return
		}
	}

	all, err := src.ListTables(ctx)
	if err != nil {
		writeError(w, http.StatusBadGateway, "list source tables: "+err.Error())
		return
	}
	tables, missing := engine.SelectTables(all, cfg.Tables)
	if len(missing) > 0 {
		writeError(w, http.StatusBadRequest, "tables not found in source: "+strings.Join(missing, ", "))
		return
	}

	history, err := h.DB.RecentThroughputs(ctx, p.ID, historyRuns)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	res, err := estimate.Run(ctx, estimate.Input{Source: src, Tables: tables, Transfer: cfg, History: history})
	if err != nil {
		writeError(w, http.StatusBadGateway, "estimate: "+err.Error())
		return
	}
	h.Log.Info("project.estimate", "project_id", p.ID, "tables", res.Tables,
		"total_rows", res.TotalRows, "duration_basis", res.DurationBasis, "warnings", len(res.Warnings))
	writeJSON(w, http.StatusOK, res)
}

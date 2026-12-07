package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"gitea.homelab.local/nextdevops/XferDB/logring"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/adapters/iam"
	"gitea.homelab.local/nextdevops/XferDB/analyzer"
	"gitea.homelab.local/nextdevops/XferDB/registry"
	"gitea.homelab.local/nextdevops/XferDB/state"
	"gitea.homelab.local/nextdevops/XferDB/validate"
	"github.com/google/uuid"
)

// ProjectsHandler holds shared dependencies for project-related endpoints.
type ProjectsHandler struct {
	DB  *state.MetaDB
	Log *slog.Logger
	// Logs and LogFile go into support bundles: the server's recent log
	// lines (nil: not kept) and its --log-file path.
	Logs    *logring.Ring
	LogFile string
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// CreateProject handles POST /api/v1/projects.
func (h *ProjectsHandler) CreateProject(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name           string                    `json:"name"`
		Description    string                    `json:"description"`
		SourceConfig   adapters.ConnectionConfig `json:"source_config"`
		TargetConfig   adapters.ConnectionConfig `json:"target_config"`
		TransferConfig adapters.TransferConfig   `json:"transfer_config"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if body.Name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}
	if err := checkTransferConfig(body.TransferConfig); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := checkAuth(body.SourceConfig, body.TargetConfig); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	p := &adapters.Project{
		ID:             uuid.New().String(),
		Name:           body.Name,
		Description:    body.Description,
		SourceConfig:   body.SourceConfig,
		TargetConfig:   body.TargetConfig,
		TransferConfig: body.TransferConfig,
		CreatedAt:      time.Now(),
	}
	if err := h.DB.CreateProject(r.Context(), p); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.Log.Info("project.created",
		"project_id", p.ID,
		"name", p.Name,
		"source_type", p.SourceConfig.Type,
		"target_type", p.TargetConfig.Type,
	)
	writeJSON(w, http.StatusCreated, p)
}

// ListProjects handles GET /api/v1/projects.
func (h *ProjectsHandler) ListProjects(w http.ResponseWriter, r *http.Request) {
	projects, err := h.DB.ListProjects(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, projects)
}

// GetProject handles GET /api/v1/projects/{id}.
func (h *ProjectsHandler) GetProject(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	p, err := h.DB.GetProject(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "project not found")
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// UpdateProject handles PUT /api/v1/projects/{id}. It updates name,
// description, source_config, and target_config. Password fields left empty
// (in either config) keep the currently stored password — a client that
// never displays the stored password back to the user (so it has nothing to
// resubmit) can still edit host/port/etc. without clearing it. The same
// applies to the dsn field, since for MongoDB it is the only place
// credentials live.
func (h *ProjectsHandler) UpdateProject(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	existing, err := h.DB.GetProject(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "project not found")
		return
	}

	var body struct {
		Name         string                    `json:"name"`
		Description  string                    `json:"description"`
		SourceConfig adapters.ConnectionConfig `json:"source_config"`
		TargetConfig adapters.ConnectionConfig `json:"target_config"`
		// TransferConfig, when present, replaces the project's transfer
		// settings wholesale; omit it to leave them unchanged.
		TransferConfig *adapters.TransferConfig `json:"transfer_config"`
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "read body: "+err.Error())
		return
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if body.Name == "" {
		writeError(w, http.StatusBadRequest, "name is required")
		return
	}
	// An Oracle source's mining connection (#196) holds a password, so the
	// settings form doesn't show it back: a body without source_config's
	// mining_dsn keeps the stored one (same source type), and "" removes it.
	var present struct {
		SourceConfig map[string]json.RawMessage `json:"source_config"`
	}
	_ = json.Unmarshal(raw, &present)
	if _, ok := present.SourceConfig["mining_dsn"]; !ok && body.SourceConfig.Type == existing.SourceConfig.Type {
		body.SourceConfig.MiningDSN = existing.SourceConfig.MiningDSN
	}

	// An IAM login (aws_iam) has no password to keep.
	if body.SourceConfig.Password == "" && !iam.Enabled(body.SourceConfig) {
		body.SourceConfig.Password = existing.SourceConfig.Password
	}
	// Only preserve DSN if the user didn't provide host/port fields.
	// If host is provided, the user wants to use individual fields, not a DSN.
	if body.SourceConfig.DSN == "" && body.SourceConfig.Host == "" {
		body.SourceConfig.DSN = existing.SourceConfig.DSN
	}
	// An IAM login (aws_iam) has no password to keep.
	if body.TargetConfig.Password == "" && !iam.Enabled(body.TargetConfig) {
		body.TargetConfig.Password = existing.TargetConfig.Password
	}
	// Only preserve DSN if the user didn't provide host/port fields.
	if body.TargetConfig.DSN == "" && body.TargetConfig.Host == "" {
		body.TargetConfig.DSN = existing.TargetConfig.DSN
	}

	if err := checkAuth(body.SourceConfig, body.TargetConfig); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	existing.Name = body.Name
	existing.Description = body.Description
	existing.SourceConfig = body.SourceConfig
	existing.TargetConfig = body.TargetConfig
	if body.TransferConfig != nil {
		if err := checkTransferConfig(*body.TransferConfig); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		existing.TransferConfig = *body.TransferConfig
	}

	if err := h.DB.UpdateProject(r.Context(), existing); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	h.Log.Info("project.updated", "project_id", id, "name", existing.Name)
	writeJSON(w, http.StatusOK, existing)
}

// checkAuth refuses a source or target login whose auth_method is unknown
// or not offered for its database type.
func checkAuth(source, target adapters.ConnectionConfig) error {
	if err := iam.Check(source); err != nil {
		return fmt.Errorf("source_config: %w", err)
	}
	if err := iam.Check(target); err != nil {
		return fmt.Errorf("target_config: %w", err)
	}
	return nil
}

// DeleteProject handles DELETE /api/v1/projects/{id}.
func (h *ProjectsHandler) DeleteProject(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	// Fetch name before deletion for the log entry.
	p, _ := h.DB.GetProject(r.Context(), id)
	if err := h.DB.DeleteProject(r.Context(), id); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	name := id
	if p != nil {
		name = p.Name
	}
	h.Log.Info("project.deleted", "project_id", id, "name", name)
	w.WriteHeader(http.StatusNoContent)
}

// Preflight handles POST /api/v1/projects/{id}/preflight.
func (h *ProjectsHandler) Preflight(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	p, err := h.DB.GetProject(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "project not found")
		return
	}

	ctx := r.Context()
	type checkResult struct {
		Source     *adapters.PermissionCheck `json:"source"`
		Target     *adapters.PermissionCheck `json:"target"`
		SourceInfo *adapters.DatabaseInfo    `json:"source_info,omitempty"`
		TargetInfo *adapters.DatabaseInfo    `json:"target_info,omitempty"`
		Status     string                    `json:"status"`
		// TargetMissingDatabase names the target database when the target
		// failed only because it doesn't exist, which POST
		// /projects/{id}/target-database can fix.
		TargetMissingDatabase string `json:"target_missing_database,omitempty"`
		// Live is set when the request asks for {"mode": "live"}: whether
		// this project can be live-migrated (#102), check by check.
		Live *liveResult `json:"live,omitempty"`
	}
	var req struct {
		Mode string `json:"mode"`
	}
	if r.Body != nil {
		// An empty body is the plain preflight.
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	if req.Mode != "" && req.Mode != adapters.MigrationModeSnapshot && req.Mode != adapters.MigrationModeLive {
		writeError(w, http.StatusBadRequest, "mode must be snapshot or live")
		return
	}

	result := checkResult{Status: "ready"}
	var srcAdapter adapters.SourceAdapter
	var tgtAdapter adapters.TargetAdapter

	// Source — capture connection errors as structured errors instead of aborting.
	if src, err := registry.NewSource(p.SourceConfig.Type); err != nil {
		result.Source = &adapters.PermissionCheck{Errors: []string{"unsupported adapter: " + err.Error()}}
		result.Status = "failed"
	} else if err := src.Connect(ctx, p.SourceConfig); err != nil {
		result.Source = &adapters.PermissionCheck{Errors: []string{friendlyConnectError(err)}}
		result.Status = "failed"
	} else {
		defer src.Close()
		srcAdapter = src
		result.Source, _ = src.CheckPermissions(ctx)
		if result.Source != nil && len(result.Source.Errors) > 0 {
			result.Status = "failed"
		}
		// Collect database info.
		result.SourceInfo, _ = src.GetInfo(ctx)
	}

	// Target — same pattern.
	if tgt, err := registry.NewTarget(p.TargetConfig.Type); err != nil {
		result.Target = &adapters.PermissionCheck{Errors: []string{"unsupported adapter: " + err.Error()}}
		result.Status = "failed"
	} else if err := tgt.Connect(ctx, p.TargetConfig); err != nil {
		result.Target = &adapters.PermissionCheck{Errors: []string{friendlyConnectError(err)}}
		result.Status = "failed"
		if _, ok := tgt.(adapters.DatabaseCreator); ok && p.TargetConfig.DSN == "" && isMissingDatabase(err) {
			result.TargetMissingDatabase = p.TargetConfig.Database
		}
	} else {
		defer tgt.Close()
		tgtAdapter = tgt
		result.Target, _ = tgt.CheckPermissions(ctx)
		if result.Target != nil && len(result.Target.Errors) > 0 {
			result.Status = "failed"
		}
		// Collect database info.
		result.TargetInfo, _ = tgt.GetInfo(ctx)
	}

	if req.Mode == adapters.MigrationModeLive {
		result.Live = liveChecks(ctx, h.DB, p, srcAdapter, tgtAdapter)
		if !result.Live.Ready {
			result.Status = "failed"
		}
	}

	h.Log.Info("project.preflight",
		"project_id", id,
		"status", result.Status,
		"source_errors", len(func() []string {
			if result.Source != nil {
				return result.Source.Errors
			}
			return nil
		}()),
		"target_errors", len(func() []string {
			if result.Target != nil {
				return result.Target.Errors
			}
			return nil
		}()),
	)
	writeJSON(w, http.StatusOK, result)
}

// Analyze handles POST /api/v1/projects/{id}/analyze.
// When the source type is "mongodb" the request is delegated to AnalyzeMongo
// which samples documents and infers a schema plan. All other source types
// use the existing relational diff path.
func (h *ProjectsHandler) Analyze(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	p, err := h.DB.GetProject(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "project not found")
		return
	}

	if p.SourceConfig.Type == "mongodb" {
		h.AnalyzeMongo(w, r, p.ID, p.SourceConfig.DSN)
		return
	}

	ctx := r.Context()

	src, err := registry.NewSource(p.SourceConfig.Type)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := src.Connect(ctx, p.SourceConfig); err != nil {
		writeError(w, http.StatusBadGateway, "connect source: "+err.Error())
		return
	}
	defer src.Close()

	tgt, err := registry.NewTarget(p.TargetConfig.Type)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := tgt.Connect(ctx, p.TargetConfig); err != nil {
		writeError(w, http.StatusBadGateway, "connect target: "+err.Error())
		return
	}
	defer tgt.Close()

	a := analyzer.New()
	result, err := a.Analyze(ctx, src, tgt)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	result.SourceType = p.SourceConfig.Type
	result.TargetType = p.TargetConfig.Type

	issueCount := 0
	for _, t := range result.Tables {
		issueCount += len(t.Issues)
	}
	h.Log.Info("project.analyzed",
		"project_id", id,
		"tables", len(result.Tables),
		"compatible", result.Compatible,
		"issues", issueCount,
	)
	writeJSON(w, http.StatusOK, result)
}

// GetTableSchema handles GET /api/v1/projects/{id}/tables/{table}.
// Returns the source and target column schemas for one table so a client can
// render a side-by-side view. Target is nil (or empty) when the table
// doesn't exist there yet — it will be created at migration time. Errors
// connecting to either side are swallowed per-side (returned as null) rather
// than failing the whole request, since one side being unreachable shouldn't
// block viewing the other.
func (h *ProjectsHandler) GetTableSchema(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	table := r.PathValue("table")
	p, err := h.DB.GetProject(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "project not found")
		return
	}

	ctx := r.Context()
	var result struct {
		Source *adapters.TableSchema `json:"source"`
		Target *adapters.TableSchema `json:"target"`
		// Analysis is the source table compared with the target's, as the
		// project's analyze reports it (the tables list's badge); absent
		// when either side couldn't be read.
		Analysis *analyzer.TableAnalysis `json:"analysis,omitempty"`
	}

	if src, err := connectSource(ctx, p.SourceConfig); err == nil {
		defer src.Close()
		result.Source, _ = src.GetSchema(ctx, table)
	}
	if tgt, err := registry.NewTarget(p.TargetConfig.Type); err == nil {
		if err := tgt.Connect(ctx, p.TargetConfig); err == nil {
			defer tgt.Close()
			// The project's reshaping (#106) is what the target should
			// look like: the analysis compares it with the source as
			// reshaped, and a renamed table is read under its target name,
			// its renamed columns reported under the source's names so the
			// two sides pair up.
			var renames *adapters.Renames
			var reshaped *adapters.TableSchema
			if result.Source != nil {
				s := reshapedSchema(p.TransferConfig, *result.Source)
				reshaped = &s
				renames, _ = adapters.RenamesForTable(p.TransferConfig.RenameTables, p.TransferConfig.RenameColumns, s)
			}
			result.Target, _ = tgt.GetSchema(ctx, renames.Table(table))
			if cols := renames.Columns(table); result.Target != nil && len(cols) > 0 {
				back := make(map[string]string, len(cols))
				for from, to := range cols {
					back[to] = from
				}
				for i, c := range result.Target.Columns {
					if from, ok := back[c.Name]; ok {
						result.Target.Columns[i].Name = from
					}
				}
			}
			if reshaped != nil {
				a := analyzer.AnalyzeTable(reshaped, result.Target)
				result.Analysis = &a
			}
		}
	}

	writeJSON(w, http.StatusOK, result)
}

// friendlyConnectError translates raw driver errors into actionable messages.
func friendlyConnectError(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, iam.RefusedHint):
		return msg // says what an IAM login needs already
	case strings.Contains(msg, "does not exist") && (strings.Contains(msg, "3D000") || strings.Contains(msg, "database")):
		// Extract database name from the error if present.
		return msg + " — create the database first: CREATE DATABASE <name>;"
	case strings.Contains(msg, "ORA-01017"):
		return msg + " — check the username and password (Oracle passwords are case-sensitive)"
	case strings.Contains(msg, "ORA-12514"), strings.Contains(msg, "ORA-12505"):
		return msg + " — check the service name (e.g. FREEPDB1 or ORCLPDB1; a SID won't do): `lsnrctl services` lists them"
	case strings.Contains(msg, "ORA-28000"):
		return msg + " — the account is locked: ALTER USER <name> ACCOUNT UNLOCK"
	case strings.Contains(msg, "ORA-01045"):
		return msg + " — the login needs the CREATE SESSION privilege"
	case strings.Contains(msg, "pg_hba.conf") || strings.Contains(msg, "SSL off"):
		return msg + " — add ?sslmode=require to the DSN"
	case strings.Contains(msg, "authentication failed") || strings.Contains(msg, "password authentication"):
		return msg + " — check the username and password"
	case strings.Contains(msg, "connection refused"):
		return msg + " — check that the host and port are correct and the server is running"
	case strings.Contains(msg, "no such host") || strings.Contains(msg, "hostname"):
		return msg + " — check the hostname"
	case strings.Contains(msg, "i/o timeout") || strings.Contains(msg, "context deadline"):
		return msg + " — connection timed out, check firewall rules or network connectivity"
	default:
		return msg
	}
}

// checkTransferConfig rejects transfer settings a project can't be saved
// with: negative worker counts or batch size (0 means the default), and
// invalid validation settings. A project saved before this check may still
// hold a negative value, which a run treats as the default.
func checkTransferConfig(t adapters.TransferConfig) error {
	switch {
	case t.TableWorkers < 0:
		return fmt.Errorf("table_workers must be 0 or more (0 = the default, 1), not %d", t.TableWorkers)
	case t.SegmentWorkers < 0:
		return fmt.Errorf("segment_workers must be 0 or more (0 = off), not %d", t.SegmentWorkers)
	case t.BatchSize < 0:
		return fmt.Errorf("batch_size must be 0 or more (0 = the default), not %d", t.BatchSize)
	}
	return validate.CheckSettings(t)
}

// connectSource is a helper used by Preflight and Analyze.
func connectSource(ctx context.Context, cfg adapters.ConnectionConfig) (adapters.SourceAdapter, error) {
	src, err := registry.NewSource(cfg.Type)
	if err != nil {
		return nil, err
	}
	return src, src.Connect(ctx, cfg)
}

type liveResult struct {
	Ready  bool                 `json:"ready"`
	Checks []adapters.LiveCheck `json:"checks"`
	// Leftovers are live migration streams on the source no running
	// migration owns (see liveStreamInfo), for the UI to offer dropping.
	Leftovers []liveStreamInfo `json:"leftovers,omitempty"`
}

// liveChecks runs the live-migration checks on the connected adapters (nil
// for a side that failed to connect, which the plain preflight reports).
func liveChecks(ctx context.Context, db *state.MetaDB, p *adapters.Project, src adapters.SourceAdapter, tgt adapters.TargetAdapter) *liveResult {
	res := &liveResult{}
	add := func(c adapters.LiveCheck) { res.Checks = append(res.Checks, c) }
	supported := registry.SupportsLive(p.SourceConfig.Type)
	if !supported {
		add(adapters.LiveCheck{
			Name:   "a source live migration supports",
			Detail: "source is " + p.SourceConfig.Type,
			Fix:    "live migration streams changes from PostgreSQL, YugabyteDB, MongoDB and Oracle sources only, for now",
		})
	}
	if lp, ok := src.(adapters.LivePreflighter); ok {
		checks, err := lp.LiveChecks(ctx, p.TransferConfig.Tables)
		if err != nil {
			add(adapters.LiveCheck{Name: "source checks", Detail: err.Error()})
		}
		res.Checks = append(res.Checks, checks...)
	} else if src == nil && supported {
		add(adapters.LiveCheck{Name: "source checks", Detail: "the source didn't connect"})
	}
	// Leftover streams don't block a new migration, but the source keeps
	// changes for each until it is dropped.
	if src != nil {
		if streams, ok, err := classifyStreams(ctx, db, src); ok && err == nil {
			if c, any := leftoverCheck(streams); any {
				add(c)
				for _, st := range streams {
					if st.Leftover {
						res.Leftovers = append(res.Leftovers, st)
					}
				}
			}
		}
	}
	if _, ok := tgt.(adapters.ChangeApplier); ok {
		add(adapters.LiveCheck{Name: "a target that can apply changes", OK: true, Detail: "target is " + p.TargetConfig.Type})
	} else if tgt != nil {
		add(adapters.LiveCheck{
			Name:   "a target that can apply changes",
			Detail: "target is " + p.TargetConfig.Type,
			Fix:    "live migration writes to PostgreSQL, MySQL and SQLite targets",
		})
	} else {
		add(adapters.LiveCheck{Name: "target checks", Detail: "the target didn't connect"})
	}
	res.Ready = true
	for _, c := range res.Checks {
		if !c.OK && !c.Warning {
			res.Ready = false
		}
	}
	return res
}

// reshapedSchema is source table s as the project's excluded columns and
// value transforms make it on the target. A setting that doesn't fit the
// table is left out here; the migration reports it.
func reshapedSchema(tc adapters.TransferConfig, s adapters.TableSchema) adapters.TableSchema {
	if drop, err := adapters.ExcludedFor(tc.ExcludeColumns, s); err == nil && drop != nil {
		s = adapters.WithoutColumns(s, drop)
	}
	if rules, err := adapters.TransformsFor(tc.Transforms, s); err == nil {
		s = adapters.WithTransforms(s, rules)
	}
	return s
}

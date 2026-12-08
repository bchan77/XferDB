package commands

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/config"
	"gitea.homelab.local/nextdevops/XferDB/stats"
	"gitea.homelab.local/nextdevops/XferDB/validate"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

var migrateCmd = &cobra.Command{
	Use:   "migrate",
	Short: "Run a migration for the current project",
	Long: `Start a migration for the active project (set via 'xferdb project use') or --project.

Examples:
  xferdb migrate
  xferdb migrate --project prod-to-staging
  xferdb migrate --skip-validation
  xferdb migrate --validation-level L1
  xferdb migrate --validation-level L3 --validation-sample 10
  xferdb migrate --validation per_table

A completed migration is validated by default (an L2 comparison of every row);
the command waits for that validation and exits non-zero if any table fails.
At L3, a table that fails is also diffed row by row to list which rows differ.
With --validation per_table, each table is validated as soon as it is copied,
while the others are still copying (as many at once as --table-workers); the
results are printed once the migration ends. If the migration fails, the
tables that did complete are still validated.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		projectFlag, _ := cmd.Flags().GetString("project")
		preflightOnly, _ := cmd.Flags().GetBool("preflight")
		statusOnly, _ := cmd.Flags().GetBool("status")
		cancelOnly, _ := cmd.Flags().GetBool("cancel")
		historyOnly, _ := cmd.Flags().GetBool("history")
		validationMode, _ := cmd.Flags().GetString("validation")
		validationLevel, _ := cmd.Flags().GetString("validation-level")
		validationSample, _ := cmd.Flags().GetInt("validation-sample")
		skipValidation, _ := cmd.Flags().GetBool("skip-validation")
		liveMode, _ := cmd.Flags().GetBool("live")
		untilStreaming, _ := cmd.Flags().GetBool("until-streaming")
		if untilStreaming && !liveMode {
			return fmt.Errorf("--until-streaming needs --live")
		}

		if r, _ := cmd.Flags().GetBool("recreate-schema"); r {
			if t, _ := cmd.Flags().GetBool("truncate"); t {
				return fmt.Errorf("--recreate-schema and --truncate are mutually exclusive")
			}
		}
		if raw, _ := cmd.Flags().GetString("exclude-columns"); raw != "" {
			if _, err := adapters.ParseExcludeColumns(strings.Split(raw, ",")); err != nil {
				return err
			}
			if liveMode {
				return fmt.Errorf("--exclude-columns can't be used with --live: a live migration copies every column")
			}
		}
		if cmd.Flags().Changed("where") {
			if _, err := whereFilters(cmd.Flags()); err != nil {
				return err
			}
			if liveMode {
				return fmt.Errorf("--where can't be used with --live: a live migration copies every row")
			}
		}
		if cmd.Flags().Changed("rename-table") || cmd.Flags().Changed("rename-column") {
			tables, _ := cmd.Flags().GetStringArray("rename-table")
			if _, err := adapters.ParseRenameTables(tables); err != nil {
				return err
			}
			cols, _ := cmd.Flags().GetStringArray("rename-column")
			if _, err := adapters.ParseRenameColumns(cols); err != nil {
				return err
			}
			if liveMode {
				return fmt.Errorf("--rename-table and --rename-column can't be used with --live: a live migration keeps the source's names")
			}
		}
		if cmd.Flags().Changed("transform") {
			specs, _ := cmd.Flags().GetStringArray("transform")
			if _, err := adapters.ParseTransformSpecs(specs); err != nil {
				return err
			}
			if liveMode {
				return fmt.Errorf("--transform can't be used with --live: a live migration copies values as they are")
			}
		}
		if skipValidation {
			if cmd.Flags().Changed("validation") && validationMode != validate.ModeOff {
				return fmt.Errorf("--skip-validation conflicts with --validation %s", validationMode)
			}
			validationMode = validate.ModeOff
		}

		// Only send validation settings the user passed, so the project's own
		// settings apply otherwise.
		extra := map[string]any{}
		if skipValidation || cmd.Flags().Changed("validation") {
			if err := validate.CheckMode(validationMode); err != nil {
				return err
			}
			extra["validation"] = validationMode
		}
		if cmd.Flags().Changed("validation-level") {
			if err := validate.CheckLevel(validationLevel); err != nil {
				return err
			}
			extra["validation_level"] = validationLevel
		}
		if cmd.Flags().Changed("validation-sample") {
			if err := validate.CheckSample(validationSample); err != nil {
				return err
			}
			extra["validation_sample"] = validationSample
		}

		loader, err := loadSettings()
		if err != nil {
			return err
		}
		req := transferRequest(cmd.Flags(), loader)

		projectName, err := currentProject(projectFlag)
		if err != nil {
			return err
		}

		projectID, err := resolveProjectID(projectName)
		if err != nil {
			return err
		}

		if preflightOnly {
			return runPreflight(projectName, projectID, liveMode)
		}

		if statusOnly {
			migrationID, err := latestMigrationID(projectID)
			if err != nil {
				return err
			}
			fmt.Printf("Attaching to migration %s...\n", migrationID)
			// A live migration past its snapshot is followed by its lag.
			if m, err := getMigration(migrationID); err == nil && m.Mode == "live" && m.Phase != "setup" && m.Phase != "snapshot" {
				return followLive(migrationID)
			}
			if err := pollStats(migrationID); err != nil || !isLive(migrationID) {
				return err
			}
			return followLive(migrationID)
		}

		if cancelOnly {
			migrationID, err := latestMigrationID(projectID)
			if err != nil {
				return err
			}
			return cancelMigration(migrationID)
		}

		if historyOnly {
			migrationID, err := latestMigrationID(projectID)
			if err != nil {
				return err
			}
			return showStatsHistory(migrationID)
		}

		for k, v := range extra {
			req[k] = v
		}
		if liveMode {
			req["mode"] = "live"
		}
		migrationID, effectiveValidation, err := startMigration(projectID, req)
		if err != nil {
			return err
		}
		fmt.Printf("Migration started: %s\n", migrationID)
		if liveMode {
			fmt.Println(liveBetaNote)
		}
		fmt.Println("Tracking progress (Ctrl+C to detach)...")
		if liveMode {
			if err := pollStats(migrationID); err != nil {
				return err
			}
			if untilStreaming {
				return waitStreaming(migrationID)
			}
			return followLive(migrationID)
		}

		if err := pollStats(migrationID); err != nil {
			if effectiveValidation == validate.ModePerTable {
				// The tables that completed before the failure were
				// validated; show how they came out.
				showPerTableAfterFailure(migrationID)
			}
			printSummaryAfterRun(migrationID)
			return err
		}
		if effectiveValidation == validate.ModeOff {
			fmt.Println("Validation skipped (validation: off).")
			printSummaryAfterRun(migrationID)
			return nil
		}
		verr := awaitAutoValidation(migrationID)
		printSummaryAfterRun(migrationID)
		return verr
	},
}

func init() {
	migrateCmd.Flags().StringP("project", "p", "", "Project name (overrides current context)")
	migrateCmd.Flags().Bool("preflight", false, "Check connectivity and permissions without migrating (with --live, also what a live migration needs)")
	migrateCmd.Flags().Bool("status", false, "Re-attach to the latest migration and show live progress")
	migrateCmd.Flags().Bool("cancel", false, "Cancel the currently running migration")
	migrateCmd.Flags().Bool("recreate-schema", false, "Drop and recreate target tables before migrating")
	migrateCmd.Flags().Bool("truncate", false, "Truncate target tables before loading data (keeps schema)")
	migrateCmd.Flags().Int("table-workers", 0, "Number of tables to migrate concurrently (0 = use the project's setting)")
	migrateCmd.Flags().Int("segment-workers", 0, "Number of parallel workers per table (splits by PK range; falls back to OFFSET when no integer PK; MongoDB: by _id range; 0 = use the project's setting)")
	migrateCmd.Flags().Bool("offset-segments", false, "Force OFFSET-based segment splitting even when a PK is available (use with --segment-workers)")
	migrateCmd.Flags().Int("batch-size", 0, "Rows per batch (overrides the project default; 0 = use project default)")
	migrateCmd.Flags().Bool("bulk-copy", false, "Use the target's fast bulk-load path for writes — postgres: COPY, mysql: LOAD DATA LOCAL INFILE, sqlite: batched inserts (faster; combine with --truncate or --recreate-schema)")
	migrateCmd.Flags().String("tables", "", "Comma-separated list of tables to migrate (e.g. orders,public.customers)")
	migrateCmd.Flags().StringArray("where", nil, "Copy only the rows a condition matches, in the source's SQL (a MongoDB source: a query document, {\"status\": \"active\"}): \"table: condition\", or just the condition with a single --tables table; repeat for more tables (replaces the project's row_filters; not with --live)")
	migrateCmd.Flags().StringArray("transform", nil, "Change a column's values on the way to the target: table.column=rule, rule one of sha256, sha512, null, default:<value> (a NULL becomes value), set:<value>; repeat for more columns (replaces the project's transforms; not with --live)")
	migrateCmd.Flags().StringArray("rename-table", nil, "Give a table another name on the target: old=new (e.g. users=customers); repeat for more tables (replaces the project's rename_tables; not with --live)")
	migrateCmd.Flags().StringArray("rename-column", nil, "Give a column another name on the target: table.column=new (the source's table name); repeat for more columns (replaces the project's rename_columns; not with --live)")
	migrateCmd.Flags().String("exclude-columns", "", "Comma-separated table.column list of columns to leave out of this run, e.g. users.password_hash,users.ssn (replaces the project's exclude_columns; not with --live)")
	migrateCmd.Flags().Bool("accurate-counts", false, "Use accurate row counts instead of estimates (slower for MongoDB but shows correct progress)")
	migrateCmd.Flags().Bool("async-pipeline", false, "Overlap reading and writing for faster throughput (reads batch N+1 while writing batch N)")
	migrateCmd.Flags().Bool("history", false, "Show recorded stats history for the latest migration")
	migrateCmd.Flags().String("validation", validate.DefaultMode, "When to validate the migration: after (once it completes), per_table (each table as soon as it is copied, while the rest copy) or off (overrides the project setting)")
	migrateCmd.Flags().String("validation-level", validate.DefaultLevel, "Validation check to run: L1 (row counts), L2 (compare every row) or L3 (L2, then list the differing rows of a failing table) (overrides the project setting)")
	migrateCmd.Flags().Int("validation-sample", 0, "Percentage of a failing table the L3 row diff checks; 0 checks every row (overrides the project setting)")
	migrateCmd.Flags().Bool("skip-validation", false, "Do not validate this migration (same as --validation off)")
	migrateCmd.Flags().Bool("until-streaming", false, "With --live, return once the migration is streaming instead of following its lag (for scripts, before 'xferdb cutover')")
	migrateCmd.Flags().Bool("live", false, "Live migration, beta (PostgreSQL, YugabyteDB, MongoDB and Oracle sources): copy the tables, then keep streaming the source's changes to the target until cutover")
}

// runPreflight calls the preflight API and prints a human-readable result;
// with live, also the checks a live migration needs.
func runPreflight(name, projectID string, live bool) error {
	var body io.Reader
	if live {
		body = strings.NewReader(`{"mode":"live"}`)
	}
	resp, err := http.Post(ServerAddr+"/api/v1/projects/"+projectID+"/preflight", "application/json", body)
	if err != nil {
		return fmt.Errorf("API request failed: %w", err)
	}
	defer resp.Body.Close()

	type dbInfo struct {
		Type      string `json:"type"`
		Version   string `json:"version"`
		Host      string `json:"host"`
		Database  string `json:"database"`
		Tables    int    `json:"tables"`
		SizeHuman string `json:"size_human"`
		SSL       string `json:"ssl"`
	}
	var result struct {
		Status string `json:"status"`
		Source *struct {
			CanRead        bool     `json:"can_read"`
			CanWrite       bool     `json:"can_write"`
			CanCreateTable bool     `json:"can_create_table"`
			Errors         []string `json:"errors"`
		} `json:"source"`
		Target *struct {
			CanRead        bool     `json:"can_read"`
			CanWrite       bool     `json:"can_write"`
			CanCreateTable bool     `json:"can_create_table"`
			Errors         []string `json:"errors"`
		} `json:"target"`
		SourceInfo *dbInfo `json:"source_info"`
		TargetInfo *dbInfo `json:"target_info"`
		Error      string  `json:"error"`
		Live       *struct {
			Ready  bool `json:"ready"`
			Checks []struct {
				Name    string `json:"name"`
				OK      bool   `json:"ok"`
				Detail  string `json:"detail"`
				Fix     string `json:"fix"`
				Warning bool   `json:"warning"`
			} `json:"checks"`
		} `json:"live"`
	}
	json.NewDecoder(resp.Body).Decode(&result)

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("preflight failed: %s", result.Error)
	}

	fmt.Printf("Project:  %s\n", name)
	fmt.Printf("Status:   %s\n", result.Status)

	if result.SourceInfo != nil {
		fmt.Printf("\nSource: %s %s\n", result.SourceInfo.Type, result.SourceInfo.Version)
		if result.SourceInfo.Host != "" {
			fmt.Printf("  Host:     %s\n", result.SourceInfo.Host)
		}
		if result.SourceInfo.Database != "" {
			fmt.Printf("  Database: %s\n", result.SourceInfo.Database)
		}
		fmt.Printf("  Tables:   %d\n", result.SourceInfo.Tables)
		if result.SourceInfo.SizeHuman != "" {
			fmt.Printf("  Size:     %s\n", result.SourceInfo.SizeHuman)
		}
		if result.SourceInfo.SSL != "" {
			fmt.Printf("  SSL:      %s\n", result.SourceInfo.SSL)
		}
	} else if result.Source != nil {
		fmt.Printf("\nSource:\n")
	}
	if result.Source != nil {
		fmt.Printf("  Permissions:\n")
		fmt.Printf("    can_read:         %v\n", result.Source.CanRead)
		fmt.Printf("    can_write:        %v\n", result.Source.CanWrite)
		fmt.Printf("    can_create_table: %v\n", result.Source.CanCreateTable)
		for _, e := range result.Source.Errors {
			fmt.Printf("  ERROR: %s\n", e)
		}
	}

	if result.TargetInfo != nil {
		fmt.Printf("\nTarget: %s %s\n", result.TargetInfo.Type, result.TargetInfo.Version)
		if result.TargetInfo.Host != "" {
			fmt.Printf("  Host:     %s\n", result.TargetInfo.Host)
		}
		if result.TargetInfo.Database != "" {
			fmt.Printf("  Database: %s\n", result.TargetInfo.Database)
		}
		fmt.Printf("  Tables:   %d\n", result.TargetInfo.Tables)
		if result.TargetInfo.SizeHuman != "" {
			fmt.Printf("  Size:     %s\n", result.TargetInfo.SizeHuman)
		}
		if result.TargetInfo.SSL != "" {
			fmt.Printf("  SSL:      %s\n", result.TargetInfo.SSL)
		}
	} else if result.Target != nil {
		fmt.Printf("\nTarget:\n")
	}
	if result.Target != nil {
		fmt.Printf("  Permissions:\n")
		fmt.Printf("    can_read:         %v\n", result.Target.CanRead)
		fmt.Printf("    can_write:        %v\n", result.Target.CanWrite)
		fmt.Printf("    can_create_table: %v\n", result.Target.CanCreateTable)
		for _, e := range result.Target.Errors {
			fmt.Printf("  ERROR: %s\n", e)
		}
	}

	if live && result.Live != nil {
		state := "ready"
		if !result.Live.Ready {
			state = "not ready"
		}
		fmt.Printf("\nLive migration (beta): %s\n", state)
		for _, c := range result.Live.Checks {
			mark := "✓"
			switch {
			case c.Warning:
				mark = "!"
			case !c.OK:
				mark = "✗"
			}
			line := fmt.Sprintf("  %s %s", mark, c.Name)
			if c.Detail != "" {
				line += " (" + c.Detail + ")"
			}
			fmt.Println(line)
			if (!c.OK || c.Warning) && c.Fix != "" {
				fmt.Printf("      fix: %s\n", c.Fix)
			}
		}
	}

	// A live check failing fails the whole preflight too: name it first.
	if live && (result.Live == nil || !result.Live.Ready) {
		return fmt.Errorf("not ready for a live migration — fix the checks marked ✗ above")
	}
	if result.Status != "ready" {
		return fmt.Errorf("preflight check failed — fix the errors above before migrating")
	}
	return nil
}

// resolveProjectID fetches the project list and returns the ID for the given name.
//
// When the name isn't found via the API but is defined inline in the config
// file (projects:), it's created on the fly so `xferdb migrate --project X`
// (and `project use`/`project preflight`, which also call this) work without
// a separate `project create` step.
func resolveProjectID(name string) (string, error) {
	resp, err := http.Get(ServerAddr + "/api/v1/projects")
	if err != nil {
		return "", fmt.Errorf("list projects: %w", err)
	}
	defer resp.Body.Close()

	var projects []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&projects); err != nil {
		return "", fmt.Errorf("decode projects: %w", err)
	}
	for _, p := range projects {
		if p.Name == name {
			return p.ID, nil
		}
	}

	loader, cfgErr := config.Load(ConfigPath)
	if cfgErr != nil {
		// The project may well be defined there: say why it wasn't read
		// rather than only "not found" (#258).
		return "", fmt.Errorf("project %q not found on the server, and the config file could not be read: %w", name, cfgErr)
	}
	if proj := loader.FindProject(name); proj != nil {
		id, err := createProject(proj.Name, proj.Description, proj.Source, proj.Target, proj.Transfer)
		if err != nil {
			return "", fmt.Errorf("auto-create project %q from %s: %w", name, loader.Path(), err)
		}
		fmt.Printf("Project %q not found on the server; created it from %s.\n", name, loader.Path())
		return id, nil
	}

	return "", fmt.Errorf("project %q not found", name)
}

// cancelMigration sends a cancel action to the migration and reports the result.
func cancelMigration(migrationID string) error {
	body, _ := json.Marshal(map[string]string{"action": "cancel"})
	req, err := http.NewRequest(http.MethodPatch,
		ServerAddr+"/api/v1/migrations/"+migrationID,
		bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("API request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return fmt.Errorf("migration %s is not running (already finished or never started)", migrationID)
	}
	if resp.StatusCode != http.StatusAccepted {
		var e map[string]any
		json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("server error %d: %v", resp.StatusCode, e["error"])
	}
	fmt.Printf("Migration %s cancelled.\n", migrationID)
	return nil
}

// latestMigrationID returns the most recently created migration ID for a project.
func latestMigrationID(projectID string) (string, error) {
	resp, err := http.Get(ServerAddr + "/api/v1/projects/" + projectID + "/migrations")
	if err != nil {
		return "", fmt.Errorf("list migrations: %w", err)
	}
	defer resp.Body.Close()

	var migrations []struct {
		ID        string `json:"id"`
		Status    string `json:"status"`
		CreatedAt string `json:"created_at"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&migrations); err != nil {
		return "", fmt.Errorf("decode migrations: %w", err)
	}
	if len(migrations) == 0 {
		return "", fmt.Errorf("no migrations found for this project — run 'xferdb migrate' to start one")
	}
	// API returns newest first; take the first entry.
	return migrations[0].ID, nil
}

// transferRequest builds the transfer part of a start-migration request from
// the command's flags and the config file (#172).
//
// A project setting -- table workers, segment workers, batch size, async
// pipeline, the table list, OFFSET segments, accurate counts -- is sent only
// when the user set it: a flag, else an XFERDB_* env var, else the config
// file's defaults. Anything else is left out, so the server uses the
// project's saved transfer_config. (Sending a built-in default instead made
// `project create --table-workers 3` have no effect on `xferdb migrate`.)
//
// Schema mode (recreate_schema / truncate) and bulk_copy are per run, as on
// the web UI's run form, and always sent: a value saved in the project never
// turns on a destructive option, or the bulk-copy path, by itself.
func transferRequest(flags *pflag.FlagSet, loader *config.Loader) map[string]any {
	resolved, set := config.ResolveTransferConfigSources(loader, adapters.TransferConfig{})
	req := map[string]any{}

	// 0 (or less) on a flag means "use the project's", as the flags' help says.
	intSetting := func(flag, key string, fromConfig bool, configValue int) {
		if flags.Changed(flag) {
			if v, _ := flags.GetInt(flag); v > 0 {
				req[key] = v
			}
		} else if fromConfig {
			req[key] = configValue
		}
	}
	intSetting("table-workers", "table_workers", set.TableWorkers, resolved.TableWorkers)
	intSetting("segment-workers", "segment_workers", set.SegmentWorkers, resolved.SegmentWorkers)
	intSetting("batch-size", "batch_size", set.BatchSize, resolved.BatchSize)

	if flags.Changed("async-pipeline") {
		req["async_pipeline"], _ = flags.GetBool("async-pipeline")
	} else if set.AsyncPipeline {
		req["async_pipeline"] = resolved.AsyncPipeline
	}
	for _, f := range []struct{ flag, key string }{
		{"offset-segments", "offset_fallback"},
		{"accurate-counts", "accurate_counts"},
	} {
		if flags.Changed(f.flag) {
			req[f.key], _ = flags.GetBool(f.flag)
		}
	}

	if flags.Changed("tables") {
		raw, _ := flags.GetString("tables")
		var tables []string
		for _, t := range strings.Split(raw, ",") {
			if t = strings.TrimSpace(t); t != "" {
				tables = append(tables, t)
			}
		}
		if len(tables) > 0 {
			req["tables"] = tables
		}
	} else if set.Tables {
		req["tables"] = resolved.Tables
	}

	if flags.Changed("exclude-columns") {
		raw, _ := flags.GetString("exclude-columns")
		// Checked in RunE.
		ex, _ := adapters.ParseExcludeColumns(strings.Split(raw, ","))
		req["exclude_columns"] = ex
	}

	if flags.Changed("where") {
		// Checked in RunE.
		req["row_filters"], _ = whereFilters(flags)
	}

	// Checked in RunE. Either flag replaces both of the project's renames.
	if flags.Changed("rename-table") || flags.Changed("rename-column") {
		tables, _ := flags.GetStringArray("rename-table")
		cols, _ := flags.GetStringArray("rename-column")
		req["rename_tables"], _ = adapters.ParseRenameTables(tables)
		req["rename_columns"], _ = adapters.ParseRenameColumns(cols)
	}

	if flags.Changed("transform") {
		// Checked in RunE.
		specs, _ := flags.GetStringArray("transform")
		req["transforms"], _ = adapters.ParseTransformSpecs(specs)
	}

	// Per run, always sent.
	req["recreate_schema"], _ = flags.GetBool("recreate-schema")
	req["truncate"], _ = flags.GetBool("truncate")
	if flags.Changed("bulk-copy") {
		req["bulk_copy"], _ = flags.GetBool("bulk-copy")
	} else {
		req["bulk_copy"] = resolved.BulkCopy
	}
	return req
}

// whereFilters reads the --where flags into row_filters.
func whereFilters(flags *pflag.FlagSet) (map[string]string, error) {
	specs, _ := flags.GetStringArray("where")
	raw, _ := flags.GetString("tables")
	var tables []string
	for _, t := range strings.Split(raw, ",") {
		if t = strings.TrimSpace(t); t != "" {
			tables = append(tables, t)
		}
	}
	f, err := adapters.ParseRowFilters(specs, tables)
	if err != nil {
		return nil, err
	}
	if _, err := adapters.NewRowFilters(f); err != nil {
		return nil, err
	}
	return f, nil
}

// startMigration POSTs to create a new migration with the given request body
// (transferRequest's fields, plus the validation overrides and mode) and
// returns its ID and the validation mode the server will apply once it
// completes.
func startMigration(projectID string, req map[string]any) (string, string, error) {
	body, _ := json.Marshal(req)
	resp, err := http.Post(
		ServerAddr+"/api/v1/projects/"+projectID+"/migrations",
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return "", "", fmt.Errorf("start migration: %w", err)
	}
	defer resp.Body.Close()

	var result struct {
		ID         string `json:"id"`
		Validation string `json:"validation"`
		Error      string `json:"error"`
	}
	json.NewDecoder(resp.Body).Decode(&result)

	if resp.StatusCode != http.StatusCreated {
		return "", "", fmt.Errorf("server error %d: %s", resp.StatusCode, result.Error)
	}
	return result.ID, result.Validation, nil
}

// statsPollInterval is how often pollStats asks for progress; tests shorten it.
var statsPollInterval = time.Second

// endedWithoutStats reports whether a migration the server has no stats for
// has ended, and how: nil for completed, an error for failed or cancelled
// (#280). Before, pollStats decoded the 404 as an empty snapshot and polled
// it forever.
func endedWithoutStats(migrationID string) (bool, error) {
	m, err := getMigration(migrationID)
	if err != nil {
		return false, nil // asked again on the next poll
	}
	switch m.Status {
	case "completed":
		fmt.Println("\nMigration complete.")
		return true, nil
	case "failed", "cancelled":
		fmt.Println()
		msg := m.Error
		if msg == "" {
			msg = "no error recorded"
		}
		return true, fmt.Errorf("migration %s %s (%s); 'xferdb resume' continues it from its checkpoints", migrationID, m.Status, msg)
	}
	return false, nil
}

// pollStats polls the stats endpoint every second and prints a full table-by-table
// progress view until the migration completes or fails.
func pollStats(migrationID string) error {
	url := fmt.Sprintf("%s/api/v1/migrations/%s/stats", ServerAddr, migrationID)
	var lastLines int
	var watch serverWatch
	for {
		time.Sleep(statsPollInterval)

		resp, err := http.Get(url)
		if err != nil {
			fmt.Printf("  [warn] stats fetch failed: %v\n", err)
			if gone := watch.failed(err); gone != nil {
				return gone
			}
			continue
		}
		if resp.StatusCode == http.StatusNotFound {
			// No stats for it on this server: it ended and the server
			// restarted, which marks a run it was in the middle of failed.
			resp.Body.Close()
			if done, err := endedWithoutStats(migrationID); done || err != nil {
				return err
			}
			if gone := watch.failed(fmt.Errorf("no stats for migration %s", migrationID)); gone != nil {
				return gone
			}
			continue
		}
		var snap stats.StatsSnapshot
		err = json.NewDecoder(resp.Body).Decode(&snap)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK {
			if err == nil {
				err = fmt.Errorf("server error %d", resp.StatusCode)
			}
			if gone := watch.failed(err); gone != nil {
				return gone
			}
			continue
		}
		watch.ok()

		// Move cursor up to overwrite previous output.
		if lastLines > 0 {
			fmt.Printf("\033[%dA", lastLines)
		}

		lines := renderProgress(snap)
		for _, l := range lines {
			fmt.Printf("\033[2K%s\n", l) // clear line then print
		}
		lastLines = len(lines)

		switch snap.Phase {
		case "snapshot_done":
			fmt.Printf("\nSnapshot copied: %s rows in %.1fs. Streaming changes from the source.\n",
				fmtInt(snap.Rows.Transferred), snap.ElapsedSeconds)
			return nil
		case "complete":
			fmt.Printf("\nMigration complete. Transferred %s rows in %.1fs.\n",
				fmtInt(snap.Rows.Transferred), snap.ElapsedSeconds)
			return nil
		case "failed":
			fmt.Println()
			return fmt.Errorf("migration failed: %s", strings.Join(snap.Errors, "; "))
		case "cancelled":
			fmt.Println()
			return fmt.Errorf("migration cancelled")
		}
	}
}

func renderProgress(snap stats.StatsSnapshot) []string {
	var lines []string
	lines = append(lines, fmt.Sprintf("Phase: %-14s  Elapsed: %s  ETA: %s",
		snap.Phase, fmtDuration(snap.ElapsedSeconds), fmtDuration(snap.ETASeconds)))
	lines = append(lines, fmt.Sprintf("Rows:  %s / %s   Rate: %.0f/s",
		fmtInt(snap.Rows.Transferred), fmtInt(snap.Rows.Total), snap.Rows.RatePerSecond))
	if snap.Rows.ReadRate > 0 || snap.Rows.WriteRate > 0 {
		lines = append(lines, fmt.Sprintf("Read:  %.0f/s   Write: %.0f/s",
			snap.Rows.ReadRate, snap.Rows.WriteRate))
	}
	cfg := snap.Config
	lines = append(lines, fmt.Sprintf("Batch: %s rows   Table workers: %d   Segment workers: %d",
		fmtInt(int64(cfg.BatchSize)), cfg.TableWorkers, cfg.SegmentWorkers))
	if snap.Resource != nil {
		r := snap.Resource
		lines = append(lines, fmt.Sprintf("Goroutines: %-5d  Heap: %.1f MiB  Sys: %.1f MiB  CPU: %.1f%%  GC: %d",
			r.Goroutines, r.MemAllocMB, r.MemSysMB, r.CPUPercent, r.GCNum))
		lines = append(lines, strings.Repeat("─", 60))
	} else {
		lines = append(lines, strings.Repeat("─", 60))
	}

	if snap.Phase == "post_schema" && snap.PostSchemaStatus != "" {
		lines = append(lines, fmt.Sprintf("  → %s", snap.PostSchemaStatus))
	}

	for _, t := range snap.TableDetails {
		var marker, detail string
		switch t.Status {
		case "done":
			marker = "✓"
			detail = fmt.Sprintf("%s rows", fmtInt(t.Transferred))
		case "in_progress":
			marker = "●"
			pct := 0
			if t.Total > 0 {
				pct = int(t.Transferred * 100 / t.Total)
			}
			detail = fmt.Sprintf("%s / %s rows  (%d%%)",
				fmtInt(t.Transferred), fmtInt(t.Total), pct)
		case "counting":
			marker = "◐"
			detail = "counting rows..."
		case "failed":
			marker = "✗"
			detail = "failed"
		case "cancelled":
			marker = "–"
			detail = "cancelled"
		case "not_started":
			marker = "·"
			detail = "not started"
		default:
			// Show context based on current phase.
			marker = "○"
			switch snap.Phase {
			case "schema":
				detail = "waiting for schema"
			case "post_schema":
				detail = "waiting for indexes"
			default:
				detail = "pending"
			}
		}
		lines = append(lines, fmt.Sprintf("  %s  %-30s  %s", marker, truncate(t.Name, 30), detail))
		if t.Status == "failed" && t.Error != "" {
			lines = append(lines, fmt.Sprintf("     └─ %s", truncate(t.Error, 72)))
		}
	}

	for _, e := range snap.Errors {
		lines = append(lines, "  ERROR: "+e)
	}
	return lines
}

func fmtDuration(seconds float64) string {
	s := int(seconds)
	if s < 60 {
		return fmt.Sprintf("%ds", s)
	}
	if s < 3600 {
		return fmt.Sprintf("%dm %ds", s/60, s%60)
	}
	if s < 86400 {
		return fmt.Sprintf("%dh %dm", s/3600, (s%3600)/60)
	}
	return fmt.Sprintf("%dd %dh", s/86400, (s%86400)/3600)
}

func fmtInt(n int64) string {
	s := fmt.Sprintf("%d", n)
	// Insert commas every 3 digits from the right.
	out := ""
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			out += ","
		}
		out += string(c)
	}
	return out
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}

// showStatsHistory fetches and displays recorded stats for a migration.
func showStatsHistory(migrationID string) error {
	url := fmt.Sprintf("%s/api/v1/migrations/%s/stats/history", ServerAddr, migrationID)
	resp, err := http.Get(url)
	if err != nil {
		return fmt.Errorf("fetch stats history: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("server returned %d", resp.StatusCode)
	}

	var records []struct {
		Timestamp       string  `json:"timestamp"`
		ElapsedSecs     float64 `json:"elapsed_secs"`
		Phase           string  `json:"phase"`
		RowsTotal       int64   `json:"rows_total"`
		RowsTransferred int64   `json:"rows_transferred"`
		RatePerSec      float64 `json:"rate_per_sec"`
		ReadRate        float64 `json:"read_rate"`
		WriteRate       float64 `json:"write_rate"`
		TablesTotal     int     `json:"tables_total"`
		TablesDone      int     `json:"tables_done"`
		TablesFailed    int     `json:"tables_failed"`
		Goroutines      int     `json:"goroutines"`
		MemAllocMB      float64 `json:"mem_alloc_mb"`
		MemSysMB        float64 `json:"mem_sys_mb"`
		CPUPercent      float64 `json:"cpu_percent"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&records); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}

	if len(records) == 0 {
		fmt.Println("No recorded stats for this migration.")
		return nil
	}

	fmt.Printf("Migration %s - %d recorded snapshots\n", migrationID, len(records))
	fmt.Println(strings.Repeat("─", 100))
	fmt.Printf("%-8s  %-12s  %-20s  %-10s  %-10s  %-10s  %-8s  %-8s\n",
		"Elapsed", "Phase", "Rows", "Rate/s", "Read/s", "Write/s", "Mem(MB)", "CPU%")
	fmt.Println(strings.Repeat("─", 100))

	for _, r := range records {
		pct := 0
		if r.RowsTotal > 0 {
			pct = int(r.RowsTransferred * 100 / r.RowsTotal)
		}
		rowsStr := fmt.Sprintf("%s/%s (%d%%)", fmtInt(r.RowsTransferred), fmtInt(r.RowsTotal), pct)
		fmt.Printf("%-8s  %-12s  %-20s  %-10.0f  %-10.0f  %-10.0f  %-8.1f  %-8.1f\n",
			fmtDuration(r.ElapsedSecs),
			r.Phase,
			rowsStr,
			r.RatePerSec,
			r.ReadRate,
			r.WriteRate,
			r.MemAllocMB,
			r.CPUPercent)
	}

	// Summary
	if len(records) > 0 {
		first := records[0]
		last := records[len(records)-1]
		fmt.Println(strings.Repeat("─", 100))
		fmt.Printf("Duration: %s  |  Final: %s rows transferred  |  Peak rate: %.0f/s\n",
			fmtDuration(last.ElapsedSecs),
			fmtInt(last.RowsTransferred),
			maxRate(records))
		fmt.Printf("Start: %s  |  End: %s\n", first.Timestamp, last.Timestamp)
	}

	return nil
}

func maxRate(records []struct {
	Timestamp       string  `json:"timestamp"`
	ElapsedSecs     float64 `json:"elapsed_secs"`
	Phase           string  `json:"phase"`
	RowsTotal       int64   `json:"rows_total"`
	RowsTransferred int64   `json:"rows_transferred"`
	RatePerSec      float64 `json:"rate_per_sec"`
	ReadRate        float64 `json:"read_rate"`
	WriteRate       float64 `json:"write_rate"`
	TablesTotal     int     `json:"tables_total"`
	TablesDone      int     `json:"tables_done"`
	TablesFailed    int     `json:"tables_failed"`
	Goroutines      int     `json:"goroutines"`
	MemAllocMB      float64 `json:"mem_alloc_mb"`
	MemSysMB        float64 `json:"mem_sys_mb"`
	CPUPercent      float64 `json:"cpu_percent"`
}) float64 {
	var max float64
	for _, r := range records {
		if r.RatePerSec > max {
			max = r.RatePerSec
		}
	}
	return max
}

// liveBetaNote is printed when a live migration starts: the feature is in
// beta until it has run against real workloads.
const liveBetaNote = "Live migration is in beta: try it on a copy of your data before relying on it in production."

// liveMigration is the part of GET /migrations/:id a live migration adds.
type liveMigration struct {
	Status string `json:"status"`
	Mode   string `json:"mode"`
	Phase  string `json:"phase"`
	Error  string `json:"error"`
	Live   *struct {
		LagBytes   int64    `json:"lag_bytes"`
		LagChanges uint64   `json:"lag_changes"`
		LagSeconds *float64 `json:"lag_seconds"`
		// BehindSeconds replaces LagBytes for a YugabyteDB source.
		BehindSeconds *float64 `json:"behind_seconds"`
		ChangesPerSec *float64 `json:"changes_per_sec"`
		QueueBytes    int64    `json:"queue_bytes"`
		Apply         *struct {
			ChangesApplied int64 `json:"changes_applied"`
		} `json:"apply"`
		CaptureError string            `json:"capture_error"`
		ApplyError   string            `json:"apply_error"`
		Cutover      *cutoverView      `json:"cutover"`
		SchemaChange *schemaChangeView `json:"schema_change"`
		Retention    *struct {
			RetainedBytes int64    `json:"retained_bytes"`
			WindowSeconds *float64 `json:"window_seconds"`
			LeftSeconds   *float64 `json:"left_seconds"`
		} `json:"retention"`
		Warnings []string `json:"warnings"`
	} `json:"live"`
}

// schemaChangeView is the schema change a live migration is paused at.
type schemaChangeView struct {
	Seq     uint64   `json:"seq"`
	Table   string   `json:"table"`
	Summary []string `json:"summary"`
}

// printLiveNotices prints, once each, a live migration's schema change and
// warnings, on lines of their own above the status line.
func printLiveNotices(m *liveMigration, seen map[string]bool) {
	if m.Live == nil {
		return
	}
	var notes []string
	if sc := m.Live.SchemaChange; sc != nil {
		notes = append(notes, fmt.Sprintf("Paused at a schema change on the source, table %s:\n    %s\n  Apply it to the target, then run 'xferdb resume'. Changes after it wait until then.",
			sc.Table, strings.Join(sc.Summary, "\n    ")))
	}
	for _, w := range m.Live.Warnings {
		notes = append(notes, "[warn] "+w)
	}
	for _, n := range notes {
		if !seen[n] {
			seen[n] = true
			fmt.Printf("\r\033[2K  %s\n", n)
		}
	}
}

// cutoverView is a live migration's cutover progress.
type cutoverView struct {
	Running bool `json:"running"`
	Steps   []struct {
		Name   string `json:"name"`
		Label  string `json:"label"`
		State  string `json:"state"`
		Detail string `json:"detail"`
	} `json:"steps"`
	Error string `json:"error"`
}

func getMigration(id string) (*liveMigration, error) {
	resp, err := http.Get(ServerAddr + "/api/v1/migrations/" + id)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get migration: %s", resp.Status)
	}
	var m liveMigration
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return nil, err
	}
	return &m, nil
}

func isLive(id string) bool {
	m, err := getMigration(id)
	return err == nil && m.Mode == "live"
}

// followLive shows a live migration's phase and lag on one line, refreshed
// every second, until it ends. Ctrl+C only stops following: the stream runs
// on in the server.
func followLive(id string) error {
	seen := map[string]bool{}
	var watch serverWatch
	for {
		m, err := getMigration(id)
		if err != nil {
			fmt.Printf("\n  [warn] %v\n", err)
			if gone := watch.failed(err); gone != nil {
				return gone
			}
			time.Sleep(time.Second)
			continue
		}
		watch.ok()
		switch m.Status {
		case "failed":
			fmt.Println()
			return fmt.Errorf("live migration failed: %s", m.Error)
		case "cancelled":
			fmt.Println()
			return fmt.Errorf("live migration cancelled")
		case "completed":
			fmt.Println("\nLive migration completed.")
			return nil
		}
		printLiveNotices(m, seen)
		fmt.Printf("\r\033[2K%s", liveLine(m))
		time.Sleep(time.Second)
	}
}

func liveLine(m *liveMigration) string {
	line := fmt.Sprintf("Phase: %-10s", m.Phase)
	if m.Status == "paused" {
		line += " (paused)"
	}
	l := m.Live
	if l == nil {
		return line + "  waiting for the stream..."
	}
	secs := "?"
	if l.LagSeconds != nil {
		secs = fmt.Sprintf("%.1fs", *l.LagSeconds)
	}
	behind := fmtBytes(l.LagBytes)
	if l.BehindSeconds != nil {
		behind = fmt.Sprintf("%.1fs", *l.BehindSeconds)
	}
	line += fmt.Sprintf("  Lag: %s changes, %s, %s behind the source", fmtInt(int64(l.LagChanges)), secs, behind)
	if r := l.Retention; r != nil && r.WindowSeconds != nil && r.LeftSeconds != nil {
		line += fmt.Sprintf("  Oplog: %s, %s left", fmtDuration(*r.WindowSeconds), fmtDuration(*r.LeftSeconds))
	} else if r != nil {
		line += fmt.Sprintf("  WAL held: %s", fmtBytes(r.RetainedBytes))
	}
	if l.Apply != nil {
		line += fmt.Sprintf("  Applied: %s", fmtInt(l.Apply.ChangesApplied))
		if l.ChangesPerSec != nil {
			line += fmt.Sprintf(" (%.1f/s)", *l.ChangesPerSec)
		}
	}
	if l.CaptureError != "" {
		line += "  capture: " + l.CaptureError
	}
	if l.ApplyError != "" {
		line += "  apply: " + l.ApplyError
	}
	return line
}

// fmtBytes renders a byte count with a binary unit, e.g. 1.5 MiB.
func fmtBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

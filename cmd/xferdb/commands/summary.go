package commands

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"gitea.homelab.local/nextdevops/XferDB/summary"
)

var summaryCmd = &cobra.Command{
	Use:   "summary",
	Short: "Show what a migration copied, and what the target lacks",
	Long: `Summarise a migration: its tables and rows, the indexes and constraints it
created, its latest validation, and the source and target compared object by
object (schemas, tables, views, indexes, keys, constraints, triggers,
sequences, functions, procedures, types, extensions...).

For each kind of object it shows how many the source and the target have,
and which of the source's the target lacks. XferDB copies tables, keys,
indexes and constraints; views, functions, triggers and the like are left
for you to recreate, and this lists them. Objects of tables the migration
didn't select are counted apart.

The comparison is taken when the migration ends; --refresh takes it again
now (for a migration from an older version, or after changing the target).

Examples:
  xferdb summary
  xferdb summary --names
  xferdb summary --migration 3f2a... --refresh
  xferdb summary --json`,
	RunE: func(cmd *cobra.Command, args []string) error {
		projectFlag, _ := cmd.Flags().GetString("project")
		migrationID, _ := cmd.Flags().GetString("migration")
		refresh, _ := cmd.Flags().GetBool("refresh")
		names, _ := cmd.Flags().GetBool("names")
		asJSON, _ := cmd.Flags().GetBool("json")
		if migrationID == "" {
			projectName, err := currentProject(projectFlag)
			if err != nil {
				return err
			}
			projectID, err := resolveProjectID(projectName)
			if err != nil {
				return err
			}
			if migrationID, err = latestMigrationID(projectID); err != nil {
				return err
			}
		}
		s, err := fetchSummary(migrationID, refresh)
		if err != nil {
			return err
		}
		if asJSON {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(s)
		}
		printSummary(s, names)
		return nil
	},
}

func init() {
	RootCmd.AddCommand(summaryCmd)
	summaryCmd.Flags().StringP("project", "p", "", "Project name (overrides current context)")
	summaryCmd.Flags().String("migration", "", "Migration ID (default: the project's latest migration)")
	summaryCmd.Flags().Bool("refresh", false, "Compare the source and target again now")
	summaryCmd.Flags().Bool("names", false, "List every object name, not just the first few missing")
	summaryCmd.Flags().Bool("json", false, "Print the summary as JSON")
}

func fetchSummary(migrationID string, refresh bool) (*summary.Migration, error) {
	url := ServerAddr + "/api/v1/migrations/" + migrationID + "/summary"
	var resp *http.Response
	var err error
	if refresh {
		resp, err = http.Post(url, "application/json", nil)
	} else {
		resp, err = http.Get(url)
	}
	if err != nil {
		return nil, fmt.Errorf("get summary: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error string `json:"error"`
		}
		json.NewDecoder(resp.Body).Decode(&e)
		return nil, fmt.Errorf("server error %d: %s", resp.StatusCode, e.Error)
	}
	var s summary.Migration
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return nil, fmt.Errorf("read summary: %w", err)
	}
	return &s, nil
}

// printSummaryAfterRun prints a finished migration's summary, waiting a
// little for the server's object comparison, unless the server says none
// is coming (a run its restart interrupted, #285). It never fails the
// command: the run's own result is what migrate reports.
func printSummaryAfterRun(migrationID string) {
	var s *summary.Migration
	for i := 0; i < summaryWaits; i++ {
		var err error
		if s, err = fetchSummary(migrationID, false); err != nil {
			fmt.Printf("\n(summary unavailable: %v)\n", err)
			return
		}
		if s.Objects != nil || !objectsComing(s) {
			break
		}
		time.Sleep(summaryPoll)
	}
	fmt.Println()
	printSummary(s, false)
	switch {
	case s.Objects != nil:
	case objectsComing(s):
		fmt.Println("  The source/target comparison is still running; see 'xferdb summary' in a moment.")
	default:
		fmt.Println("  No source/target comparison was taken for this run; 'xferdb summary --refresh' takes one.")
	}
}

// summaryWaits polls of summaryPoll each: how long printSummaryAfterRun
// waits for the object comparison.
var (
	summaryWaits = 30
	summaryPoll  = time.Second
)

// objectsComing says whether s's object comparison is still to come: the
// server says so, or is too old to say (then wait as before).
func objectsComing(s *summary.Migration) bool {
	return s.ObjectsPending == nil || *s.ObjectsPending
}

// shownNames is how many missing names a line lists without --names.
const shownNames = 5

func printSummary(s *summary.Migration, allNames bool) {
	head := fmt.Sprintf("Summary of migration %s: %s", s.MigrationID, s.Status)
	switch {
	case s.DurationSeconds >= 60:
		head += fmt.Sprintf(" in %s", fmtDuration(s.DurationSeconds))
	case s.DurationSeconds > 0:
		head += fmt.Sprintf(" in %.1fs", s.DurationSeconds)
	}
	fmt.Println(head)
	if s.Error != "" {
		fmt.Printf("  Error: %s\n", s.Error)
	}
	t := s.Tables
	line := fmt.Sprintf("  Tables: %d selected, %d completed", t.Selected, t.Completed)
	if t.Failed > 0 {
		line += fmt.Sprintf(", %d failed", t.Failed)
	}
	if t.Other > 0 {
		line += fmt.Sprintf(", %d not finished", t.Other)
	}
	fmt.Printf("%s   Rows: %s / %s\n", line, fmtInt(s.RowsTransferred), fmtInt(s.RowsTotal))
	for _, f := range s.FailedTables {
		fmt.Printf("    ✗ %s: %s\n", f.TableName, f.Error)
	}
	if len(s.SchemaSteps) > 0 {
		var parts []string
		for _, st := range s.SchemaSteps {
			p := fmt.Sprintf("%s %d done", strings.ReplaceAll(st.Kind, "_", " "), st.Done)
			if st.Failed > 0 {
				p += fmt.Sprintf(", %d failed", st.Failed)
			}
			if st.Skipped > 0 {
				p += fmt.Sprintf(", %d skipped (references a table not migrated)", st.Skipped)
			}
			parts = append(parts, p)
		}
		fmt.Printf("  Created after the copy: %s\n", strings.Join(parts, " · "))
	}
	if v := s.Validation; v != nil {
		var parts []string
		keys := make([]string, 0, len(v.Results))
		for k := range v.Results {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%d %s", v.Results[k], k))
		}
		fmt.Printf("  Validation (%s): %s", v.Level, v.Status)
		if len(parts) > 0 {
			fmt.Printf(", %s", strings.Join(parts, ", "))
		}
		fmt.Println()
	}

	o := s.Objects
	if o == nil {
		return
	}
	fmt.Printf("\n  Objects (%s → %s, compared %s):\n", o.SourceType, o.TargetType, o.CapturedAt.Local().Format("2006-01-02 15:04:05"))
	if o.SourceError != "" {
		fmt.Printf("    source not compared: %s\n", o.SourceError)
	}
	if o.TargetError != "" {
		fmt.Printf("    target not compared: %s\n", o.TargetError)
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "    KIND\tSOURCE\tTARGET\tON TARGET")
	notSelected := 0
	for _, ob := range o.Objects {
		label := summary.Labels[ob.Kind]
		if label == "" {
			label = ob.Kind
		}
		fmt.Fprintf(w, "    %s\t%s\t%s\t%s\n", label, count(ob.Source), count(ob.Target), onTarget(ob, o, allNames))
		notSelected += ob.NotSelected
	}
	w.Flush()
	if notSelected > 0 {
		fmt.Printf("    %d object(s) of tables this migration didn't select aren't counted as missing.\n", notSelected)
	}
	if allNames {
		for _, ob := range o.Objects {
			if len(ob.SourceNames) == 0 {
				continue
			}
			fmt.Printf("\n  %s on the source:\n", summary.Labels[ob.Kind])
			for _, n := range ob.SourceNames {
				fmt.Printf("    %s\n", n)
			}
			if ob.Truncated {
				fmt.Printf("    … (first %d)\n", summary.MaxNames)
			}
		}
	}
}

func count(n *int) string {
	if n == nil {
		return "—"
	}
	return fmt.Sprint(*n)
}

// onTarget says how the kind fared: all there, or what's missing.
func onTarget(ob summary.Object, o *summary.Inventories, allNames bool) string {
	switch {
	case ob.Source == nil || *ob.Source == 0:
		return ""
	case o.TargetError != "":
		return "?"
	case ob.NoTargetKind:
		return fmt.Sprintf("%s has no such objects", o.TargetType)
	case ob.Missing == 0:
		return "all"
	}
	shown := ob.MissingNames
	more := ob.Missing - len(shown)
	if !allNames && len(shown) > shownNames {
		more += len(shown) - shownNames
		shown = shown[:shownNames]
	}
	txt := fmt.Sprintf("%d missing", ob.Missing)
	if !ob.Copied {
		txt += " (not copied by XferDB)"
	}
	txt += ": " + strings.Join(shown, ", ")
	if more > 0 {
		txt += fmt.Sprintf(", +%d more", more)
	}
	return txt
}

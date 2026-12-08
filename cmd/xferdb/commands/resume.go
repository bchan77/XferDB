package commands

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"gitea.homelab.local/nextdevops/XferDB/validate"
)

// resumeCmd resumes the project's paused migration. A live migration paused
// at a schema change on the source (#102) is resumed past it: the change
// should be on the target by then.
var resumeCmd = &cobra.Command{
	Use:   "resume",
	Short: "Resume the project's paused, failed or cancelled migration",
	Long: `Resume the project's latest migration if it is paused, or if it failed or
was cancelled (a snapshot migration only).

A failed or cancelled migration runs again under the same id and settings:
tables it completed are skipped, the others continue from their last
checkpoint, nothing on the target is dropped or truncated, and of the indexes
and constraints created after the copy only those not yet created are run.
--table-workers may change how many tables are copied at once. Like
'xferdb migrate', it then waits for the validation the server runs (unless the
run's validation is off) and exits non-zero if a table fails it.

A live migration (beta) pauses by itself when a table's columns change on the
source (a column added, dropped or retyped): every change before it is
applied, none after it. Make the same change on the target, then resume:
the changes after it are applied to the target as it now is. The command
shows the change and asks first, unless --yes is given.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		projectFlag, _ := cmd.Flags().GetString("project")
		yes, _ := cmd.Flags().GetBool("yes")

		projectName, err := currentProject(projectFlag)
		if err != nil {
			return err
		}
		projectID, err := resolveProjectID(projectName)
		if err != nil {
			return err
		}
		migrationID, err := latestMigrationID(projectID)
		if err != nil {
			return err
		}
		m, err := getMigration(migrationID)
		if err != nil {
			return err
		}
		if m.Status == "failed" || m.Status == "cancelled" {
			if m.Mode == "live" {
				return fmt.Errorf("live migration %s %s; its stream is gone, so it can't be resumed: start a new one", migrationID, m.Status)
			}
			return resumeEnded(cmd, migrationID, m.Status)
		}
		if m.Status != "paused" {
			return fmt.Errorf("migration %s isn't paused, failed or cancelled (%s)", migrationID, m.Status)
		}
		if m.Live != nil && m.Live.SchemaChange != nil && !yes {
			sc := m.Live.SchemaChange
			fmt.Printf("Live migration %s is paused at a schema change on the source, table %s:\n    %s\n",
				migrationID, sc.Table, strings.Join(sc.Summary, "\n    "))
			fmt.Print("Have you made the same change on the target? [y/N] ")
			answer, _ := bufio.NewReader(os.Stdin).ReadString('\n')
			if a := strings.ToLower(strings.TrimSpace(answer)); a != "y" && a != "yes" {
				return fmt.Errorf("not resumed")
			}
		}
		if err := patchMigrationAction(migrationID, "resume"); err != nil {
			return err
		}
		fmt.Printf("Resumed migration %s.\n", migrationID)
		if m.Mode == "live" {
			return followLive(migrationID)
		}
		return nil
	},
}

func init() {
	resumeCmd.Flags().StringP("project", "p", "", "Project name (overrides current context)")
	resumeCmd.Flags().BoolP("yes", "y", false, "Don't ask to confirm a schema change is on the target")
	resumeCmd.Flags().Int("table-workers", 0, "For a failed or cancelled migration: tables copied at once (default: as the run began)")
	RootCmd.AddCommand(resumeCmd)
}

// patchMigrationAction pauses, resumes or cancels a migration.
// resumeEnded resumes a failed or cancelled snapshot migration and, like
// `xferdb migrate`, waits for the validation the server starts when it
// completes, exiting non-zero if a table fails it (#281). Without the wait a
// script got exit 0 with no result, and stopping the server afterwards cut
// the validation off ("interrupted by server restart").
func resumeEnded(cmd *cobra.Command, migrationID, status string) error {
	// Validations from before it ended (per_table mode) aren't the one to
	// wait for.
	seen := map[string]bool{}
	ids, _ := listValidationIDs(ServerAddr + "/api/v1/migrations/" + migrationID + "/validations")
	for _, id := range ids {
		seen[id] = true
	}
	workers, _ := cmd.Flags().GetInt("table-workers")
	var resumed struct {
		Validation string `json:"validation"` // the run's own setting
	}
	if err := patchMigrationInto(migrationID, map[string]any{"action": "resume", "table_workers": workers}, &resumed); err != nil {
		return err
	}
	fmt.Printf("Resumed %s migration %s.\n", status, migrationID)
	if err := pollStats(migrationID); err != nil {
		printSummaryAfterRun(migrationID)
		return err
	}
	if resumed.Validation == validate.ModeOff {
		fmt.Println("Validation skipped (validation: off).")
		printSummaryAfterRun(migrationID)
		return nil
	}
	fmt.Println("\nWaiting for validation...")
	verr := awaitValidationExcept(migrationID, seen)
	printSummaryAfterRun(migrationID)
	return verr
}

func patchMigrationAction(id, action string) error {
	return patchMigration(id, map[string]any{"action": action})
}

// patchMigration sends PATCH /migrations/:id with fields.
func patchMigration(id string, fields map[string]any) error {
	return patchMigrationInto(id, fields, nil)
}

// patchMigrationInto is patchMigration, decoding the response into out when
// it isn't nil.
func patchMigrationInto(id string, fields map[string]any, out any) error {
	action, _ := fields["action"].(string)
	body, _ := json.Marshal(fields)
	req, err := http.NewRequest(http.MethodPatch, ServerAddr+"/api/v1/migrations/"+id, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error string `json:"error"`
		}
		json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("%s refused: %s %s", action, resp.Status, e.Error)
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return fmt.Errorf("%s: decode response: %w", action, err)
		}
	}
	return nil
}

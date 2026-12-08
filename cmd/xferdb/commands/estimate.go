package commands

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"gitea.homelab.local/nextdevops/XferDB/estimate"
	"gitea.homelab.local/nextdevops/XferDB/units"
)

var estimateCmd = &cobra.Command{
	Use:   "estimate",
	Short: "Estimate a migration's size and duration before running it",
	Long: `Size the project's next migration without running it: the rows and bytes
of the tables it would copy (from the source's statistics where it keeps
them, counted otherwise), a range for how long it would take, and tables
worth a look first (no primary key, very large).

The time range comes from the project's past migrations when it has some.
Before the first, it comes from timing one batch read from the source,
which is rough: writes, indexes and validation aren't measured.

--tables, --table-workers, --segment-workers and --batch-size take the place
of the project's settings, as they would for 'xferdb migrate'.

Examples:
  xferdb estimate
  xferdb estimate --project orders --table-workers 4
  xferdb estimate --json`,
	RunE: runEstimate,
}

func init() {
	RootCmd.AddCommand(estimateCmd)
	estimateCmd.Flags().StringP("project", "p", "", "Project name (overrides current context)")
	estimateCmd.Flags().String("tables", "", "Comma-separated list of tables to estimate (default: the project's)")
	estimateCmd.Flags().Int("table-workers", -1, "Tables to migrate concurrently (default: the project's setting)")
	estimateCmd.Flags().Int("segment-workers", -1, "Parallel workers per table (default: the project's setting)")
	estimateCmd.Flags().Int("batch-size", -1, "Rows per batch (default: the project's setting)")
	estimateCmd.Flags().Bool("json", false, "Print the estimate as JSON")
}

func runEstimate(cmd *cobra.Command, _ []string) error {
	projectFlag, _ := cmd.Flags().GetString("project")
	name, err := currentProject(projectFlag)
	if err != nil {
		return err
	}
	projectID, err := resolveProjectID(name)
	if err != nil {
		return err
	}
	body := map[string]any{}
	if t, _ := cmd.Flags().GetString("tables"); t != "" {
		var tables []string
		for _, s := range strings.Split(t, ",") {
			if s = strings.TrimSpace(s); s != "" {
				tables = append(tables, s)
			}
		}
		body["tables"] = tables
	}
	for _, f := range []string{"table-workers", "segment-workers", "batch-size"} {
		if v, _ := cmd.Flags().GetInt(f); v >= 0 && cmd.Flags().Changed(f) {
			body[strings.ReplaceAll(f, "-", "_")] = v
		}
	}
	data, _ := json.Marshal(body)
	resp, err := http.Post(ServerAddr+"/api/v1/projects/"+projectID+"/estimate", "application/json", bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("API request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e map[string]any
		json.NewDecoder(resp.Body).Decode(&e) //nolint:errcheck
		return fmt.Errorf("server error %d: %v", resp.StatusCode, e["error"])
	}
	var res estimate.Result
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	if asJSON, _ := cmd.Flags().GetBool("json"); asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(res)
	}
	printEstimate(&res)
	return nil
}

func printEstimate(res *estimate.Result) {
	size := units.IEC(res.TotalBytes)
	if res.BytesPartial {
		size += " (some tables' size unknown)"
	}
	fmt.Printf("Tables:    %d\n", res.Tables)
	fmt.Printf("Rows:      %s\n", fmtInt(res.TotalRows))
	fmt.Printf("Size:      %s\n", size)
	if d := res.Duration; d != nil {
		if d.Min == d.Max {
			fmt.Printf("Duration:  about %s\n", fmtDuration(float64(d.Min)))
		} else {
			fmt.Printf("Duration:  %s – %s\n", fmtDuration(float64(d.Min)), fmtDuration(float64(d.Max)))
		}
	} else {
		fmt.Printf("Duration:  unknown\n")
	}
	if res.DurationNote != "" {
		fmt.Printf("           %s\n", res.DurationNote)
	}

	if len(res.TableDetails) > 0 {
		fmt.Println()
		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "TABLE\tROWS\tSIZE\tPK")
		const shown = 20
		for i, t := range res.TableDetails {
			if i == shown {
				fmt.Fprintf(tw, "... %d more\t\t\t\n", len(res.TableDetails)-shown)
				break
			}
			rows := fmtInt(t.Rows)
			if t.RowsFrom == estimate.FromStatistics {
				rows = "~" + rows
			}
			sz := "-"
			if t.Bytes != nil {
				sz = units.IEC(*t.Bytes)
			}
			pk := "yes"
			if !t.HasPrimaryKey {
				pk = "no"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", t.Name, rows, sz, pk)
		}
		tw.Flush()
	}

	if len(res.Warnings) > 0 {
		fmt.Println()
		fmt.Println("Warnings:")
		for _, w := range res.Warnings {
			fmt.Printf("  %s: %s\n", w.Table, w.Message)
		}
	}
}

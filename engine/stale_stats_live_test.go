package engine

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/estimate"
	"gitea.homelab.local/nextdevops/XferDB/registry"
)

// TestStaleStatisticsLive covers #291: statistics that say 18 rows for a
// table of 50,000 (nightly #661, a MySQL source restored from a data
// directory) are checked with a bounded count, which counts the table and
// warns, while a small table with good statistics is counted as it is. The
// statistics are made stale as a restored server would have them:
// PostgreSQL analysed with autovacuum off before the bulk insert; MySQL's
// persistent statistics set back and reloaded with FLUSH TABLE. Needs
// XFERDB_TEST_PAIRS_PG and XFERDB_TEST_PAIRS_MYSQL, as TestColumnDefaultsLive.
func TestStaleStatisticsLive(t *testing.T) {
	pgAddr, myAddr := os.Getenv("XFERDB_TEST_PAIRS_PG"), os.Getenv("XFERDB_TEST_PAIRS_MYSQL")
	if pgAddr == "" || myAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG / XFERDB_TEST_PAIRS_MYSQL not set; skipping live stale statistics test")
	}
	open := pairOpener(t, t.TempDir(), pgAddr, myAddr)
	for _, typ := range []string{"postgres", "mysql"} {
		t.Run(typ, func(t *testing.T) {
			name := fmt.Sprintf("stale_%s_%d", typ[:2], time.Now().UnixNano()%1e6)
			db, cfg := open(typ, name)
			defer db.Close()
			series := func(from, to int) string {
				if typ == "postgres" {
					return fmt.Sprintf(`SELECT g, 'x' FROM generate_series(%d, %d) g`, from, to)
				}
				return fmt.Sprintf(`WITH RECURSIVE s(n) AS (SELECT %d UNION ALL SELECT n + 1 FROM s WHERE n < %d) SELECT n, 'x' FROM s`, from, to)
			}
			if typ == "mysql" {
				execDB(t, db, `SET SESSION cte_max_recursion_depth = 100000`)
				execDB(t, db, `CREATE TABLE ragged (id int PRIMARY KEY, v varchar(10)) STATS_PERSISTENT=1 STATS_AUTO_RECALC=0`)
				execDB(t, db, `CREATE TABLE fine (id int PRIMARY KEY, v varchar(10))`)
			} else {
				execDB(t, db, `CREATE TABLE ragged (id int PRIMARY KEY, v text) WITH (autovacuum_enabled = false)`)
				execDB(t, db, `CREATE TABLE fine (id int PRIMARY KEY, v text)`)
			}
			execDB(t, db, `INSERT INTO ragged `+series(1, 18))
			analyze := "ANALYZE "
			if typ == "mysql" {
				analyze = "ANALYZE TABLE "
			}
			execDB(t, db, analyze+"ragged")
			execDB(t, db, `INSERT INTO ragged `+series(19, 50000))
			execDB(t, db, `INSERT INTO fine `+series(1, 500))
			execDB(t, db, analyze+"fine")
			if typ == "mysql" {
				// What a server started on a restored data directory reads.
				execDB(t, db, fmt.Sprintf(`UPDATE mysql.innodb_table_stats SET n_rows = 18 WHERE database_name = '%s' AND table_name = 'ragged'`, name))
				execDB(t, db, `FLUSH TABLE ragged`)
			}

			ctx := context.Background()
			src, err := registry.NewSource(cfg.Type)
			if err != nil {
				t.Fatal(err)
			}
			if err := src.Connect(ctx, cfg); err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			pk := []adapters.ColumnDef{{Name: "id", PrimaryKey: true}}
			tables := []adapters.TableSchema{{Name: "ragged", Columns: pk}, {Name: "fine", Columns: pk}}
			res, err := estimate.Run(ctx, estimate.Input{Source: src, Tables: tables})
			if err != nil {
				t.Fatal(err)
			}
			got := map[string]estimate.Table{}
			for _, d := range res.TableDetails {
				got[d.Name] = d
			}
			if r := got["ragged"]; r.Rows != 50000 || r.RowsFrom != estimate.FromCount {
				t.Errorf("ragged: %d rows from %s, want 50000 counted", r.Rows, r.RowsFrom)
			}
			if f := got["fine"]; f.Rows != 500 || f.Bytes == nil {
				t.Errorf("fine: %d rows, bytes %v; want 500 and its size", f.Rows, f.Bytes)
			}
			var warned []string
			for _, w := range res.Warnings {
				if w.Type == estimate.WarnStaleStats {
					warned = append(warned, w.Table+": "+w.Message)
				}
			}
			if len(warned) != 1 || !strings.Contains(warned[0], "ragged") || !strings.Contains(warned[0], "say 18 rows") {
				t.Errorf("stale_statistics warnings %q, want one for ragged (18 rows)", warned)
			}
		})
	}
}

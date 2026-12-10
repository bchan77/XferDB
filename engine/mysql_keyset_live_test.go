package engine

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// TestMySQLKeysetLive copies MySQL tables with one reader, in small batches,
// which now pages by primary key instead of OFFSET without ORDER BY (#323):
// an unsigned key up to 2^64-1, keys past 2^53 a few apart (compared as
// doubles they would repeat or skip rows), a composite key in an order
// other than its columns', under a case-insensitive collation, and a decimal
// key, which still pages by OFFSET. Every row must arrive once, and the
// pageable tables' checkpoints hold a key. Needs XFERDB_TEST_PAIRS_MYSQL.
func TestMySQLKeysetLive(t *testing.T) {
	myAddr := os.Getenv("XFERDB_TEST_PAIRS_MYSQL")
	if myAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_MYSQL not set; skipping live MySQL keyset test")
	}
	ctx := context.Background()
	dir := t.TempDir()
	open := pairOpener(t, dir, "", myAddr)
	name := fmt.Sprintf("mks_%d", time.Now().UnixNano()%1e7)
	src, scfg := open("mysql", name+"_s")
	defer src.Close()
	for _, s := range []string{
		`CREATE TABLE big (id bigint unsigned PRIMARY KEY, v int)`,
		`INSERT INTO big SELECT 18446744073709551615 - n, n FROM (SELECT a.n + 10 * b.n AS n FROM
			(SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) a,
			(SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) b) d`,
		`INSERT INTO big SELECT 9007199254740990 + id, id FROM (SELECT 0 id UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7) d`,
		`CREATE TABLE pair (n int, code varchar(8) COLLATE utf8mb4_general_ci, note text, PRIMARY KEY (code, n))`,
		`INSERT INTO pair SELECT b.n - 5, CONCAT(ELT(a.n + 1, 'a', 'B', 'c', 'D', 'e'), ''), 'x' FROM
			(SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4) a,
			(SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) b`,
		`CREATE TABLE price (p decimal(6,2) PRIMARY KEY, v int)`,
		`INSERT INTO price SELECT n / 4, n FROM (SELECT a.n + 10 * b.n AS n FROM
			(SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) a,
			(SELECT 0 n UNION SELECT 1 UNION SELECT 2) b) d`,
	} {
		execDB(t, src, s)
	}
	tgt, tcfg := open("mysql", name+"_t")
	defer tgt.Close()
	meta, err := state.Open(filepath.Join(dir, name+".state"))
	if err != nil {
		t.Fatal(err)
	}
	defer meta.Close()
	p := &adapters.Project{ID: name, Name: name, SourceConfig: scfg, TargetConfig: tcfg, CreatedAt: time.Now()}
	p.TransferConfig.RecreateSchema = true
	p.TransferConfig.BatchSize = 7
	p.TransferConfig.SegmentWorkers = 1
	if err := meta.CreateProject(ctx, p); err != nil {
		t.Fatal(err)
	}
	mig := &adapters.Migration{ID: name, ProjectID: p.ID, Status: adapters.StatusPending, CreatedAt: time.Now()}
	if err := meta.CreateMigration(ctx, mig); err != nil {
		t.Fatal(err)
	}
	if err := New(mig.ID, p, meta).Run(ctx); err != nil {
		t.Fatalf("migration: %v", err)
	}
	sum := func(db *sql.DB, q string) string {
		var s string
		if err := db.QueryRow(q).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	for table, q := range map[string]string{
		"big":   `SELECT CONCAT(COUNT(*), ' ', SUM(id), ' ', SUM(v)) FROM big`,
		"pair":  `SELECT CONCAT(COUNT(*), ' ', COUNT(DISTINCT code, n), ' ', SUM(n)) FROM pair`,
		"price": `SELECT CONCAT(COUNT(*), ' ', SUM(p), ' ', SUM(v)) FROM price`,
	} {
		if s, g := sum(src, q), sum(tgt, q); s != g {
			t.Errorf("%s: target %s, source %s", table, g, s)
		}
		cp, err := meta.GetLastCheckpoint(ctx, mig.ID, table)
		if err != nil {
			t.Fatal(err)
		}
		byKey := cp != nil && cp.LastPK != ""
		if byKey != (table != "price") {
			t.Errorf("%s: paged by key %v (checkpoint %+v)", table, byKey, cp)
		}
	}
}

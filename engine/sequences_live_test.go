package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// TestDefaultSequencesLive migrates PostgreSQL tables whose defaults call
// nextval() on standalone sequences (#301): one in another schema, one
// inside an expression, one never used yet. On a PostgreSQL target the
// sequences exist and a new row continues from the source's value; other
// targets drop those defaults and still migrate. Run both with the
// project's defaults (pg_dump when the host has it) and with an exclusion,
// which makes the adapters build the schema. Needs XFERDB_TEST_PAIRS_PG
// (XFERDB_TEST_PAIRS_MYSQL adds a MySQL target).
func TestDefaultSequencesLive(t *testing.T) {
	pgAddr, myAddr := os.Getenv("XFERDB_TEST_PAIRS_PG"), os.Getenv("XFERDB_TEST_PAIRS_MYSQL")
	if pgAddr == "" {
		t.Skip("XFERDB_TEST_PAIRS_PG not set; skipping live sequence test")
	}
	dir := t.TempDir()
	open := pairOpener(t, dir, pgAddr, myAddr)
	targets := []string{"postgres", "sqlite"}
	if myAddr != "" {
		targets = append(targets, "mysql")
	}
	for _, tn := range targets {
		for _, mode := range []string{"default", "exclude"} {
			t.Run(tn+"_"+mode, func(t *testing.T) {
				ctx := context.Background()
				name := fmt.Sprintf("seq_%s_%s_%d", tn[:2], mode[:2], time.Now().UnixNano()%1e6)
				src, scfg := open("postgres", name+"_s")
				defer src.Close()
				for _, stmt := range []string{
					`CREATE SCHEMA audit`,
					`CREATE SEQUENCE audit.change_log_seq START 1000`,
					`CREATE TABLE audit.change_log (id bigint PRIMARY KEY DEFAULT nextval('audit.change_log_seq'::regclass), note text, junk text)`,
					`CREATE SEQUENCE invoice_number_seq INCREMENT 10 START 500`,
					`CREATE TABLE invoices (id int PRIMARY KEY, number text NOT NULL DEFAULT ('INV-'::text || nextval('invoice_number_seq'::regclass)))`,
					`CREATE SEQUENCE badge_seq`,
					`CREATE TABLE badges (id int PRIMARY KEY, badge_no bigint DEFAULT nextval('badge_seq'::regclass))`,
					`INSERT INTO audit.change_log (note) SELECT 'n' || g FROM generate_series(1, 5) g`,
					`INSERT INTO invoices (id) VALUES (1), (2), (3)`,
					`INSERT INTO badges (id, badge_no) VALUES (1, 77)`,
				} {
					execDB(t, src, stmt)
				}
				tgt, tcfg := open(tn, name+"_t")
				defer tgt.Close()

				meta, err := state.Open(filepath.Join(dir, name+".state"))
				if err != nil {
					t.Fatal(err)
				}
				defer meta.Close()
				p := &adapters.Project{ID: name, Name: name, SourceConfig: scfg, TargetConfig: tcfg, CreatedAt: time.Now()}
				if mode == "exclude" {
					p.TransferConfig.ExcludeColumns = map[string][]string{"audit.change_log": {"junk"}}
				}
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

				log := "audit.change_log"
				if tn != "postgres" {
					log = "`audit.change_log`"
					if tn == "sqlite" {
						log = `"audit.change_log"`
					}
				}
				var n int
				if err := tgt.QueryRow(`SELECT count(*) FROM ` + log).Scan(&n); err != nil || n != 5 {
					t.Fatalf("change_log rows = %d, %v", n, err)
				}
				if tn != "postgres" {
					return // the nextval defaults are dropped there
				}
				// The next values continue from the source's: 1000..1004
				// and 500, 510, 520 were handed out; badge_seq never was.
				execDB(t, tgt, `INSERT INTO audit.change_log (note) VALUES ('new')`)
				execDB(t, tgt, `INSERT INTO invoices (id) VALUES (4)`)
				execDB(t, tgt, `INSERT INTO badges (id) VALUES (2)`)
				var id int64
				var number string
				var badge int64
				if err := tgt.QueryRow(`SELECT id FROM audit.change_log WHERE note = 'new'`).Scan(&id); err != nil || id != 1005 {
					t.Errorf("new change_log id = %d, %v; want 1005", id, err)
				}
				if err := tgt.QueryRow(`SELECT number FROM invoices WHERE id = 4`).Scan(&number); err != nil || number != "INV-530" {
					t.Errorf("new invoice number = %q, %v; want INV-530", number, err)
				}
				if err := tgt.QueryRow(`SELECT badge_no FROM badges WHERE id = 2`).Scan(&badge); err != nil || badge != 1 {
					t.Errorf("new badge_no = %d, %v; want 1 (the sequence's start)", badge, err)
				}
			})
		}
	}
}

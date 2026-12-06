package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"gitea.homelab.local/nextdevops/XferDB/cdc/live"
	"gitea.homelab.local/nextdevops/XferDB/cdc/worker"
	"gitea.homelab.local/nextdevops/XferDB/state"
)

// holdLauncher is an InProcessLauncher whose capture worker can be kept
// from starting, as a capture that keeps failing.
type holdLauncher struct {
	live.InProcessLauncher
	hold atomic.Bool
}

func (l *holdLauncher) Start(dir, role string) error {
	if role == worker.RoleCapture && l.hold.Load() {
		return nil
	}
	return l.InProcessLauncher.Start(dir, role)
}

// TestLiveMongoOplogWindow: a live migration from a replica set whose
// oplog is small (XFERDB_TEST_MONGO_SMALL_OPLOG, a replica set started with
// --oplogSize 990, the minimum; each run writes about 2.5 GB of oplog).
//
// First, with capture running, the oplog rolls past where the stream
// started: capture resumes from what it confirmed since, so a capture that
// is down for a moment must not fail the migration as lost (#240). Then,
// with capture kept down, writes roll the oplog towards the resume point:
// the migration page shows the oplog window and the time left, and warns
// (#186) before the migration is failed as lost, in MongoDB's terms.
func TestLiveMongoOplogWindow(t *testing.T) {
	uri := os.Getenv("XFERDB_TEST_MONGO_SMALL_OPLOG")
	if uri == "" {
		t.Skip("XFERDB_TEST_MONGO_SMALL_OPLOG not set; skipping oplog window test")
	}
	ctx := context.Background()
	dbName := fmt.Sprintf("xferdb_oplog_%d", time.Now().UnixNano())
	srcURI := withDB(uri, dbName)
	client, err := mongo.Connect(options.Client().ApplyURI(srcURI))
	if err != nil {
		t.Fatal(err)
	}
	mdb := client.Database(dbName)
	filler := client.Database(dbName + "_filler").Collection("f")
	t.Cleanup(func() {
		mdb.Drop(context.Background())                                 //nolint:errcheck
		client.Database(dbName + "_filler").Drop(context.Background()) //nolint:errcheck
		client.Disconnect(context.Background())                        //nolint:errcheck
	})
	things := mdb.Collection("things")
	for i := 0; i < 10; i++ {
		if _, err := things.InsertOne(ctx, bson.D{{Key: "_id", Value: int64(i)}, {Key: "v", Value: int64(i)}}); err != nil {
			t.Fatal(err)
		}
	}

	dir := t.TempDir()
	db, err := state.Open(filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	launcher := &holdLauncher{}
	t.Cleanup(launcher.StopAll)
	s := NewServer(db, slog.New(slog.DiscardHandler))
	s.EnableLive(filepath.Join(dir, "cdc"), launcher)
	s.live.Interval = 200 * time.Millisecond
	hs := httptest.NewServer(s.Handler())
	t.Cleanup(func() { s.live.Shutdown(); hs.Close() })

	var p struct {
		ID string `json:"id"`
	}
	post(t, hs.URL+"/api/v1/projects", map[string]any{
		"name":          "oplog-" + dbName,
		"source_config": map[string]any{"type": "mongodb", "dsn": srcURI},
		"target_config": map[string]any{"type": "sqlite", "dsn": filepath.Join(dir, "target.db")},
	}, http.StatusCreated, &p)
	analyzeMongo(t, hs, p.ID)
	var m struct {
		ID string `json:"id"`
	}
	post(t, hs.URL+"/api/v1/projects/"+p.ID+"/migrations", map[string]any{
		"mode": "live", "tables": []string{"things"}, "validation": "off",
	}, http.StatusCreated, &m)
	waitLive(t, hs, m.ID, "streaming", func(l liveMig) bool { return l.Phase == "streaming" })
	wdir := filepath.Join(dir, "cdc", m.ID)

	type oplogStatus struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Live   struct {
			Retention *struct {
				WindowSeconds *float64 `json:"window_seconds"`
				LeftSeconds   *float64 `json:"left_seconds"`
			} `json:"retention"`
			Warnings []string `json:"warnings"`
		} `json:"live"`
	}
	status := func() oplogStatus {
		var st oplogStatus
		get(t, hs.URL+"/api/v1/migrations/"+m.ID, &st)
		return st
	}
	// oldest is the cluster time of the oplog's oldest entry.
	oldest := func() uint32 {
		var e struct {
			TS bson.Timestamp `bson:"ts"`
		}
		if err := client.Database("local").Collection("oplog.rs").FindOne(ctx, bson.D{},
			options.FindOne().SetSort(bson.D{{Key: "$natural", Value: 1}})).Decode(&e); err != nil {
			t.Fatal(err)
		}
		return e.TS.T
	}
	blob := strings.Repeat("x", 1<<20)
	var n atomic.Int64
	fill := func(mb int) {
		t.Helper()
		var wg sync.WaitGroup
		errs := make(chan error, 4)
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < mb/4; i++ {
					if _, err := filler.InsertOne(ctx, bson.D{{Key: "_id", Value: n.Add(1)}, {Key: "b", Value: blob}}); err != nil {
						errs <- err
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errs)
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
		filler.Drop(ctx) //nolint:errcheck
	}

	// 1. Roll the oplog past the stream's start with capture running, a
	// change to things now and then so capture confirms them.
	started := uint32(time.Now().Unix())
	for oldest() <= started+1 {
		if _, err := things.UpdateOne(ctx, bson.D{{Key: "_id", Value: int64(1)}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "v", Value: 1}}}}); err != nil {
			t.Fatal(err)
		}
		fill(200)
	}
	time.Sleep(time.Second) // capture confirms past the filler
	if st := status(); st.Status == "failed" {
		t.Fatalf("failed with capture running: %s", st.Error)
	}
	t.Logf("oplog rolled past the stream's start (oldest %d > %d)", oldest(), started)

	// Capture down for a few seconds: it can still resume from what it
	// confirmed, so the migration must not fail as lost.
	launcher.hold.Store(true)
	if err := launcher.Stop(ctx, wdir, worker.RoleCapture); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		if st := status(); st.Status == "failed" {
			t.Fatalf("capture down %s after the stream's start left the oplog: %s", "briefly", st.Error)
		}
	}
	launcher.hold.Store(false)
	if _, err := things.InsertOne(ctx, bson.D{{Key: "_id", Value: int64(100)}, {Key: "v", Value: int64(100)}}); err != nil {
		t.Fatal(err)
	}
	waitLive(t, hs, m.ID, "the insert after capture restarted", func(l liveMig) bool {
		return l.Live.Apply != nil && l.Live.Apply.Tables["things"].Inserts >= 1
	})

	// 2. Capture kept down, writes roll the oplog past the resume point:
	// a warning, with the window and the time left, then the migration
	// fails as lost, saying so in MongoDB's terms.
	launcher.hold.Store(true)
	if err := launcher.Stop(ctx, wdir, worker.RoleCapture); err != nil {
		t.Fatal(err)
	}
	// Capture resumes from what it confirmed last (the queue's last change
	// is no later): roll the oplog past it.
	b, err := os.ReadFile(worker.ConfirmedFile(wdir))
	if err != nil {
		t.Fatal(err)
	}
	var resumeT uint32
	fmt.Sscanf(string(b), "%d.", &resumeT)
	warned, window := "", false
	seen := func(st oplogStatus) {
		if r := st.Live.Retention; r != nil && r.WindowSeconds != nil && r.LeftSeconds != nil {
			window = true
		}
		for _, w := range st.Live.Warnings {
			if strings.Contains(w, "oplog will drop changes") {
				warned = w
			}
		}
	}
	for deadline := time.Now().Add(10 * time.Minute); oldest() <= resumeT; fill(200) {
		st := status()
		if st.Status == "failed" {
			t.Fatalf("failed before the oplog rolled past the resume point %s: %s", b, st.Error)
		}
		seen(st)
		if time.Now().After(deadline) {
			t.Fatalf("the oplog didn't roll past %s", b)
		}
	}
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		st := status()
		if st.Status == "failed" {
			if !strings.Contains(st.Error, "change log no longer reaches back") || !strings.Contains(st.Error, "oplog from") || strings.Contains(st.Error, "replication slot") {
				t.Fatalf("lost, with the wrong reason: %s", st.Error)
			}
			if warned == "" {
				t.Fatalf("failed as lost with no oplog warning before: %s", st.Error)
			}
			if !window {
				t.Error("no oplog window / time left reported before it was lost")
			}
			t.Logf("warned %q, then failed: %s", warned, st.Error)
			return
		}
		seen(st)
	}
	t.Fatalf("not lost once the oplog rolled past the resume point %s", b)
}

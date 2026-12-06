package mongo

import (
	"context"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// shardedDB is mongoRS on XFERDB_TEST_MONGO_SHARDED only.
func shardedDB(t *testing.T) (string, *mongo.Database) {
	t.Helper()
	if os.Getenv("XFERDB_TEST_MONGO_SHARDED") == "" {
		t.Skip("XFERDB_TEST_MONGO_SHARDED not set; skipping sharded oplog test")
	}
	t.Setenv("XFERDB_TEST_MONGO_RS", "")
	return mongoRS(t)
}

// rollOplog writes 1 MB documents to an unsharded collection of db, which
// all go to the database's primary shard, until done reports true (checked
// after the first maxMB/4 and every 300 MB after), at most maxMB. mongod
// truncates its oplog lazily, past its size, so how much it takes varies.
func rollOplog(t *testing.T, db *mongo.Database, maxMB int64, done func() bool) int64 {
	t.Helper()
	ctx := context.Background()
	filler := db.Collection("filler")
	blob := strings.Repeat("x", 1<<20)
	var n atomic.Int64
	fill := func(mb int64) {
		var wg sync.WaitGroup
		stop := n.Load() + mb
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for n.Load() < stop {
					if _, err := filler.InsertOne(ctx, bson.D{{Key: "_id", Value: n.Add(1)}, {Key: "b", Value: blob}}); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		wg.Wait()
		filler.Drop(ctx) //nolint:errcheck
	}
	for fill(maxMB / 4); n.Load() < maxMB; fill(300) {
		if done() {
			break
		}
	}
	return n.Load()
}

// TestRetentionAtShardedLost: through mongos, a resume point a shard's oplog
// no longer has is reported lost (#243). Needs XFERDB_TEST_MONGO_SHARDED
// with shards started with a small oplog (--oplogSize 990); writes up to
// 5 GB to one shard.
func TestRetentionAtShardedLost(t *testing.T) {
	dsn, db := shardedDB(t)
	ctx := context.Background()
	if _, err := db.Collection("c").InsertOne(ctx, bson.D{{Key: "a", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	src, err := NewChangeSource(ctx, adapters.ConnectionConfig{Type: "mongodb", DSN: dsn}, "test")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	start, err := src.CurrentPosition(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ret, err := src.RetentionAt(ctx, start); err != nil || ret.Lost {
		t.Fatalf("retention from now: %+v %v", ret, err)
	}
	lost := func() bool {
		src.mu.Lock()
		src.probedAt = src.probedAt.AddDate(0, 0, -1) // probe again now
		src.mu.Unlock()
		ret, err := src.RetentionAt(ctx, start)
		if err != nil {
			t.Fatal(err)
		}
		return ret.Lost
	}
	mb := rollOplog(t, db, 5000, lost)
	if !lost() {
		t.Fatalf("after %d MB to one shard, the stream from before them isn't reported lost", mb)
	}
	t.Logf("lost after %d MB to one shard", mb)
}

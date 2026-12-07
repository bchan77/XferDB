package mongo

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// oplogCheck runs readiness on dsn and returns its oplog window check.
func oplogCheck(t *testing.T, dsn string) adapters.LiveCheck {
	t.Helper()
	s := &Source{}
	if err := s.Connect(context.Background(), adapters.ConnectionConfig{Type: "mongodb", DSN: dsn}); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checks, err := s.LiveChecks(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range checks {
		if c.Name == "oplog window" {
			return c
		}
	}
	t.Fatalf("no oplog window check in %+v", checks)
	return adapters.LiveCheck{}
}

// TestShardedOplogWindow: through mongos, readiness measures the shortest
// shard oplog window with change streams opened in the past (#187). Writes
// to an unsharded collection all go to the database's primary shard, rolling
// over only its oplog. Needs XFERDB_TEST_MONGO_SHARDED with shards started
// with a small oplog (--oplogSize 990); writes up to 5 GB to one shard.
func TestShardedOplogWindow(t *testing.T) {
	dsn, db := shardedDB(t)
	ctx := context.Background()
	if _, err := db.Collection("c").InsertOne(ctx, bson.D{{Key: "a", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	defer func(p []time.Duration) { shardWindowProbes = p }(shardWindowProbes)
	shardWindowProbes = []time.Duration{time.Hour, 3 * time.Second}

	c := oplogCheck(t, dsn)
	t.Logf("before: ok=%v warning=%v %s", c.OK, c.Warning, c.Detail)
	if strings.Contains(c.Detail, "can't be read through mongos") || (!c.OK && !strings.Contains(c.Detail, "a shard's oplog")) {
		t.Fatalf("the window wasn't measured: %+v", c)
	}

	// Roll the primary shard's oplog over: it then holds only the last
	// seconds of writes, while the other shard's may still reach back.
	mb := rollOplog(t, db, 5000, func() bool {
		time.Sleep(4 * time.Second) // past the shortest probe
		c = oplogCheck(t, dsn)
		return !c.OK
	})
	time.Sleep(4 * time.Second)
	c = oplogCheck(t, dsn)
	t.Logf("after %d MB to one shard: ok=%v warning=%v %s", mb, c.OK, c.Warning, c.Detail)
	if c.OK || !c.Warning || !strings.Contains(c.Detail, "a shard's oplog has dropped changes from the last 24h: every shard's still has the last 3s") || c.Fix == "" {
		t.Fatalf("after one shard's oplog rolled over: %+v", c)
	}

	// Every shard's oplog reaches back past the longest probe.
	shardWindowProbes = []time.Duration{3 * time.Second}
	if c = oplogCheck(t, dsn); !c.OK || c.Warning || !strings.Contains(c.Detail, "every shard's oplog still has the last 3s of changes") {
		t.Fatalf("within every shard's window: %+v", c)
	}
}

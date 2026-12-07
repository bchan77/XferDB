package mongo

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TableSize reads a collection's documents from its metadata
// (estimatedDocumentCount) and its bytes from $collStats storageStats.size,
// the uncompressed size of its documents (#104). Through mongos $collStats
// gives one document per shard, which are summed. A size $collStats won't
// give (a view, a user without collStats) is -1, not an error.
func (s *Source) TableSize(ctx context.Context, table string) (adapters.TableSize, error) {
	coll := s.client.Database(s.database).Collection(s.collectionFor(table))
	n, err := coll.EstimatedDocumentCount(ctx)
	if err != nil {
		return adapters.TableSize{}, fmt.Errorf("table size(%s): %w", table, err)
	}
	size := adapters.TableSize{Rows: n, Bytes: -1}
	cur, err := coll.Aggregate(ctx, bson.A{bson.D{{Key: "$collStats", Value: bson.D{{Key: "storageStats", Value: bson.D{}}}}}})
	if err != nil {
		return size, nil
	}
	defer cur.Close(ctx)
	var total int64
	for cur.Next(ctx) {
		var doc struct {
			StorageStats struct {
				Size int64 `bson:"size"`
			} `bson:"storageStats"`
		}
		if cur.Decode(&doc) == nil {
			total += doc.StorageStats.Size
		}
	}
	if cur.Err() == nil && total > 0 {
		size.Bytes = total
	}
	return size, nil
}

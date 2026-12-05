package mongo

import (
	"context"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Inventory implements adapters.InventoryLister: the database's
// collections (named as their tables, TableName), each with its _id as
// primary key (time-series and GridFS collections too, though they aren't
// copied), views, and secondary indexes ("table.index"). It needs no
// schema plan.
func (s *Source) Inventory(ctx context.Context) (*adapters.Inventory, error) {
	db := s.client.Database(s.database)
	specs, err := db.ListCollectionSpecifications(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("mongo inventory: list collections: %w", err)
	}
	inv := &adapters.Inventory{}
	inv.Add(adapters.KindTable)
	inv.Add(adapters.KindView)
	inv.Add(adapters.KindPrimaryKey)
	inv.Add(adapters.KindIndex)
	for _, spec := range specs {
		if spec.Type == "view" {
			inv.Add(adapters.KindView, TableName(spec.Name))
			continue
		}
		// Time-series and GridFS collections aren't copied, but they are
		// the source's: the summary shows them missing on the target.
		if strings.HasPrefix(spec.Name, "system.") {
			continue
		}
		table := TableName(spec.Name)
		inv.Add(adapters.KindTable, table)
		inv.Add(adapters.KindPrimaryKey, table)
		indexes, err := db.Collection(spec.Name).Indexes().ListSpecifications(ctx)
		if err != nil {
			return nil, fmt.Errorf("mongo inventory: indexes of %s: %w", spec.Name, err)
		}
		for _, ix := range indexes {
			if ix.Name != "_id_" {
				inv.Add(adapters.KindIndex, table+"."+ix.Name)
			}
		}
	}
	inv.Sort()
	return inv, nil
}

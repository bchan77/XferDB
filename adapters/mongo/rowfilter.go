package mongo

import (
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Row filters (#106) on a MongoDB source: a table's condition is a query
// document in MongoDB Extended JSON, such as {"status": "active"} or
// {"created": {"$gte": {"$date": "2024-01-01T00:00:00Z"}}}. Every read of
// the collection's documents (counts, batches, streams, _id bounds) matches
// it as well as its own filter, so the copy, the counts and validation see
// the same documents.

// SetRowFilters implements adapters.RowFilterSource. A condition that isn't
// a query document is reported by the first read of its table (the engine
// counts every filtered table before it copies).
func (s *Source) SetRowFilters(f adapters.RowFilters) { s.filters = f }

// rowFilter returns table's condition as a query document, or nil.
func (s *Source) rowFilter(table string) (bson.D, error) {
	cond := s.filters.For(table)
	if cond == "" {
		return nil, nil
	}
	var d bson.D
	if err := bson.UnmarshalExtJSON([]byte(cond), false, &d); err != nil {
		return nil, fmt.Errorf("want a MongoDB query document such as {\"status\": \"active\"}: %w", err)
	}
	return d, nil
}

// where returns filter narrowed to the documents table's row filter
// matches.
func (s *Source) where(table string, filter bson.D) (bson.D, error) {
	cond, err := s.rowFilter(table)
	if err != nil || len(cond) == 0 {
		return filter, err
	}
	if len(filter) == 0 {
		return cond, nil
	}
	return bson.D{{Key: "$and", Value: bson.A{cond, filter}}}, nil
}

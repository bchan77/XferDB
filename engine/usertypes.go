package engine

import (
	"context"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// createUserTypes makes the user-defined types (domains, enums,
// composites, ranges) tables' columns use on a target that keeps the
// columns' types as written (#304, adapters/usertypes.go). Only when the
// adapters make the schema: pg_dump's pre-data makes them itself.
func (e *Engine) createUserTypes(ctx context.Context, tables []adapters.TableSchema) error {
	src, ok := e.source.(adapters.UserTypeSource)
	if !ok {
		return nil
	}
	tgt, ok := e.target.(adapters.UserTypeCreator)
	if !ok {
		return nil
	}
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.Name
	}
	types, err := src.UserTypes(ctx, names)
	if err != nil || len(types) == 0 {
		return err
	}
	return tgt.CreateUserTypes(ctx, types)
}

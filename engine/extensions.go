package engine

import (
	"context"
	"log/slog"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// createExtensions makes the source's extensions on a target that can
// (#311, adapters/extensions.go), before the types and tables that may use
// them. Only when the adapters make the schema: pg_dump's pre-data creates
// them itself. One the target can't create is logged, not fatal: a table
// or index that needs it fails with the server's own reason.
func (e *Engine) createExtensions(ctx context.Context) error {
	src, ok := e.source.(adapters.ExtensionSource)
	if !ok {
		return nil
	}
	tgt, ok := e.target.(adapters.ExtensionCreator)
	if !ok {
		return nil
	}
	exts, err := src.Extensions(ctx)
	if err != nil || len(exts) == 0 {
		return err
	}
	skipped, err := tgt.CreateExtensions(ctx, exts)
	for _, s := range skipped {
		slog.Warn("engine: extension not created on the target", "migration_id", e.migrationID, "extension", s)
	}
	return err
}

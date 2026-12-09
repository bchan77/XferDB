package engine

import (
	"context"
	"fmt"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Sequences named by column defaults (#301, adapters/sequences.go): made
// on the target before its tables when the adapters make the schema
// (pg_dump's pre-data makes them itself), and set to the source's value
// after an offline copy, whichever made them (pre-data leaves them at
// their start). A live migration's cutover sets every sequence the target
// has (adapters.SequenceSyncer).

// defaultSequences describes the sequences tables' defaults use, or
// returns nil when the source or target can't handle them.
func (e *Engine) defaultSequences(ctx context.Context, tables []adapters.TableSchema) ([]adapters.SequenceDef, error) {
	d, ok := e.source.(adapters.SequenceDescriber)
	if !ok {
		return nil, nil
	}
	refs := adapters.DefaultSequences(tables)
	if len(refs) == 0 {
		return nil, nil
	}
	return d.DescribeSequences(ctx, refs)
}

// createDefaultSequences makes the sequences tables' defaults use on a
// target that keeps those defaults (the postgres family).
func (e *Engine) createDefaultSequences(ctx context.Context, tables []adapters.TableSchema) error {
	c, ok := e.target.(adapters.SequenceCreator)
	if !ok {
		return nil
	}
	defs, err := e.defaultSequences(ctx, tables)
	if err != nil || len(defs) == 0 {
		return err
	}
	return c.CreateSequences(ctx, defs)
}

// syncDefaultSequences sets each sequence tables' defaults use, that the
// target has, to the source's last value, and returns how many it set.
func (e *Engine) syncDefaultSequences(ctx context.Context, tables []adapters.TableSchema) (int, error) {
	s, ok := e.target.(adapters.SequenceSyncer)
	if !ok {
		return 0, nil
	}
	defs, err := e.defaultSequences(ctx, tables)
	if err != nil {
		return 0, err
	}
	values := map[string]int64{}
	for _, d := range defs {
		if d.Last != nil {
			values[d.Name] = *d.Last
		}
	}
	if len(values) == 0 {
		return 0, nil
	}
	n, err := s.SetSequences(ctx, values)
	if err != nil {
		return n, fmt.Errorf("sequences: %w", err)
	}
	return n, nil
}

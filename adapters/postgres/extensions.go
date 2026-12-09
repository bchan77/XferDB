package postgres

import (
	"context"
	"fmt"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Extensions implements adapters.ExtensionSource (#311): the source's
// extensions but plpgsql, which every database has.
func (s *Source) Extensions(ctx context.Context) ([]adapters.Extension, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT e.extname, n.nspname
		FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
		WHERE e.extname <> 'plpgsql'
		ORDER BY e.oid`)
	if err != nil {
		return nil, fmt.Errorf("list extensions: %w", err)
	}
	defer rows.Close()
	var out []adapters.Extension
	for rows.Next() {
		var x adapters.Extension
		if err := rows.Scan(&x.Name, &x.Schema); err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

// CreateExtensions implements adapters.ExtensionCreator. An extension the
// target has, in any schema, is left as it is. CASCADE creates what one
// requires. Each is tried on its own, so one the server lacks doesn't stop
// the rest.
func (t *Target) CreateExtensions(ctx context.Context, exts []adapters.Extension) ([]string, error) {
	var skipped []string
	for _, x := range exts {
		var have bool
		if err := t.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = $1)`, x.Name).Scan(&have); err != nil {
			return skipped, fmt.Errorf("check extension %s: %w", x.Name, err)
		}
		if have {
			continue
		}
		if _, err := t.db.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS `+quote(x.Schema)); err != nil {
			skipped = append(skipped, fmt.Sprintf("%s (schema %s: %v)", x.Name, x.Schema, err))
			continue
		}
		if _, err := t.db.ExecContext(ctx, fmt.Sprintf(`CREATE EXTENSION IF NOT EXISTS %s WITH SCHEMA %s CASCADE`, quote(x.Name), quote(x.Schema))); err != nil {
			skipped = append(skipped, fmt.Sprintf("%s (%v)", x.Name, err))
		}
	}
	return skipped, nil
}

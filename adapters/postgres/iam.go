package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/adapters/iam"
)

// iamConfig is config made ready for a signed login: RDS refuses IAM logins
// without TLS, so an unset ssl_mode becomes require (not buildDSN's disable).
func iamConfig(config adapters.ConnectionConfig) adapters.ConnectionConfig {
	if iam.Enabled(config) && config.DSN == "" && config.SSLMode == "" {
		config.SSLMode = "require"
	}
	return config
}

// openDB opens config's database: with its password, or, for aws_iam, with
// a token signed for every new connection (tokens expire after 15 minutes,
// and a pool opens connections throughout a migration).
func openDB(ctx context.Context, config adapters.ConnectionConfig) (*sql.DB, error) {
	if !iam.Enabled(config) {
		return sql.Open("postgres", buildDSN(config))
	}
	c, err := newIAMConnector(ctx, config)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(c), nil
}

// iamConnector connects with a fresh token each time.
type iamConnector struct {
	base   pq.Config
	tokens *iam.TokenSource
}

func newIAMConnector(ctx context.Context, config adapters.ConnectionConfig) (*iamConnector, error) {
	base, err := pq.NewConfig(buildDSN(iamConfig(config)))
	if err != nil {
		return nil, fmt.Errorf("postgres config: %w", err)
	}
	port := int(base.Port)
	if port == 0 {
		port = DefaultPort(config.Type)
	}
	tokens, err := iam.Shared(ctx, config, base.Host, port, base.User)
	if err != nil {
		return nil, err
	}
	return &iamConnector{base: base, tokens: tokens}, nil
}

func (c *iamConnector) Connect(ctx context.Context) (driver.Conn, error) {
	tok, err := c.tokens.Token(ctx)
	if err != nil {
		return nil, err
	}
	cfg := c.base
	cfg.Password = tok
	pc, err := pq.NewConnectorConfig(cfg)
	if err != nil {
		return nil, err
	}
	conn, err := pc.Connect(ctx)
	if isAuthFailure(err) {
		return nil, iam.Refused(err)
	}
	return conn, err
}

// isAuthFailure is the server refusing the login (28000 invalid
// authorization, 28P01 invalid password: RDS's "PAM authentication failed").
func isAuthFailure(err error) bool {
	var pe *pq.Error
	if errors.As(err, &pe) {
		return pe.Code == "28000" || pe.Code == "28P01"
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code == "28000" || pg.Code == "28P01"
	}
	return false
}

func (c *iamConnector) Driver() driver.Driver { return &pq.Driver{} }

// replPassword is the password for a new replication connection: a fresh
// token for aws_iam, else "" to keep the DSN's.
func replPassword(ctx context.Context, config adapters.ConnectionConfig, host string, port int, user string) (string, error) {
	if !iam.Enabled(config) {
		return "", nil
	}
	tokens, err := iam.Shared(ctx, config, host, port, user)
	if err != nil {
		return "", err
	}
	return tokens.Token(ctx)
}

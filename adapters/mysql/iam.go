package mysql

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"net"
	"strconv"

	driver "github.com/go-sql-driver/mysql"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
	"gitea.homelab.local/nextdevops/XferDB/adapters/iam"
)

// openDB opens dsn (config's): with its password, or, for aws_iam, with a
// token signed for every new connection (tokens expire after 15 minutes, and
// a pool opens connections throughout a migration).
func openDB(ctx context.Context, config adapters.ConnectionConfig, dsn string) (*sql.DB, error) {
	if !iam.Enabled(config) {
		return sql.Open("mysql", dsn)
	}
	mc, err := iamDriverConfig(ctx, config, dsn)
	if err != nil {
		return nil, err
	}
	c, err := driver.NewConnector(mc)
	if err != nil {
		return nil, fmt.Errorf("mysql config: %w", err)
	}
	return sql.OpenDB(refusedHint{c}), nil
}

// refusedHint adds iam.RefusedHint to a login the server refuses (1045,
// access denied).
type refusedHint struct{ sqldriver.Connector }

func (c refusedHint) Connect(ctx context.Context) (sqldriver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	var me *driver.MySQLError
	if errors.As(err, &me) && me.Number == 1045 {
		return nil, iam.Refused(err)
	}
	return conn, err
}

// iamDriverConfig is dsn's driver config for an RDS IAM login. The token
// goes to the server as a cleartext password (mysql_clear_password), which
// RDS only accepts over TLS: without a tls parameter in the DSN the
// connection uses TLS without checking the certificate (RDS's CA isn't in
// the system's roots), or checks it when ssl_mode is verify-ca/verify-full.
func iamDriverConfig(ctx context.Context, config adapters.ConnectionConfig, dsn string) (*driver.Config, error) {
	mc, err := driver.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("mysql config: %w", err)
	}
	host, portText, err := net.SplitHostPort(mc.Addr)
	if err != nil {
		return nil, fmt.Errorf("aws_iam needs a TCP address, not %q: %w", mc.Addr, err)
	}
	port, _ := strconv.Atoi(portText)
	tokens, err := iam.Shared(ctx, config, host, port, mc.User)
	if err != nil {
		return nil, err
	}
	mc.AllowCleartextPasswords = true
	if mc.TLS == nil {
		switch config.SSLMode {
		case "verify-ca", "verify-full", "verify_identity", "verify_ca":
			mc.TLSConfig = "true"
		case "", "require", "required", "preferred", "prefer", "skip-verify":
			mc.TLSConfig = "skip-verify"
		default:
			return nil, fmt.Errorf("aws_iam needs TLS: ssl_mode %q isn't one (use require or verify-full)", config.SSLMode)
		}
	}
	err = mc.Apply(driver.BeforeConnect(func(ctx context.Context, c *driver.Config) error {
		tok, err := tokens.Token(ctx)
		if err != nil {
			return err
		}
		c.Passwd = tok
		return nil
	}))
	if err != nil {
		return nil, err
	}
	return mc, nil
}

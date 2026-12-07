// Package iam signs database logins with cloud credentials instead of a
// stored password (#107). AWS RDS and Aurora IAM authentication is the one
// method so far: the password is a token signed with the AWS credentials
// the process finds (environment, shared config/profile, web identity,
// ECS/EC2 instance roles), valid for 15 minutes. A token only needs to be
// valid when a connection is opened, so adapters ask for a fresh one for
// every new connection (Token) rather than once per migration.
package iam

import (
	"context"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/rds/auth"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// Auth methods (ConnectionConfig.AuthMethod).
const (
	MethodPassword = "password" // the default: ConnectionConfig.Password
	MethodAWS      = "aws_iam"  // AWS RDS/Aurora IAM database authentication
)

// Enabled reports whether cfg signs its logins rather than using a password.
func Enabled(cfg adapters.ConnectionConfig) bool {
	return cfg.AuthMethod != "" && cfg.AuthMethod != MethodPassword
}

// Check reports a config whose auth method is unknown or not offered for its
// database type.
func Check(cfg adapters.ConnectionConfig) error {
	switch cfg.AuthMethod {
	case "", MethodPassword:
		if cfg.AWSRegion != "" {
			return fmt.Errorf("aws_region is for auth_method %q", MethodAWS)
		}
		return nil
	case MethodAWS:
		switch cfg.Type {
		case "postgres", "postgresql", "mysql", "": // "": a DSN's type, checked when it connects
		default:
			return fmt.Errorf("auth_method %q is for postgres and mysql (RDS and Aurora), not %q", MethodAWS, cfg.Type)
		}
		if cfg.Password != "" {
			return fmt.Errorf("auth_method %q signs the login itself: leave the password out", MethodAWS)
		}
		return nil
	default:
		return fmt.Errorf("auth_method %q is not supported (%s, %s)", cfg.AuthMethod, MethodPassword, MethodAWS)
	}
}

// rdsHost is an RDS or Aurora endpoint, which names its region:
// mydb.abc123.us-east-1.rds.amazonaws.com (also .amazonaws.com.cn).
var rdsHost = regexp.MustCompile(`\.([a-z]{2}(?:-[a-z]+)+-\d+)\.rds\.amazonaws\.com(?:\.cn)?\.?$`)

// RegionOf returns the AWS region an RDS endpoint names, or "".
func RegionOf(host string) string {
	if m := rdsHost.FindStringSubmatch(host); m != nil {
		return m[1]
	}
	return ""
}

// TokenSource makes the login tokens for one database user.
type TokenSource struct {
	endpoint string // host:port
	region   string
	user     string
	creds    aws.CredentialsProvider
}

// loadAWS is how the AWS credentials are found; tests replace it.
var loadAWS = func(ctx context.Context, region string) (aws.Config, error) {
	var opts []func(*awsconfig.LoadOptions) error
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	return awsconfig.LoadDefaultConfig(ctx, opts...)
}

// New returns the token source for logging in as user to host:port, nil when
// cfg uses a password. The region is cfg.AWSRegion, else the one the RDS
// endpoint names, else the AWS config's (AWS_REGION, the profile's).
func New(ctx context.Context, cfg adapters.ConnectionConfig, host string, port int, user string) (*TokenSource, error) {
	if !Enabled(cfg) {
		return nil, nil
	}
	if err := Check(cfg); err != nil {
		return nil, err
	}
	if host == "" || port == 0 || user == "" {
		return nil, fmt.Errorf("aws_iam needs the database's host, port and user name")
	}
	region := cfg.AWSRegion
	if region == "" {
		region = RegionOf(host)
	}
	ac, err := loadAWS(ctx, region)
	if err != nil {
		return nil, fmt.Errorf("aws_iam: load AWS credentials: %w", err)
	}
	if region == "" {
		region = ac.Region
	}
	if region == "" {
		return nil, fmt.Errorf("aws_iam: no AWS region: set aws_region (or AWS_REGION) for host %s", host)
	}
	if ac.Credentials == nil {
		return nil, fmt.Errorf("aws_iam: no AWS credentials found")
	}
	return &TokenSource{
		endpoint: net.JoinHostPort(host, strconv.Itoa(port)),
		region:   region, user: user, creds: ac.Credentials,
	}, nil
}

// Region is the region tokens are signed for.
func (t *TokenSource) Region() string { return t.region }

// Token signs a login token, valid for 15 minutes.
func (t *TokenSource) Token(ctx context.Context) (string, error) {
	tok, err := auth.BuildAuthToken(ctx, t.endpoint, t.region, t.user, t.creds)
	if err != nil {
		return "", fmt.Errorf("aws_iam: sign the login token for %s on %s: %w", t.user, t.endpoint, err)
	}
	return tok, nil
}

// cache shares token sources across connections to the same database, so
// the AWS config is loaded (and the credentials fetched) once per process
// rather than for every adapter opened.
var cache sync.Map // key -> *TokenSource

// Shared is New, cached by auth method, region, endpoint and user.
func Shared(ctx context.Context, cfg adapters.ConnectionConfig, host string, port int, user string) (*TokenSource, error) {
	if !Enabled(cfg) {
		return nil, nil
	}
	key := fmt.Sprintf("%s|%s|%s|%d|%s", cfg.AuthMethod, cfg.AWSRegion, host, port, user)
	if ts, ok := cache.Load(key); ok {
		return ts.(*TokenSource), nil
	}
	ts, err := New(ctx, cfg, host, port, user)
	if err != nil {
		return nil, err
	}
	actual, _ := cache.LoadOrStore(key, ts)
	return actual.(*TokenSource), nil
}

// RefusedHint is appended to a login the database refused with a token:
// what RDS needs for an IAM login to succeed.
const RefusedHint = "aws_iam login refused: the AWS identity this server runs as needs rds-db:connect " +
	"on the database user (arn:aws:rds-db:<region>:<account>:dbuser:<DbiResourceId>/<user>), " +
	"the instance needs IAM database authentication turned on, and the user needs to be an IAM user " +
	"(PostgreSQL: GRANT rds_iam TO <user>; MySQL: CREATE USER <user> IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS')"

// Refused wraps err, a login the database refused, with RefusedHint.
func Refused(err error) error {
	return fmt.Errorf("%w — %s", err, RefusedHint)
}

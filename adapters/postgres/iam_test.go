package postgres

import (
	"context"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// fakeAWSEnv gives the AWS SDK static credentials and no config files.
func fakeAWSEnv(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", "/dev/null")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

// passwordServer asks every connection for a cleartext password, records
// it, and refuses the login.
func passwordServer(t *testing.T) (port int, passwords func() []string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	var mu sync.Mutex
	var got []string
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				be := pgproto3.NewBackend(c, c)
				msg, err := be.ReceiveStartupMessage()
				if _, ok := msg.(*pgproto3.SSLRequest); ok {
					c.Write([]byte("N"))
					msg, err = be.ReceiveStartupMessage()
				}
				if err != nil {
					return
				}
				if _, ok := msg.(*pgproto3.StartupMessage); !ok {
					return
				}
				be.Send(&pgproto3.AuthenticationCleartextPassword{})
				if be.Flush() != nil {
					return
				}
				be.SetAuthType(pgproto3.AuthTypeCleartextPassword)
				m, err := be.Receive()
				if err != nil {
					return
				}
				if pw, ok := m.(*pgproto3.PasswordMessage); ok {
					mu.Lock()
					got = append(got, pw.Password)
					mu.Unlock()
				}
				be.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28P01", Message: "PAM authentication failed"})
				be.Flush()
			}()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), got...)
	}
}

// TestIAMLogin checks that an aws_iam login sends a signed token, a new one
// for every connection the pool opens, on both lib/pq and replication
// (pgconn) connections, and that the stored password is never sent.
func TestIAMLogin(t *testing.T) {
	fakeAWSEnv(t)
	port, passwords := passwordServer(t)
	ctx := context.Background()
	for _, cfg := range []adapters.ConnectionConfig{
		{Type: "postgres", Host: "127.0.0.1", Port: port, Database: "app", Username: "iam_user", SSLMode: "disable", AuthMethod: "aws_iam", AWSRegion: "us-east-1"},
		{Type: "postgres", DSN: "postgres://iam_user@127.0.0.1:" + strconv.Itoa(port) + "/app?sslmode=disable", AuthMethod: "aws_iam", AWSRegion: "us-east-1"},
	} {
		before := len(passwords())
		db, err := openDB(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			if err := db.PingContext(ctx); err == nil || !strings.Contains(err.Error(), "PAM authentication failed") || !strings.Contains(err.Error(), "rds-db:connect") {
				t.Errorf("ping %d: %v", i, err)
			}
		}
		db.Close()
		s := &ChangeSource{cfg: cfg}
		if _, err := s.replConn(ctx); err == nil || !strings.Contains(err.Error(), "rds-db:connect") {
			t.Errorf("replication connection: %v", err)
		}
		got := passwords()[before:]
		if len(got) != 3 {
			t.Fatalf("%d logins, want 3 (two pool connections, one replication): %q", len(got), got)
		}
		for _, pw := range got {
			if !strings.HasPrefix(pw, "127.0.0.1:"+strconv.Itoa(port)+"?Action=connect&DBUser=iam_user&") ||
				!strings.Contains(pw, "X-Amz-Credential=AKIDEXAMPLE%2F") || !strings.Contains(pw, "%2Fus-east-1%2Frds-db%2Faws4_request") {
				t.Errorf("password %q isn't an RDS token for iam_user", pw)
			}
		}
	}
}

func TestIAMConfigTLS(t *testing.T) {
	cfg := adapters.ConnectionConfig{Type: "postgres", Host: "h", Username: "u", AuthMethod: "aws_iam"}
	if !strings.Contains(buildDSN(iamConfig(cfg)), "sslmode='require'") {
		t.Errorf("aws_iam without ssl_mode: %s, want sslmode require", buildDSN(iamConfig(cfg)))
	}
	cfg.SSLMode = "verify-full"
	if !strings.Contains(buildDSN(iamConfig(cfg)), "sslmode='verify-full'") {
		t.Errorf("aws_iam keeps a set ssl_mode: %s", buildDSN(iamConfig(cfg)))
	}
	if strings.Contains(buildDSN(iamConfig(adapters.ConnectionConfig{Type: "postgres", Host: "h"})), "require") {
		t.Error("a password login keeps sslmode disable")
	}
}

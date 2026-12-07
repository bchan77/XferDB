package mysql

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

func TestIAMDriverConfig(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_CONFIG_FILE", "/dev/null")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	ctx := context.Background()
	cfg := adapters.ConnectionConfig{Type: "mysql", Host: "mydb.abc.us-east-1.rds.amazonaws.com", Database: "app", Username: "iam_user", AuthMethod: "aws_iam"}
	for _, c := range []struct {
		sslMode, dsnTLS string
		insecure        bool
		err             string
	}{
		{"", "", true, ""},
		{"require", "", true, ""},
		{"verify-full", "", false, ""},
		{"disable", "", false, "aws_iam needs TLS"},
		{"disable", "&tls=true", false, ""}, // the DSN's own tls parameter wins
	} {
		cfg.SSLMode = c.sslMode
		mc, err := iamDriverConfig(ctx, cfg, targetDSN(buildDSN(cfg))+c.dsnTLS)
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("ssl_mode %q: %v, want %q", c.sslMode, err, c.err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("ssl_mode %q: %v", c.sslMode, err)
		}
		if !mc.AllowCleartextPasswords {
			t.Errorf("ssl_mode %q: cleartext passwords not allowed (RDS's mysql_clear_password)", c.sslMode)
		}
		if mc.Passwd != "" {
			t.Errorf("a password is set before connecting: %q", mc.Passwd)
		}
		insecure := mc.TLSConfig == "skip-verify" || (mc.TLS != nil && mc.TLS.InsecureSkipVerify)
		if mc.TLSConfig == "" && mc.TLS == nil || insecure != c.insecure {
			t.Errorf("ssl_mode %q%s: TLS %q (insecure %v), want insecure %v", c.sslMode, c.dsnTLS, mc.TLSConfig, insecure, c.insecure)
		}
	}
	if _, err := iamDriverConfig(ctx, cfg, "iam_user@unix(/tmp/mysql.sock)/app"); err == nil {
		t.Error("a unix socket address: no error")
	}
}

// clearPasswordServer speaks enough of the MySQL handshake to stand in for
// RDS: it offers TLS and mysql_clear_password, records the password each
// login sends (only over TLS), and refuses it with 1045.
func clearPasswordServer(t *testing.T) (port int, passwords func() []string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	cert := selfSigned(t)
	var mu sync.Mutex
	var got []string
	readPacket := func(r io.Reader) ([]byte, byte, error) {
		var h [4]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			return nil, 0, err
		}
		b := make([]byte, int(h[0])|int(h[1])<<8|int(h[2])<<16)
		_, err := io.ReadFull(r, b)
		return b, h[3], err
	}
	writePacket := func(w io.Writer, seq byte, b []byte) {
		w.Write(append([]byte{byte(len(b)), byte(len(b) >> 8), byte(len(b) >> 16), seq}, b...))
	}
	var caps uint32 = 0x1 | 0x8 | 0x200 | 0x800 | 0x2000 | 0x8000 | 0x80000 | 0x200000 // long password, with DB, protocol 41, SSL, transactions, secure conn, plugin auth, lenenc auth data
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				hs := []byte{10}
				hs = append(hs, "8.0.39-fake\x00"...)
				hs = append(hs, 1, 0, 0, 0)
				hs = append(hs, "abcdefgh"...)
				hs = append(hs, 0, byte(caps), byte(caps>>8), 0x21, 2, 0, byte(caps>>16), byte(caps>>24), 21)
				hs = append(hs, make([]byte, 10)...)
				hs = append(hs, "ijklmnopqrst\x00"...)
				hs = append(hs, "mysql_clear_password\x00"...)
				writePacket(c, 0, hs)
				var conn io.ReadWriter = c
				b, seq, err := readPacket(conn)
				if err != nil || len(b) < 32 {
					return
				}
				if len(b) == 32 { // SSLRequest
					tc := tls.Server(c, &tls.Config{Certificates: []tls.Certificate{cert}})
					if tc.Handshake() != nil {
						return
					}
					conn = tc
					if b, seq, err = readPacket(conn); err != nil {
						return
					}
				}
				_, isTLS := conn.(*tls.Conn)
				rest := b[32:]
				user, rest, _ := bytes.Cut(rest, []byte{0})
				n, rest := int(rest[0]), rest[1:]
				switch n {
				case 0xfc:
					n, rest = int(rest[0])|int(rest[1])<<8, rest[2:]
				case 0xfd:
					n, rest = int(rest[0])|int(rest[1])<<8|int(rest[2])<<16, rest[3:]
				}
				pw := strings.TrimSuffix(string(rest[:n]), "\x00")
				if isTLS && string(user) == "iam_user" {
					mu.Lock()
					got = append(got, pw)
					mu.Unlock()
				}
				msg := "Access denied for user 'iam_user'@'10.0.0.1' (using password: YES)"
				writePacket(conn, seq+1, append([]byte{0xff, 0x15, 0x04, '#', '2', '8', '0', '0', '0'}, msg...))
			}()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), got...)
	}
}

func selfSigned(t *testing.T) tls.Certificate {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fake-rds"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// TestIAMLogin checks that an aws_iam login sends a signed token as a
// cleartext password over TLS, a new one for every connection the pool
// opens, and explains a refused login.
func TestIAMLogin(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_CONFIG_FILE", "/dev/null")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	port, passwords := clearPasswordServer(t)
	ctx := context.Background()
	cfg := adapters.ConnectionConfig{Type: "mysql", Host: "127.0.0.1", Port: port, Database: "app", Username: "iam_user", AuthMethod: "aws_iam", AWSRegion: "us-east-1"}
	db, err := openDB(ctx, cfg, targetDSN(buildDSN(cfg)))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < 2; i++ {
		if err := db.PingContext(ctx); err == nil || !strings.Contains(err.Error(), "Access denied") || !strings.Contains(err.Error(), "rds-db:connect") {
			t.Errorf("ping %d: %v", i, err)
		}
	}
	got := passwords()
	if len(got) != 2 {
		t.Fatalf("%d logins over TLS, want 2: %q", len(got), got)
	}
	for _, pw := range got {
		if !strings.HasPrefix(pw, "127.0.0.1:"+strconv.Itoa(port)+"?Action=connect&DBUser=iam_user&") || !strings.Contains(pw, "%2Fus-east-1%2Frds-db%2Faws4_request") {
			t.Errorf("password %q isn't an RDS token for iam_user", pw)
		}
	}
}

package iam

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

func TestRegionOf(t *testing.T) {
	for host, want := range map[string]string{
		"mydb.abc123xyz.us-east-1.rds.amazonaws.com":            "us-east-1",
		"cluster.cluster-ro-abc.eu-central-1.rds.amazonaws.com": "eu-central-1",
		"mydb.abc.cn-north-1.rds.amazonaws.com.cn":              "cn-north-1",
		"mydb.abc.us-gov-west-1.rds.amazonaws.com":              "us-gov-west-1",
		"db.example.com": "",
		"10.0.0.5":       "",
		"mydb.abc.us-east-1.rds.amazonaws.com.attacker.example": "",
	} {
		if got := RegionOf(host); got != want {
			t.Errorf("RegionOf(%q) = %q, want %q", host, got, want)
		}
	}
}

func TestCheck(t *testing.T) {
	for _, c := range []struct {
		cfg adapters.ConnectionConfig
		err string
	}{
		{adapters.ConnectionConfig{Type: "postgres"}, ""},
		{adapters.ConnectionConfig{Type: "postgres", AuthMethod: "password", Password: "x"}, ""},
		{adapters.ConnectionConfig{Type: "postgres", AuthMethod: "aws_iam"}, ""},
		{adapters.ConnectionConfig{Type: "mysql", AuthMethod: "aws_iam", AWSRegion: "us-east-1"}, ""},
		{adapters.ConnectionConfig{AuthMethod: "aws_iam", DSN: "postgres://u@h/db"}, ""},
		{adapters.ConnectionConfig{Type: "mongodb", AuthMethod: "aws_iam"}, "is for postgres and mysql"},
		{adapters.ConnectionConfig{Type: "yugabyte", AuthMethod: "aws_iam"}, "is for postgres and mysql"},
		{adapters.ConnectionConfig{Type: "postgres", AuthMethod: "aws_iam", Password: "pw"}, "leave the password out"},
		{adapters.ConnectionConfig{Type: "postgres", AuthMethod: "gcp_iam"}, "not supported"},
		{adapters.ConnectionConfig{Type: "postgres", AWSRegion: "us-east-1"}, "aws_region is for"},
	} {
		err := Check(c.cfg)
		if c.err == "" && err != nil || c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)) {
			t.Errorf("Check(%+v) = %v, want %q", c.cfg, err, c.err)
		}
	}
}

func fakeAWS(t *testing.T, region string) *int {
	t.Helper()
	loads := 0
	old := loadAWS
	loadAWS = func(ctx context.Context, r string) (aws.Config, error) {
		loads++
		if r == "" {
			r = region
		}
		return aws.Config{Region: r, Credentials: credentials.NewStaticCredentialsProvider("AKIDEXAMPLE", "secret", "")}, nil
	}
	t.Cleanup(func() { loadAWS = old })
	return &loads
}

func TestToken(t *testing.T) {
	fakeAWS(t, "")
	cfg := adapters.ConnectionConfig{Type: "postgres", AuthMethod: MethodAWS}
	ts, err := New(context.Background(), cfg, "mydb.abc.eu-west-2.rds.amazonaws.com", 5432, "iam_user")
	if err != nil {
		t.Fatal(err)
	}
	if ts.Region() != "eu-west-2" {
		t.Errorf("region %q, want the endpoint's eu-west-2", ts.Region())
	}
	tok, err := ts.Token(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	host, query, ok := strings.Cut(strings.Replace(tok, "/?", "?", 1), "?")
	if !ok || host != "mydb.abc.eu-west-2.rds.amazonaws.com:5432" {
		t.Fatalf("token %q: want host:port?query", tok)
	}
	q, err := url.ParseQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"Action": "connect", "DBUser": "iam_user", "X-Amz-Expires": "900", "X-Amz-Algorithm": "AWS4-HMAC-SHA256"} {
		if q.Get(k) != want {
			t.Errorf("%s = %q, want %q", k, q.Get(k), want)
		}
	}
	if c := q.Get("X-Amz-Credential"); !strings.HasPrefix(c, "AKIDEXAMPLE/") || !strings.HasSuffix(c, "/eu-west-2/rds-db/aws4_request") {
		t.Errorf("X-Amz-Credential %q", c)
	}
	if q.Get("X-Amz-Signature") == "" {
		t.Error("no signature")
	}
}

func TestNewRegion(t *testing.T) {
	ctx := context.Background()
	cfg := adapters.ConnectionConfig{Type: "mysql", AuthMethod: MethodAWS}
	fakeAWS(t, "")
	if _, err := New(ctx, cfg, "10.0.0.5", 3306, "u"); err == nil || !strings.Contains(err.Error(), "no AWS region") {
		t.Errorf("no region anywhere: %v", err)
	}
	cfg.AWSRegion = "ap-south-1"
	ts, err := New(ctx, cfg, "mydb.abc.us-east-1.rds.amazonaws.com", 3306, "u")
	if err != nil || ts.Region() != "ap-south-1" {
		t.Errorf("aws_region wins over the endpoint's: %v %v", ts, err)
	}
	fakeAWS(t, "us-west-2")
	cfg.AWSRegion = ""
	if ts, err := New(ctx, cfg, "10.0.0.5", 3306, "u"); err != nil || ts.Region() != "us-west-2" {
		t.Errorf("AWS config's region: %v %v", ts, err)
	}
	if ts, err := New(ctx, adapters.ConnectionConfig{Type: "mysql"}, "h", 1, "u"); ts != nil || err != nil {
		t.Errorf("password login: %v %v", ts, err)
	}
}

func TestShared(t *testing.T) {
	loads := fakeAWS(t, "us-east-1")
	ctx := context.Background()
	cfg := adapters.ConnectionConfig{Type: "postgres", AuthMethod: MethodAWS}
	a, _ := Shared(ctx, cfg, "shared-test-host", 5432, "u")
	b, _ := Shared(ctx, cfg, "shared-test-host", 5432, "u")
	c, _ := Shared(ctx, cfg, "shared-test-host", 5432, "other")
	if a != b || a == c || *loads != 2 {
		t.Errorf("cache: a==b %v, a==c %v, loads %d (want 2)", a == b, a == c, *loads)
	}
}

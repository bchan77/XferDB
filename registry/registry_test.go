package registry

import (
	"strings"
	"testing"
)

func TestParseConnectionString_MongoDB(t *testing.T) {
	tests := []struct {
		name        string
		dsn         string
		wantType    string
		wantDB      string
		wantDSN     string // full URI must be preserved verbatim
	}{
		{
			name:     "standard mongodb URI",
			dsn:      "mongodb://user:pass@host:27017/mydb",
			wantType: "mongodb",
			wantDB:   "mydb",
			wantDSN:  "mongodb://user:pass@host:27017/mydb",
		},
		{
			name:     "mongodb with replica set and authSource",
			dsn:      "mongodb://user:pass@h1:27017,h2:27017/mydb?replicaSet=rs0&authSource=admin",
			wantType: "mongodb",
			wantDB:   "mydb",
			wantDSN:  "mongodb://user:pass@h1:27017,h2:27017/mydb?replicaSet=rs0&authSource=admin",
		},
		{
			name:     "mongodb+srv (Atlas / DNS SRV)",
			dsn:      "mongodb+srv://user:pass@cluster.example.net/mydb?retryWrites=true&w=majority",
			wantType: "mongodb",
			wantDB:   "mydb",
			wantDSN:  "mongodb+srv://user:pass@cluster.example.net/mydb?retryWrites=true&w=majority",
		},
		{
			name:     "mongodb without database",
			dsn:      "mongodb://host:27017",
			wantType: "mongodb",
			wantDB:   "",
			wantDSN:  "mongodb://host:27017",
		},
		{
			name:     "mongodb with tls option",
			dsn:      "mongodb://host:27017/mydb?tls=true",
			wantType: "mongodb",
			wantDB:   "mydb",
			wantDSN:  "mongodb://host:27017/mydb?tls=true",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := ParseConnectionString(tt.dsn)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if cfg.Type != tt.wantType {
				t.Errorf("Type = %q, want %q", cfg.Type, tt.wantType)
			}
			if cfg.Database != tt.wantDB {
				t.Errorf("Database = %q, want %q", cfg.Database, tt.wantDB)
			}
			if cfg.DSN != tt.wantDSN {
				t.Errorf("DSN = %q, want %q (URI must be preserved verbatim)", cfg.DSN, tt.wantDSN)
			}
			// Individual fields must NOT be populated for MongoDB — the driver
			// takes the full URI; decomposing it would silently drop options.
			if cfg.Host != "" {
				t.Errorf("Host = %q, want empty (MongoDB URIs are not decomposed)", cfg.Host)
			}
			if cfg.Username != "" {
				t.Errorf("Username = %q, want empty (credentials stay in DSN)", cfg.Username)
			}
			if cfg.Password != "" {
				t.Errorf("Password = %q, want empty (credentials stay in DSN)", cfg.Password)
			}
		})
	}
}

func TestParseConnectionString_ExistingAdaptersUnchanged(t *testing.T) {
	tests := []struct {
		name     string
		dsn      string
		wantType string
		wantHost string
		wantDB   string
	}{
		{
			name:     "postgres",
			dsn:      "postgres://user:pass@localhost:5432/mydb?sslmode=require",
			wantType: "postgres",
			wantHost: "localhost",
			wantDB:   "mydb",
		},
		{
			name:     "mysql",
			dsn:      "mysql://user:pass@localhost:3306/mydb",
			wantType: "mysql",
			wantHost: "localhost",
			wantDB:   "mydb",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := ParseConnectionString(tt.dsn)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if cfg.Type != tt.wantType {
				t.Errorf("Type = %q, want %q", cfg.Type, tt.wantType)
			}
			if cfg.Host != tt.wantHost {
				t.Errorf("Host = %q, want %q", cfg.Host, tt.wantHost)
			}
			if cfg.Database != tt.wantDB {
				t.Errorf("Database = %q, want %q", cfg.Database, tt.wantDB)
			}
		})
	}
}

func TestParseConnectionString_UnknownScheme(t *testing.T) {
	_, err := ParseConnectionString("cassandra://host:9042/keyspace")
	if err == nil {
		t.Error("expected error for unknown scheme, got nil")
	}
}

// yugabyte is a type of its own, source and target, live migration
// streams from (#158).
func TestYugabyteType(t *testing.T) {
	cfg, err := ParseConnectionString("yugabyte://u:p@h:5433/db?sslmode=require")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Type != "yugabyte" || cfg.Host != "h" || cfg.Port != 5433 || cfg.Database != "db" || cfg.SSLMode != "require" {
		t.Fatalf("parsed %+v", cfg)
	}
	if got := InferTypeFromDSN("yugabyte://u@h/db"); got != "yugabyte" {
		t.Fatalf("InferTypeFromDSN = %q", got)
	}
	if _, err := NewTarget("yugabyte"); err != nil {
		t.Fatal(err)
	}
	if !SupportsLive("yugabyte") {
		t.Fatal("live from yugabyte should be supported")
	}
}

// #258: postgresql:// and the sqlite3 type name are aliases, and the list of
// supported types reads the same every time.
func TestPostgresqlSchemeAndTypeAliases(t *testing.T) {
	cfg, err := ParseConnectionString("postgresql://u:p@db:5432/app?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Type != "postgres" || cfg.Host != "db" || cfg.Port != 5432 || cfg.Database != "app" || cfg.SSLMode != "disable" {
		t.Fatalf("cfg = %+v", cfg)
	}
	if got := InferTypeFromDSN("PostgreSQL://u@db/app"); got != "postgres" {
		t.Errorf("InferTypeFromDSN = %q", got)
	}
	if cfg, err := ParseConnectionString("sqlite3:///tmp/x.db"); err != nil || cfg.Type != "sqlite" || cfg.DSN != "/tmp/x.db" {
		t.Errorf("sqlite3: cfg = %+v, err = %v", cfg, err)
	}
	for _, typ := range []string{"postgresql", "sqlite3", "Postgres"} {
		if _, err := NewSource(typ); err != nil {
			t.Errorf("NewSource(%q): %v", typ, err)
		}
		if _, err := NewTarget(typ); err != nil {
			t.Errorf("NewTarget(%q): %v", typ, err)
		}
	}
}

func TestUnsupportedErrorsListTypesInOrder(t *testing.T) {
	want := "mariadb, mongodb, mysql, oracle, postgres, sqlite, yugabyte"
	for i := 0; i < 20; i++ {
		_, err := NewSource("nope")
		if err == nil || !strings.Contains(err.Error(), "(supported: "+want+")") {
			t.Fatalf("err = %v", err)
		}
	}
	_, err := ParseConnectionString("postgress://u@db/app")
	if err == nil || !strings.Contains(err.Error(), `unknown scheme "postgress"`) || !strings.Contains(err.Error(), want) {
		t.Fatalf("err = %v", err)
	}
}

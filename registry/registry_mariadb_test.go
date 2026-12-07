package registry

import "testing"

// MariaDB is the mysql adapter under its own type (#100).
func TestMariaDBRegistered(t *testing.T) {
	cfg, err := ParseConnectionString("mariadb://u:p@db.example:3307/src")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Type != "mariadb" || cfg.Host != "db.example" || cfg.Port != 3307 || cfg.Database != "src" || cfg.Username != "u" {
		t.Fatalf("parsed %+v", cfg)
	}
	if got := InferTypeFromDSN("mariadb://u:p@h/db"); got != "mariadb" {
		t.Errorf("InferTypeFromDSN = %q", got)
	}
	if _, err := NewSource("mariadb"); err != nil {
		t.Errorf("NewSource: %v", err)
	}
	if _, err := NewTarget("mariadb"); err != nil {
		t.Errorf("NewTarget: %v", err)
	}
}

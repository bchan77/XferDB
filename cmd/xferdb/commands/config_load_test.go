package commands

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// #260: a config file that exists but can't be loaded fails migrate and
// project create (both before any call to the server), instead of being
// dropped with its settings. No config file at all is still fine.
func TestBrokenConfigFailsCommandsThatReadIt(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("HOME", dir)
	t.Setenv("XFERDB_CONFIG", "")
	t.Setenv("PROD_PASSWORD", "")
	os.Unsetenv("PROD_PASSWORD")
	old := ConfigPath
	t.Cleanup(func() { ConfigPath = old })

	ConfigPath = ""
	if loader, err := loadSettings(); err != nil || loader.Path() != "" {
		t.Fatalf("no config file: loader %v, err %v", loader, err)
	}

	bad := filepath.Join(dir, "bad.yaml")
	yaml := "defaults:\n  tables: [t1]\nprojects:\n  - name: prod\n    source:\n      dsn: postgres://app:${PROD_PASSWORD}@prod-db:5432/app\n    target:\n      dsn: postgres://app@reporting:5432/app\n"
	if err := os.WriteFile(bad, []byte(yaml), 0o644); err != nil {
		t.Fatal(err)
	}
	ConfigPath = bad
	for name, run := range map[string]func() error{
		"migrate": func() error { return migrateCmd.RunE(migrateCmd, nil) },
		"project create": func() error {
			f := projectCreateCmd.Flags()
			for flag, v := range map[string]string{"name": "a", "source": "postgres://u@h/src", "target": "postgres://u@h/tgt"} {
				if err := f.Set(flag, v); err != nil {
					t.Fatal(err)
				}
			}
			return projectCreateCmd.RunE(projectCreateCmd, nil)
		},
	} {
		err := run()
		if err == nil || !strings.Contains(err.Error(), "PROD_PASSWORD") || !strings.Contains(err.Error(), bad) {
			t.Errorf("%s with %s: err = %v, want the file and the unset variable named", name, bad, err)
		}
	}

	ConfigPath = filepath.Join(dir, "typo.yaml")
	if _, err := loadSettings(); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Errorf("--config naming a missing file: err = %v", err)
	}
}

package commands

import "testing"

// Every command is registered once, so --help lists it once (#247).
func TestCommandsRegisteredOnce(t *testing.T) {
	seen := map[string]int{}
	for _, c := range RootCmd.Commands() {
		seen[c.Name()]++
	}
	for name, n := range seen {
		if n != 1 {
			t.Errorf("%q registered %d times", name, n)
		}
	}
	if seen["config"] != 1 {
		t.Errorf("config registered %d times", seen["config"])
	}
}

// main prints the error Execute returns, so cobra mustn't print it too
// (#247).
func TestRootSilencesErrors(t *testing.T) {
	if !RootCmd.SilenceErrors {
		t.Fatal("RootCmd.SilenceErrors is off: errors are printed twice")
	}
}

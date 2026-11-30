package engine

import (
	"strings"
	"testing"

	"gitea.homelab.local/nextdevops/XferDB/adapters"
)

// TestLargestFirst covers #203: table workers took tables in the order the
// source listed them, so with fewer workers than tables the largest could
// start last and run alone. They now take them by row count, largest first,
// with tables of unknown count after the rest in source order.
func TestLargestFirst(t *testing.T) {
	var tables []adapters.TableSchema
	for _, n := range []string{"metrics", "products", "unknown_a", "sessions", "events", "unknown_b", "empty"} {
		tables = append(tables, adapters.TableSchema{Name: n})
	}
	counts := map[string]int64{
		"metrics":  1_000,
		"products": 250_000,
		"sessions": 250_000, // ties keep source order
		"events":   5_000_000,
		"empty":    0,
	}
	got := largestFirst(tables, counts)
	var names []string
	for _, tb := range got {
		names = append(names, tb.Name)
	}
	want := "events products sessions metrics empty unknown_a unknown_b"
	if strings.Join(names, " ") != want {
		t.Errorf("order = %s, want %s", strings.Join(names, " "), want)
	}
	if tables[0].Name != "metrics" {
		t.Errorf("largestFirst reordered its input: first is %s", tables[0].Name)
	}
}

package commands

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// TestPrintSummaryAfterRun_Waits: the CLI waits for the object comparison
// only while the server says one is coming, or doesn't say (#285).
func TestPrintSummaryAfterRun_Waits(t *testing.T) {
	waits, poll := summaryWaits, summaryPoll
	summaryWaits, summaryPoll = 5, time.Millisecond
	t.Cleanup(func() { summaryWaits, summaryPoll = waits, poll })
	f, tr := false, true
	for _, tc := range []struct {
		name    string
		pending *bool
		want    int32
	}{
		{"none coming", &f, 1},
		{"coming", &tr, 5},
		{"older server", nil, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gets atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gets.Add(1)
				body := map[string]any{"migration_id": "m1", "status": "failed"}
				if tc.pending != nil {
					body["objects_pending"] = *tc.pending
				}
				json.NewEncoder(w).Encode(body)
			}))
			defer ts.Close()
			ServerAddr = ts.URL
			printSummaryAfterRun("m1")
			if got := gets.Load(); got != tc.want {
				t.Errorf("summary read %d times, want %d", got, tc.want)
			}
		})
	}
}

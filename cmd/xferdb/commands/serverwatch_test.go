package commands

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// shortPolls makes the poll loops and their dead-server limit fast.
func shortPolls(t *testing.T) {
	t.Helper()
	after, interval := deadServerAfter, statsPollInterval
	deadServerAfter, statsPollInterval = 50*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { deadServerAfter, statsPollInterval = after, interval })
}

func TestServerWatch_GivesUpOnlyAfterTheLimit(t *testing.T) {
	shortPolls(t)
	var w serverWatch
	if err := w.failed(errTest); err != nil {
		t.Fatalf("gave up on the first failure: %v", err)
	}
	time.Sleep(60 * time.Millisecond)
	w.ok() // an answer resets it
	if err := w.failed(errTest); err != nil {
		t.Fatalf("an answer in between didn't reset the watch: %v", err)
	}
	time.Sleep(60 * time.Millisecond)
	if err := w.failed(errTest); err == nil || !strings.Contains(err.Error(), "hasn't answered") {
		t.Fatalf("err = %v, want a dead-server error", err)
	}
}

var errTest = errors.New("connection refused")

// A server that died: pollStats used to print "stats fetch failed" forever.
func TestPollStats_ExitsWhenTheServerIsGone(t *testing.T) {
	shortPolls(t)
	ts := httptest.NewServer(http.NotFoundHandler())
	ServerAddr = ts.URL
	ts.Close() // nothing listens there now: connection refused

	done := make(chan error, 1)
	go func() { done <- pollStats("m1") }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "xferdb resume") {
			t.Fatalf("err = %v, want a dead-server error pointing at resume", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pollStats still polling a server that is gone")
	}
}

// A restarted server has no stats for the migration it was running (404)
// and has marked it failed: pollStats used to poll the 404 forever.
func TestPollStats_RestartedServerReportsTheEnd(t *testing.T) {
	shortPolls(t)
	for _, tc := range []struct {
		status string
		want   string // "" for no error
	}{
		{"failed", "migration m1 failed (interrupted by server restart)"},
		{"cancelled", "migration m1 cancelled"},
		{"completed", ""},
	} {
		t.Run(tc.status, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/migrations/m1/stats":
					http.Error(w, `{"error":"no stats collector for migration"}`, http.StatusNotFound)
				case "/api/v1/migrations/m1":
					json.NewEncoder(w).Encode(map[string]string{"status": tc.status, "error": "interrupted by server restart"})
				default:
					http.NotFound(w, r)
				}
			}))
			defer ts.Close()
			ServerAddr = ts.URL
			err := pollStats("m1")
			if tc.want == "" {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

// Still running, just without stats yet (a 404 just after it starts): keep
// polling until the stats appear.
func TestPollStats_RidesOutAShortGap(t *testing.T) {
	shortPolls(t)
	deadServerAfter = 2 * time.Second
	calls := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/migrations/m1/stats":
			calls++
			if calls < 3 {
				http.NotFound(w, r)
				return
			}
			json.NewEncoder(w).Encode(map[string]string{"Phase": "complete"})
		case "/api/v1/migrations/m1":
			json.NewEncoder(w).Encode(map[string]string{"status": "in_progress"})
		}
	}))
	defer ts.Close()
	ServerAddr = ts.URL
	if err := pollStats("m1"); err != nil {
		t.Fatalf("err = %v", err)
	}
}

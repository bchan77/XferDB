package commands

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/stats"
)

// fakeResumeServer answers what `xferdb resume` of a failed migration calls:
// the migration already has validation "old" (per_table mode, before it
// failed); after the resume, "new" appears only on the third listing, as
// the server starts it a moment after the copy completes.
type fakeResumeServer struct {
	t          *testing.T
	validation string // the run's mode in the resume response
	result     string // "new"'s table result
	mu         sync.Mutex
	resumed    bool
	listings   int
	patchBody  map[string]any
	fetchedNew bool
}

func (f *fakeResumeServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/migrations/m1/validations":
		ids := []string{"old"}
		if f.resumed {
			f.listings++
			if f.listings >= 3 {
				ids = []string{"new", "old"}
			}
		}
		out := []map[string]string{}
		for _, id := range ids {
			out = append(out, map[string]string{"id": id})
		}
		json.NewEncoder(w).Encode(out)
	case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/migrations/m1":
		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &f.patchBody)
		f.resumed = true
		w.WriteHeader(http.StatusAccepted)
		json.NewEncoder(w).Encode(map[string]string{"id": "m1", "status": "pending", "validation": f.validation})
	case r.URL.Path == "/api/v1/migrations/m1/stats":
		json.NewEncoder(w).Encode(stats.StatsSnapshot{Phase: "complete"})
	case r.URL.Path == "/api/v1/validations/new":
		f.fetchedNew = true
		json.NewEncoder(w).Encode(map[string]any{"id": "new", "level": "L2", "status": "completed",
			"tables": []map[string]any{{"table_name": "orders", "result": f.result}}})
	case r.URL.Path == "/api/v1/validations/old":
		f.t.Errorf("followed the validation from before the resume")
		http.NotFound(w, r)
	default:
		http.NotFound(w, r) // the summary: printed as unavailable
	}
}

func runResumeEnded(t *testing.T, f *fakeResumeServer) error {
	t.Helper()
	f.t = t
	ts := httptest.NewServer(f)
	defer ts.Close()
	ServerAddr = ts.URL
	interval := validationPollInterval
	validationPollInterval = 10 * time.Millisecond
	defer func() { validationPollInterval = interval }()
	if err := resumeCmd.Flags().Set("table-workers", "3"); err != nil {
		t.Fatal(err)
	}
	return resumeEnded(resumeCmd, "m1", "failed")
}

func TestResumeEnded_WaitsForTheNewValidation(t *testing.T) {
	f := &fakeResumeServer{validation: "after", result: "pass"}
	if err := runResumeEnded(t, f); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if !f.fetchedNew {
		t.Error("returned without following the validation the resumed run started")
	}
	if f.patchBody["action"] != "resume" || f.patchBody["table_workers"] != float64(3) {
		t.Errorf("PATCH body = %v", f.patchBody)
	}
}

func TestResumeEnded_FailsWhenValidationFails(t *testing.T) {
	err := runResumeEnded(t, &fakeResumeServer{validation: "after", result: "fail"})
	if err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Fatalf("err = %v, want a validation failure", err)
	}
}

func TestResumeEnded_ValidationOffDoesNotWait(t *testing.T) {
	f := &fakeResumeServer{validation: "off", result: "fail"}
	if err := runResumeEnded(t, f); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if f.fetchedNew {
		t.Error("followed a validation with validation off")
	}
}

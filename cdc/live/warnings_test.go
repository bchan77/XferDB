package live

import (
	"strings"
	"testing"
	"time"

	"gitea.homelab.local/nextdevops/XferDB/cdc"
)

func TestWarnings(t *testing.T) {
	gib := int64(1 << 30)
	free := 100 * gib
	queueDiskFree = func(string) (int64, int64, bool) { return free, 500 * gib, true }
	defer func() { queueDiskFree = diskFree }()
	safe := func(n int64) *int64 { return &n }
	secs := func(s float64) *float64 { return &s }
	oplog := func(window, left float64) *cdc.Retention {
		return &cdc.Retention{State: "oplog from x", WindowSeconds: secs(window), LeftSeconds: secs(left)}
	}
	running := &cdc.CaptureStatus{}
	for _, c := range []struct {
		name string
		st   Status
		down time.Duration // how long capture has been seen stopped
		want string        // "" for none
	}{
		{"all well", Status{Capture: running, Retention: &cdc.Retention{RetainedBytes: gib, State: "reserved"}}, 0, ""},
		{"no limit", Status{Capture: running, Retention: &cdc.Retention{RetainedBytes: 50 * gib}}, 0, ""},
		{"capture just stopped", Status{Retention: &cdc.Retention{RetainedBytes: gib}}, 10 * time.Second, ""},
		{"capture stopped long", Status{Retention: &cdc.Retention{RetainedBytes: 3 * gib / 2}}, 2 * time.Minute, "(1.5 GiB of WAL so far)"},
		{"past the limit", Status{Capture: running, Retention: &cdc.Retention{RetainedBytes: 9 * gib, State: "unreserved"}}, 0, "more WAL for this migration (9.0 GiB) than max_slot_wal_keep_size"},
		{"near the limit", Status{Capture: running, Retention: &cdc.Retention{RetainedBytes: 8 * gib, SafeBytes: safe(gib), State: "extended"}}, 0, "Only 1.0 GiB more WAL"},
		{"oplog: caught up, a day's window", Status{Capture: running, Retention: oplog(86400, 86390)}, 0, ""},
		{"oplog: capture down, plenty left", Status{Retention: oplog(86400, 50000)}, 10 * time.Second, ""},
		{"oplog: capture down, a quarter left", Status{Retention: oplog(86400, 20000)}, 10 * time.Second, "oplog will drop changes this migration still needs in about 5h33m0s at the current write rate (it holds 24h0m0s of history)"},
		{"oplog: under an hour left", Status{Capture: running, Retention: oplog(7200, 3000)}, 0, "in about 50m0s"},
		{"oplog: small window", Status{Capture: running, Retention: oplog(600, 599)}, 0, "in about 9m59s at the current write rate (it holds 10m0s"},
		{"oplog: capture stopped long", Status{Retention: oplog(86400, 80000)}, 2 * time.Minute, "Capture has been stopped for 2m0s: the source keeps every change"},
		{"well within the limit", Status{Capture: running, Retention: &cdc.Retention{RetainedBytes: gib, SafeBytes: safe(8 * gib), State: "reserved"}}, 0, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := &run{}
			if c.down > 0 {
				r.captureDown = time.Now().Add(-c.down)
			}
			got := strings.Join(r.warnings(c.st), " ")
			if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
				t.Fatalf("warnings = %q, want one with %q", got, c.want)
			}
		})
	}
	// The disk the queue is on filling up.
	free = gib / 2
	if got := strings.Join((&run{}).warnings(Status{Capture: running, QueueBytes: 3 * gib}), " "); !strings.Contains(got, "(3.0 GiB now) has only 512.0 MiB free") {
		t.Fatalf("low disk: %q", got)
	}
	free = 100 * gib

	// Capture seen running again clears its clock.
	r := &run{captureDown: time.Now().Add(-time.Hour)}
	r.warnings(Status{Capture: running})
	if !r.captureDown.IsZero() {
		t.Fatal("captureDown not reset once capture runs")
	}
}

// The change rate is over the last minute, and nil until there are two
// samples.
func TestChangeRate(t *testing.T) {
	r := &run{}
	t0 := time.Now()
	if got := r.changeRate(t0, 100); got != nil {
		t.Fatalf("one sample: %v", *got)
	}
	if got := r.changeRate(t0.Add(10*time.Second), 150); got == nil || *got != 5 {
		t.Fatalf("10s, 50 changes: %v", got)
	}
	// Two minutes later only the last minute counts.
	r.changeRate(t0.Add(70*time.Second), 400)
	if got := r.changeRate(t0.Add(130*time.Second), 400); got == nil || *got != 0 {
		t.Fatalf("idle minute: %v", *got)
	}
}

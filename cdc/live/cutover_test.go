package live

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestQuietWait(t *testing.T) {
	cases := []struct {
		manager time.Duration
		seconds int
		want    time.Duration
	}{
		{0, 0, 3 * time.Second},
		{500 * time.Millisecond, 0, 500 * time.Millisecond},
		{500 * time.Millisecond, 45, 45 * time.Second},
		{0, 120, 2 * time.Minute},
	}
	for _, c := range cases {
		m := &Manager{QuietWait: c.manager}
		if got := m.quietWait(CutoverOptions{QuietSeconds: c.seconds}); got != c.want {
			t.Errorf("QuietWait %s, QuietSeconds %d: got %s, want %s", c.manager, c.seconds, got, c.want)
		}
	}
}

func TestCutoverRejectsQuietSecondsOutOfRange(t *testing.T) {
	m := &Manager{}
	for _, s := range []int{-1, MaxQuietSeconds + 1} {
		if err := m.Cutover(context.Background(), "nope", CutoverOptions{QuietSeconds: s}); !errors.Is(err, ErrQuietSeconds) {
			t.Errorf("QuietSeconds %d: got %v, want ErrQuietSeconds", s, err)
		}
	}
	// In range, it gets as far as finding no such migration.
	if err := m.Cutover(context.Background(), "nope", CutoverOptions{QuietSeconds: MaxQuietSeconds}); !errors.Is(err, ErrNotRunning) {
		t.Errorf("QuietSeconds %d: got %v, want ErrNotRunning", MaxQuietSeconds, err)
	}
}

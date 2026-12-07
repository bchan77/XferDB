package mysql

import (
	"bytes"
	"testing"
	"time"
)

// A PostgreSQL time arrives as a time.Time on 0000-01-01 (lib/pq), which
// the MySQL driver refuses: it is written as TIME text, by INSERT and by
// LOAD DATA, while real timestamps are left alone (#252).
func TestTimeOfDayValues(t *testing.T) {
	tod := time.Date(0, 1, 1, 12, 34, 56, 789000000, time.UTC)
	if got := mysqlValue(tod); got != "12:34:56.789" {
		t.Errorf("mysqlValue(time of day) = %v, want 12:34:56.789", got)
	}
	midnight := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := mysqlValue(midnight); got != "00:00:00" {
		t.Errorf("mysqlValue(midnight) = %v, want 00:00:00", got)
	}
	ts := time.Date(2024, 2, 29, 1, 2, 3, 0, time.UTC)
	if got := mysqlValue(ts); got != ts {
		t.Errorf("mysqlValue(timestamp) = %v, want it unchanged", got)
	}
	if got := mysqlValue(int64(5)); got != int64(5) {
		t.Errorf("mysqlValue(5) = %v", got)
	}

	var buf bytes.Buffer
	writeLoadDataField(&buf, tod)
	buf.WriteByte('|')
	writeLoadDataField(&buf, ts)
	if want := "12:34:56.789|2024-02-29 01:02:03"; buf.String() != want {
		t.Errorf("LOAD DATA fields = %q, want %q", buf.String(), want)
	}
}

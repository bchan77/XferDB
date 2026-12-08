package commands

import (
	"fmt"
	"time"
)

// deadServerAfter is how long a command following a migration, validation
// or cutover keeps retrying a server it can't reach before giving up (#280).
// The loops poll every second or two, so a restart that's quick enough is
// ridden out; a server that's gone no longer leaves the command retrying
// forever. Tests shorten it.
var deadServerAfter = 30 * time.Second

// serverWatch tracks a poll loop's consecutive failures to get an answer.
type serverWatch struct {
	since time.Time // the first failure in the current run of them; zero when the last poll worked
}

// ok records a poll that got an answer.
func (w *serverWatch) ok() { w.since = time.Time{} }

// failed records a poll that didn't. It returns an error once the failures
// have lasted deadServerAfter, else nil: keep polling.
func (w *serverWatch) failed(err error) error {
	if w.since.IsZero() {
		w.since = time.Now()
	}
	if time.Since(w.since) < deadServerAfter {
		return nil
	}
	return fmt.Errorf("the XferDB server at %s hasn't answered for %s (%v). "+
		"If it stopped, start it again: it marks the migration failed, and 'xferdb resume' continues it from its checkpoints",
		ServerAddr, deadServerAfter, err)
}

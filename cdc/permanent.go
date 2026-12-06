package cdc

import "errors"

// Permanent marks err as one a retry can't get past, such as a change the
// source can't decode: the stream is stuck at it, so restarting capture only
// hides the failure. Supervision fails the migration on such an error instead
// of restarting the worker. errors.Is and errors.As still see err.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

// IsPermanent reports whether err, or an error it wraps, was marked with
// Permanent.
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p)
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

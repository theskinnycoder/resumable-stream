package resumablestream

import "errors"

var (
	// ErrMissingBackend is returned by New when Publisher or Subscriber is nil.
	ErrMissingBackend = errors.New("resumablestream: Publisher and Subscriber are required")

	// ErrAbsent is returned by Resume when no stream exists for the given ID.
	ErrAbsent = errors.New("resumablestream: no such stream")

	// ErrAckTimeout is returned to a resumer when the producer does not respond
	// within AckTimeout, typically because the producer's pod was replaced.
	ErrAckTimeout = errors.New("resumablestream: timeout waiting for producer ack")

	// ErrClosed is returned when the Manager has been closed.
	ErrClosed = errors.New("resumablestream: manager closed")

	// ErrNil must be returned by Publisher.Get when the key does not exist.
	ErrNil = errors.New("resumablestream: key does not exist")

	// ErrNotInteger must be returned by Publisher.Incr when the key holds a
	// non-integer value, which is how a completed stream is detected.
	ErrNotInteger = errors.New("resumablestream: value is not an integer")
)

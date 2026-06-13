package resumablestream

import "errors"

// ErrNil must be returned by Publisher.Get when the requested key does not
// exist. It mirrors redis.Nil from go-redis.
var ErrNil = errors.New("resumablestream: key does not exist")

// ErrNotInteger must be returned by Publisher.Incr when the key holds a value
// that cannot be incremented (i.e. the "DONE" sentinel). The core uses this to
// detect a stream that has already completed.
var ErrNotInteger = errors.New("resumablestream: value is not an integer or out of range")

// ErrAckTimeout is returned to a resumer when the producer does not acknowledge
// the resume request within the ack timeout. This typically means the producer
// is on a cold or suspended instance.
var ErrAckTimeout = errors.New("resumablestream: timeout waiting for ack")

// ErrMissingBackend is returned by NewContext when the Publisher or Subscriber
// is nil.
var ErrMissingBackend = errors.New("resumablestream: both Publisher and Subscriber are required")

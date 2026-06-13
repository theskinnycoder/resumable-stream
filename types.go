// Package resumablestream provides stream resumption for string streams (such
// as SSE responses), allowing a client to resume a stream after losing its
// connection, or a second client to follow along with an in-progress stream.
//
// It is designed for serverless environments without sticky load balancing.
// The mechanism relies on a Redis-like pub/sub backend and is optimized so that
// the common case (no resumption needed) costs a single INCR and SUBSCRIBE per
// stream.
//
// This is a Go port of vercel/resumable-stream.
package resumablestream

import (
	"context"
	"time"
)

// DefaultKeyPrefix is the prefix applied to all Redis keys and channels when no
// prefix is supplied via Options.
const DefaultKeyPrefix = "resumable-stream"

// streamTTL is how long the sentinel key survives in Redis. It matches the
// upstream library's 24-hour expiration.
const streamTTL = 24 * time.Hour

// ackTimeout is how long a resumer waits for the producer to acknowledge its
// request before giving up. Matches the upstream 1-second timeout.
const ackTimeout = time.Second

// doneValue is stored in the sentinel key once a stream has fully completed.
// A later INCR on this value will fail (it is not an integer), which is how the
// library detects an already-finished stream.
const doneValue = "DONE"

// doneMessage is the sentinel string published over the chunk channel to signal
// that a stream has ended. It is deliberately unlikely to collide with real
// stream content.
const doneMessage = "\n\n\nDONE_SENTINEL_hasdfasudfyge374%$%^$EDSATRTYFtydryrte\n"

// MakeStream produces a fresh stream of string chunks. It is only invoked when
// a stream is not already in progress for a given stream ID. The returned
// channel must be closed by the producer when the stream is complete. If the
// implementation needs to stop early it should watch ctx.Done().
type MakeStream func(ctx context.Context) <-chan string

// Publisher is a Redis-like publisher. It is designed to be satisfiable by
// clients such as go-redis.
type Publisher interface {
	// Publish sends message to channel and returns the number of subscribers
	// that received it.
	Publish(ctx context.Context, channel, message string) (int64, error)
	// Set stores value at key with an expiration (zero means no expiration).
	Set(ctx context.Context, key, value string, expiration time.Duration) error
	// Get returns the value at key. It must return ErrNil when the key does not
	// exist.
	Get(ctx context.Context, key string) (string, error)
	// Incr atomically increments the integer value at key and returns the new
	// value. It must return ErrNotInteger when the key holds a non-integer
	// value (this is how a completed stream is detected).
	Incr(ctx context.Context, key string) (int64, error)
}

// Subscriber is a Redis-like subscriber. A single Subscriber may be asked to
// subscribe to multiple channels concurrently; implementations must support
// that.
type Subscriber interface {
	// Subscribe registers callback to be invoked for every message published to
	// channel. The callback may be invoked from a separate goroutine.
	Subscribe(ctx context.Context, channel string, callback func(message string)) error
	// Unsubscribe stops delivery for channel.
	Unsubscribe(ctx context.Context, channel string) error
}

// Options configures a Context.
type Options struct {
	// KeyPrefix is prepended to every Redis key and channel. Defaults to
	// DefaultKeyPrefix.
	KeyPrefix string
	// Publisher is the pub/sub publisher. Required.
	Publisher Publisher
	// Subscriber is the pub/sub subscriber. Required.
	Subscriber Subscriber
}

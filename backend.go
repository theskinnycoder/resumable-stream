package resumablestream

import (
	"context"
	"time"
)

// Publisher is the command side of a Redis-like backend.
//
// Get must return ErrNil for a missing key, and Incr must return ErrNotInteger
// when the key holds a non-integer value — the engine relies on both.
type Publisher interface {
	Publish(ctx context.Context, channel, message string) (int64, error)
	Set(ctx context.Context, key, value string, ttl time.Duration) error
	Get(ctx context.Context, key string) (string, error)
	Incr(ctx context.Context, key string) (int64, error)
}

// Subscriber is the pub/sub side of a Redis-like backend. One Subscriber may be
// subscribed to many channels concurrently; callback may run on its own goroutine.
type Subscriber interface {
	Subscribe(ctx context.Context, channel string, onMessage func(message string)) error
	Unsubscribe(ctx context.Context, channel string) error
}

// MakeStream produces the chunks of a stream. It runs only for the producer,
// under the Manager's lifecycle context — honor ctx.Done so Close can drain it.
type MakeStream func(ctx context.Context) <-chan string

// Status is the lifecycle state of a stream.
type Status int

const (
	StatusAbsent Status = iota
	StatusActive
	StatusDone
)

func (s Status) String() string {
	switch s {
	case StatusActive:
		return "active"
	case StatusDone:
		return "done"
	default:
		return "absent"
	}
}

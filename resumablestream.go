package resumablestream

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// StreamState describes the lifecycle state of a stream as reported by
// HasExistingStream.
type StreamState int

const (
	// StateAbsent means no stream exists for the given ID.
	StateAbsent StreamState = iota
	// StateActive means a stream exists and is (or was) in progress.
	StateActive
	// StateDone means a stream existed and has fully completed.
	StateDone
)

// Context is a factory for resumable streams sharing one pub/sub backend. It is
// safe for concurrent use.
type Context struct {
	keyPrefix  string
	publisher  Publisher
	subscriber Subscriber
}

// NewContext creates a Context from the supplied options. Both a Publisher and
// a Subscriber are required.
func NewContext(opts Options) (*Context, error) {
	if opts.Publisher == nil || opts.Subscriber == nil {
		return nil, ErrMissingBackend
	}
	prefix := opts.KeyPrefix
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	return &Context{
		keyPrefix:  prefix + ":rs",
		publisher:  opts.Publisher,
		subscriber: opts.Subscriber,
	}, nil
}

func (c *Context) sentinelKey(streamID string) string {
	return fmt.Sprintf("%s:sentinel:%s", c.keyPrefix, streamID)
}

func (c *Context) requestChannel(streamID string) string {
	return fmt.Sprintf("%s:request:%s", c.keyPrefix, streamID)
}

func (c *Context) chunkChannel(listenerID string) string {
	return fmt.Sprintf("%s:chunk:%s", c.keyPrefix, listenerID)
}

// resumeRequest is the payload a resumer publishes on the request channel.
type resumeRequest struct {
	ListenerID     string `json:"listenerId"`
	SkipCharacters int    `json:"skipCharacters"`
}

// ResumableStream is the idempotent entry point. The first caller for a given
// streamID becomes the producer and runs makeStream; subsequent callers resume
// the existing stream. It returns a channel of string chunks, closed when the
// stream completes.
//
// It returns (nil, nil) if a stream with this ID previously existed but has
// already fully completed — the caller should serve the persisted result from
// its own datastore instead.
func (c *Context) ResumableStream(ctx context.Context, streamID string, makeStream MakeStream, skipCharacters int) (<-chan string, error) {
	count, err := c.incrOrDone(ctx, c.sentinelKey(streamID))
	if err != nil {
		return nil, err
	}
	if count == doneSentinel {
		return nil, nil
	}
	if count > 1 {
		return c.resume(ctx, streamID, skipCharacters)
	}
	return c.produce(ctx, streamID, makeStream)
}

// CreateNewResumableStream forces creation of a new producer stream, marking
// the sentinel as active first. Use together with ResumeExistingStream when you
// want an explicit create/resume split (e.g. POST creates, GET resumes).
func (c *Context) CreateNewResumableStream(ctx context.Context, streamID string, makeStream MakeStream) (<-chan string, error) {
	if err := c.publisher.Set(ctx, c.sentinelKey(streamID), "1", streamTTL); err != nil {
		return nil, err
	}
	return c.produce(ctx, streamID, makeStream)
}

// ResumeExistingStream resumes a stream previously created by
// CreateNewResumableStream. It returns (nil, nil) if the stream is already done,
// and (nil, ErrNil) if no stream with this ID exists.
func (c *Context) ResumeExistingStream(ctx context.Context, streamID string, skipCharacters int) (<-chan string, error) {
	state, err := c.publisher.Get(ctx, c.sentinelKey(streamID))
	if err != nil {
		return nil, err // ErrNil propagates: no such stream
	}
	if state == doneValue {
		return nil, nil
	}
	return c.resume(ctx, streamID, skipCharacters)
}

// HasExistingStream reports the lifecycle state of a stream.
func (c *Context) HasExistingStream(ctx context.Context, streamID string) (StreamState, error) {
	state, err := c.publisher.Get(ctx, c.sentinelKey(streamID))
	switch {
	case err == ErrNil:
		return StateAbsent, nil
	case err != nil:
		return StateAbsent, err
	case state == doneValue:
		return StateDone, nil
	default:
		return StateActive, nil
	}
}

// doneSentinel is a sentinel return value from incrOrDone signaling that the
// stream has already completed.
const doneSentinel int64 = -1

// incrOrDone increments key, translating the "not an integer" error (which
// occurs once the sentinel has been set to "DONE") into doneSentinel.
func (c *Context) incrOrDone(ctx context.Context, key string) (int64, error) {
	n, err := c.publisher.Incr(ctx, key)
	if err == ErrNotInteger {
		return doneSentinel, nil
	}
	if err != nil {
		return 0, err
	}
	return n, nil
}

// produce drains makeStream, buffering every chunk in memory and fanning each
// chunk out to any registered resumers over pub/sub. The producer always runs
// to completion in its own goroutine even if the returned channel's reader goes
// away, which is what makes the stream resumable.
func (c *Context) produce(ctx context.Context, streamID string, makeStream MakeStream) (<-chan string, error) {
	out := make(chan string)

	var mu sync.Mutex
	var chunks []string
	var listeners []string
	done := false

	requestCh := c.requestChannel(streamID)

	// Listen for resumers asking to join.
	err := c.subscriber.Subscribe(ctx, requestCh, func(message string) {
		var req resumeRequest
		if err := json.Unmarshal([]byte(message), &req); err != nil {
			return
		}
		// Hold the lock across both registering the listener AND publishing the
		// buffered prefix. This makes registration atomic with respect to the
		// producer's append+fanout: any chunk is either already in `buffered`
		// here, or this listener is already in `listeners` when that chunk is
		// fanned out. It can never fall between the two and be lost.
		mu.Lock()
		listeners = append(listeners, req.ListenerID)
		buffered := strings.Join(chunks, "")
		isDone := done
		mu.Unlock()

		if req.SkipCharacters > 0 && req.SkipCharacters <= len(buffered) {
			buffered = buffered[req.SkipCharacters:]
		} else if req.SkipCharacters > len(buffered) {
			buffered = ""
		}

		chunkCh := c.chunkChannel(req.ListenerID)
		// Always publish, even an empty string: the resumer treats the first
		// message as the ack that clears its timeout.
		_, _ = c.publisher.Publish(ctx, chunkCh, buffered)
		if isDone {
			_, _ = c.publisher.Publish(ctx, chunkCh, doneMessage)
		}
	})
	if err != nil {
		return nil, err
	}

	go func() {
		defer close(out)
		src := makeStream(ctx)
		for value := range src {
			// Append the chunk and fan it out to current listeners while holding
			// the lock, so a listener registering concurrently either sees this
			// chunk in its buffered prefix or is in `snapshot` below.
			mu.Lock()
			chunks = append(chunks, value)
			snapshot := append([]string(nil), listeners...)
			for _, listenerID := range snapshot {
				_, _ = c.publisher.Publish(ctx, c.chunkChannel(listenerID), value)
			}
			mu.Unlock()

			// Serve the original reader. Don't block forever if it has gone
			// away — the producer's job is to keep draining regardless.
			select {
			case out <- value:
			case <-ctx.Done():
			}
		}

		// Source finished: finalize.
		mu.Lock()
		done = true
		snapshot := append([]string(nil), listeners...)
		mu.Unlock()

		_ = c.publisher.Set(ctx, c.sentinelKey(streamID), doneValue, streamTTL)
		_ = c.subscriber.Unsubscribe(ctx, requestCh)
		for _, listenerID := range snapshot {
			_, _ = c.publisher.Publish(ctx, c.chunkChannel(listenerID), doneMessage)
		}
	}()

	return out, nil
}

// resume joins an in-progress stream as a follower. It subscribes to its own
// private chunk channel, announces itself on the request channel, and relays
// every received chunk to the returned channel until the DONE sentinel arrives.
func (c *Context) resume(ctx context.Context, streamID string, skipCharacters int) (<-chan string, error) {
	listenerID := uuid.NewString()
	chunkCh := c.chunkChannel(listenerID)

	out := make(chan string)
	acked := make(chan struct{})
	var ackOnce sync.Once

	// quit is closed exactly once to tear everything down. The subscriber
	// callback selects on it and never sends to inbox afterward, so inbox is
	// never closed from under an in-flight callback.
	quit := make(chan struct{})
	var quitOnce sync.Once
	stop := func() { quitOnce.Do(func() { close(quit) }) }

	inbox := make(chan string, 64)

	err := c.subscriber.Subscribe(ctx, chunkCh, func(message string) {
		ackOnce.Do(func() { close(acked) })
		select {
		case inbox <- message:
		case <-quit:
		case <-ctx.Done():
		}
	})
	if err != nil {
		return nil, err
	}

	// Delivery goroutine: sole owner of `out`.
	go func() {
		defer close(out)
		defer stop()
		defer func() { _ = c.subscriber.Unsubscribe(ctx, chunkCh) }()
		for {
			select {
			case msg := <-inbox:
				if msg == doneMessage {
					return
				}
				if msg == "" {
					continue // empty ack, nothing to forward
				}
				select {
				case out <- msg:
				case <-quit:
					return
				case <-ctx.Done():
					return
				}
			case <-quit:
				return
			case <-ctx.Done():
				return
			}
		}
	}()

	payload, _ := json.Marshal(resumeRequest{ListenerID: listenerID, SkipCharacters: skipCharacters})
	if _, err := c.publisher.Publish(ctx, c.requestChannel(streamID), string(payload)); err != nil {
		stop()
		return nil, err
	}

	// Wait for the ack (or time out). If the stream turns out to already be
	// done, return (nil, nil) to match the upstream semantics.
	select {
	case <-acked:
		return out, nil
	case <-time.After(ackTimeout):
		state, _ := c.publisher.Get(ctx, c.sentinelKey(streamID))
		stop()
		if state == doneValue {
			return nil, nil
		}
		return nil, ErrAckTimeout
	case <-ctx.Done():
		stop()
		return nil, ctx.Err()
	}
}

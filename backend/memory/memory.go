// Package memory is a single-process Publisher + Subscriber for resumablestream.
// It suits tests and single-replica deployments that still want resume/follow
// semantics. For multi-replica deployments use a real Redis backend.
package memory

import (
	"context"
	"strconv"
	"sync"
	"time"

	rs "github.com/singlestore-labs/resumable-stream"
)

// Backend implements both rs.Publisher and rs.Subscriber against in-process state.
// Like Redis pub/sub it preserves per-channel message order via one goroutine per
// subscription.
type Backend struct {
	mu        sync.Mutex
	values    map[string]string
	listeners map[string][]*subscription
}

type subscription struct {
	queue  chan string
	closed chan struct{}
	once   sync.Once
}

func New() *Backend {
	return &Backend{
		values:    make(map[string]string),
		listeners: make(map[string][]*subscription),
	}
}

func (b *Backend) Publish(_ context.Context, channel, message string) (int64, error) {
	b.mu.Lock()
	subs := append([]*subscription(nil), b.listeners[channel]...)
	b.mu.Unlock()
	for _, s := range subs {
		s.enqueue(message)
	}
	return int64(len(subs)), nil
}

func (b *Backend) Set(_ context.Context, key, value string, _ time.Duration) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.values[key] = value
	return nil
}

func (b *Backend) Get(_ context.Context, key string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.values[key]
	if !ok {
		return "", rs.ErrNil
	}
	return v, nil
}

func (b *Backend) Incr(_ context.Context, key string) (int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cur, ok := b.values[key]
	if !ok {
		b.values[key] = "1"
		return 1, nil
	}
	n, err := strconv.ParseInt(cur, 10, 64)
	if err != nil {
		return 0, rs.ErrNotInteger
	}
	n++
	b.values[key] = strconv.FormatInt(n, 10)
	return n, nil
}

func (b *Backend) Subscribe(_ context.Context, channel string, onMessage func(string)) error {
	sub := &subscription{queue: make(chan string, 1024), closed: make(chan struct{})}
	b.mu.Lock()
	b.listeners[channel] = append(b.listeners[channel], sub)
	b.mu.Unlock()

	go func() {
		for {
			select {
			case msg := <-sub.queue:
				onMessage(msg)
			case <-sub.closed:
				return
			}
		}
	}()
	return nil
}

func (b *Backend) Unsubscribe(_ context.Context, channel string) error {
	b.mu.Lock()
	subs := b.listeners[channel]
	delete(b.listeners, channel)
	b.mu.Unlock()
	for _, s := range subs {
		s.close()
	}
	return nil
}

func (s *subscription) enqueue(msg string) {
	select {
	case s.queue <- msg:
	case <-s.closed:
	}
}

func (s *subscription) close() { s.once.Do(func() { close(s.closed) }) }

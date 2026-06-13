package resumablestream

import (
	"context"
	"strconv"
	"sync"
	"time"
)

// InMemoryBackend is a single-process Publisher + Subscriber implementation. It
// is useful for tests and for single-instance deployments that still want the
// resume/follow-along semantics. It is NOT suitable for serverless or
// multi-instance setups — use a real Redis backend there.
//
// Like real Redis, it preserves message order per channel: each subscription
// has its own ordered queue drained by a single goroutine.
type InMemoryBackend struct {
	mu        sync.Mutex
	values    map[string]string
	listeners map[string][]*memSubscription
}

type memSubscription struct {
	queue  chan string
	closed chan struct{}
	once   sync.Once
}

func (s *memSubscription) enqueue(msg string) {
	select {
	case s.queue <- msg:
	case <-s.closed:
	}
}

func (s *memSubscription) close() {
	s.once.Do(func() { close(s.closed) })
}

// NewInMemoryBackend returns an empty in-memory backend.
func NewInMemoryBackend() *InMemoryBackend {
	return &InMemoryBackend{
		values:    make(map[string]string),
		listeners: make(map[string][]*memSubscription),
	}
}

func (b *InMemoryBackend) Publish(_ context.Context, channel, message string) (int64, error) {
	b.mu.Lock()
	subs := append([]*memSubscription(nil), b.listeners[channel]...)
	b.mu.Unlock()
	for _, s := range subs {
		s.enqueue(message)
	}
	return int64(len(subs)), nil
}

func (b *InMemoryBackend) Set(_ context.Context, key, value string, _ time.Duration) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.values[key] = value
	return nil
}

func (b *InMemoryBackend) Get(_ context.Context, key string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, ok := b.values[key]
	if !ok {
		return "", ErrNil
	}
	return v, nil
}

func (b *InMemoryBackend) Incr(_ context.Context, key string) (int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cur, ok := b.values[key]
	if !ok {
		b.values[key] = "1"
		return 1, nil
	}
	n, err := strconv.ParseInt(cur, 10, 64)
	if err != nil {
		return 0, ErrNotInteger
	}
	n++
	b.values[key] = strconv.FormatInt(n, 10)
	return n, nil
}

func (b *InMemoryBackend) Subscribe(_ context.Context, channel string, callback func(string)) error {
	sub := &memSubscription{
		queue:  make(chan string, 1024),
		closed: make(chan struct{}),
	}
	b.mu.Lock()
	b.listeners[channel] = append(b.listeners[channel], sub)
	b.mu.Unlock()

	go func() {
		for {
			select {
			case msg := <-sub.queue:
				callback(msg)
			case <-sub.closed:
				return
			}
		}
	}()
	return nil
}

func (b *InMemoryBackend) Unsubscribe(_ context.Context, channel string) error {
	b.mu.Lock()
	subs := b.listeners[channel]
	delete(b.listeners, channel)
	b.mu.Unlock()
	for _, s := range subs {
		s.close()
	}
	return nil
}

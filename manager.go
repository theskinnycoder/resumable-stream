package resumablestream

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	defaultKeyPrefix  = "resumable-stream"
	defaultAckTimeout = time.Second
	defaultStreamTTL  = 24 * time.Hour

	doneValue          = "DONE"
	doneSentinel int64 = -1
)

// Config configures a Manager. Nil/zero fields take production defaults.
type Config struct {
	Publisher  Publisher
	Subscriber Subscriber
	KeyPrefix  string        // default "resumable-stream"
	AckTimeout time.Duration // default 1s
	StreamTTL  time.Duration // default 24h
	NewID      func() string // default uuid.NewString
}

// Manager owns the pub/sub backend and the lifecycle of locally-produced streams.
// It is safe for concurrent use.
type Manager struct {
	pub        Publisher
	sub        Subscriber
	keyPrefix  string
	ackTimeout time.Duration
	streamTTL  time.Duration
	newID      func() string

	baseCtx context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	mu     sync.Mutex
	local  map[string]*producer
	closed bool
}

func New(cfg Config) (*Manager, error) {
	if cfg.Publisher == nil || cfg.Subscriber == nil {
		return nil, ErrMissingBackend
	}
	prefix := cfg.KeyPrefix
	if prefix == "" {
		prefix = defaultKeyPrefix
	}
	ack := cfg.AckTimeout
	if ack <= 0 {
		ack = defaultAckTimeout
	}
	ttl := cfg.StreamTTL
	if ttl <= 0 {
		ttl = defaultStreamTTL
	}
	newID := cfg.NewID
	if newID == nil {
		newID = uuid.NewString
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		pub:        cfg.Publisher,
		sub:        cfg.Subscriber,
		keyPrefix:  prefix + ":rs",
		ackTimeout: ack,
		streamTTL:  ttl,
		newID:      newID,
		baseCtx:    ctx,
		cancel:     cancel,
		local:      make(map[string]*producer),
	}, nil
}

func (m *Manager) sentinelKey(id string) string        { return m.keyPrefix + ":sentinel:" + id }
func (m *Manager) requestChannel(id string) string     { return m.keyPrefix + ":request:" + id }
func (m *Manager) chunkChannel(listener string) string { return m.keyPrefix + ":chunk:" + listener }

// Stream produces or resumes a stream. The first caller for a given id becomes
// the producer and runs makeStream; later callers resume from fromIndex. ctx is
// the consumer's delivery context (cancel it on client disconnect) — it never
// affects the producer, which runs under the Manager lifecycle.
//
// Returns (nil, nil) if the stream already completed: serve the persisted result.
func (m *Manager) Stream(ctx context.Context, id string, makeStream MakeStream, fromIndex int) (<-chan string, error) {
	count, err := m.incrOrDone(ctx, m.sentinelKey(id))
	if err != nil {
		return nil, err
	}
	switch count {
	case doneSentinel:
		return nil, nil
	case 1:
		return m.produce(ctx, id, makeStream)
	default:
		return m.resume(ctx, id, fromIndex)
	}
}

// Resume resumes an existing stream from fromIndex without ever producing.
// Returns ErrAbsent if no such stream exists, or (nil, nil) if it is already done.
func (m *Manager) Resume(ctx context.Context, id string, fromIndex int) (<-chan string, error) {
	state, err := m.pub.Get(ctx, m.sentinelKey(id))
	if errors.Is(err, ErrNil) {
		return nil, ErrAbsent
	}
	if err != nil {
		return nil, err
	}
	if state == doneValue {
		return nil, nil
	}
	return m.resume(ctx, id, fromIndex)
}

func (m *Manager) Status(ctx context.Context, id string) (Status, error) {
	state, err := m.pub.Get(ctx, m.sentinelKey(id))
	switch {
	case errors.Is(err, ErrNil):
		return StatusAbsent, nil
	case err != nil:
		return StatusAbsent, err
	case state == doneValue:
		return StatusDone, nil
	default:
		return StatusActive, nil
	}
}

// Close stops accepting new producers and waits for in-flight producers to
// finish, up to shutdownCtx's deadline, then force-cancels any stragglers.
func (m *Manager) Close(shutdownCtx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	m.mu.Unlock()

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		m.cancel()
		return nil
	case <-shutdownCtx.Done():
		m.cancel()
		<-done
		return shutdownCtx.Err()
	}
}

// incrOrDone increments key, mapping ErrNotInteger (the "DONE" sentinel) to doneSentinel.
func (m *Manager) incrOrDone(ctx context.Context, key string) (int64, error) {
	n, err := m.pub.Incr(ctx, key)
	if errors.Is(err, ErrNotInteger) {
		return doneSentinel, nil
	}
	if err != nil {
		return 0, err
	}
	return n, nil
}

// resume serves from the in-process producer when this pod owns the stream
// (no pub/sub, in-order, no ack), else joins the remote producer over pub/sub.
func (m *Manager) resume(ctx context.Context, id string, fromIndex int) (<-chan string, error) {
	m.mu.Lock()
	p, ok := m.local[id]
	m.mu.Unlock()
	if ok {
		return p.consume(ctx, fromIndex), nil
	}
	return m.resumeRemote(ctx, id, fromIndex)
}

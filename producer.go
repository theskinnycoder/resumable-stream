package resumablestream

import (
	"context"
	"sync"
)

// producer owns a stream's append-only buffer and fans live chunks out to remote
// resumers. It never blocks on any reader: the run loop appends and broadcasts,
// and each consumer reads the buffer at its own pace.
type producer struct {
	mu        sync.Mutex
	chunks    []string
	done      bool
	notify    chan struct{} // closed+replaced on every append/finish
	listeners map[string]struct{}
}

// produce starts a producer for id under the Manager lifecycle and returns the
// caller's own reader, delivered under ctx. The run loop survives ctx; only Close
// (or natural completion) stops it.
func (m *Manager) produce(ctx context.Context, id string, makeStream MakeStream) (<-chan string, error) {
	p := &producer{notify: make(chan struct{}), listeners: make(map[string]struct{})}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrClosed
	}
	m.local[id] = p
	m.wg.Add(1)
	m.mu.Unlock()

	requestCh := m.requestChannel(id)
	if err := m.sub.Subscribe(m.baseCtx, requestCh, func(message string) {
		m.onResumeRequest(p, message)
	}); err != nil {
		m.mu.Lock()
		delete(m.local, id)
		m.mu.Unlock()
		m.wg.Done()
		return nil, err
	}

	go m.runProducer(id, p, makeStream, requestCh)
	return p.consume(ctx, 0), nil
}

func (m *Manager) runProducer(id string, p *producer, makeStream MakeStream, requestCh string) {
	defer m.wg.Done()

	for value := range makeStream(m.baseCtx) {
		index, listeners := p.appendAndSnapshot(value)
		msg := encodeChunk(index, value)
		for _, listener := range listeners {
			_, _ = m.pub.Publish(m.baseCtx, m.chunkChannel(listener), msg)
		}
	}

	// Always unblock local consumers and release the registry, even on a forced
	// shutdown, so nothing leaks.
	listeners := p.finish()
	cleanupCtx := context.WithoutCancel(m.baseCtx)
	_ = m.sub.Unsubscribe(cleanupCtx, requestCh)
	m.mu.Lock()
	delete(m.local, id)
	m.mu.Unlock()

	// Forced shutdown: the stream is incomplete, so don't mark it DONE.
	if m.baseCtx.Err() != nil {
		return
	}
	_ = m.pub.Set(cleanupCtx, m.sentinelKey(id), doneValue, m.streamTTL)
	for _, listener := range listeners {
		_, _ = m.pub.Publish(cleanupCtx, m.chunkChannel(listener), encodeDone())
	}
}

// onResumeRequest registers a remote resumer and replays its backlog. The lock is
// held across register+snapshot so a chunk is either in the backlog here or fanned
// out live to an already-registered listener — never both, never neither.
func (m *Manager) onResumeRequest(p *producer, message string) {
	req, err := decodeRequest(message)
	if err != nil {
		return
	}
	from := req.FromIndex
	if from < 0 {
		from = 0
	}

	p.mu.Lock()
	p.listeners[req.ListenerID] = struct{}{}
	var backlog []string
	if from < len(p.chunks) {
		backlog = append(backlog, p.chunks[from:]...)
	}
	done := p.done
	p.mu.Unlock()

	chunkCh := m.chunkChannel(req.ListenerID)
	_, _ = m.pub.Publish(m.baseCtx, chunkCh, encodeAck()) // guarantees an ack even with no backlog
	for offset, chunk := range backlog {
		_, _ = m.pub.Publish(m.baseCtx, chunkCh, encodeChunk(from+offset, chunk))
	}
	if done {
		_, _ = m.pub.Publish(m.baseCtx, chunkCh, encodeDone())
	}
}

func (p *producer) appendAndSnapshot(value string) (index int, listeners []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	index = len(p.chunks)
	p.chunks = append(p.chunks, value)
	p.wake()
	listeners = make([]string, 0, len(p.listeners))
	for id := range p.listeners {
		listeners = append(listeners, id)
	}
	return index, listeners
}

func (p *producer) finish() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.done = true
	p.wake()
	listeners := make([]string, 0, len(p.listeners))
	for id := range p.listeners {
		listeners = append(listeners, id)
	}
	return listeners
}

// wake must be called with p.mu held.
func (p *producer) wake() {
	close(p.notify)
	p.notify = make(chan struct{})
}

// consume returns a reader over the buffer starting at fromIndex. It never blocks
// the producer; a slow or absent reader only blocks this goroutine, which ctx cancels.
func (p *producer) consume(ctx context.Context, fromIndex int) <-chan string {
	out := make(chan string)
	go func() {
		defer close(out)
		i := fromIndex
		if i < 0 {
			i = 0
		}
		for {
			p.mu.Lock()
			chunks, done, wait := p.chunks, p.done, p.notify
			p.mu.Unlock()

			// chunks is append-only, so indexes < len are immutable and safe to read unlocked.
			for ; i < len(chunks); i++ {
				select {
				case out <- chunks[i]:
				case <-ctx.Done():
					return
				}
			}
			if done {
				return
			}
			select {
			case <-wait:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

package resumablestream

import (
	"context"
	"encoding/json"
	"sync"
	"time"
)

const (
	msgAck   = "a"
	msgChunk = "c"
	msgDone  = "d"

	maxPendingReorder = 1024 // safety cap on the out-of-order buffer
)

type chunkMsg struct {
	T string `json:"t"`
	I int    `json:"i"`
	S string `json:"s"`
}

type resumeRequest struct {
	ListenerID string `json:"listener"`
	FromIndex  int    `json:"from"`
}

func encodeAck() string  { b, _ := json.Marshal(chunkMsg{T: msgAck}); return string(b) }
func encodeDone() string { b, _ := json.Marshal(chunkMsg{T: msgDone}); return string(b) }
func encodeChunk(i int, s string) string {
	b, _ := json.Marshal(chunkMsg{T: msgChunk, I: i, S: s})
	return string(b)
}

func decodeChunkMsg(s string) (chunkMsg, error) {
	var m chunkMsg
	err := json.Unmarshal([]byte(s), &m)
	return m, err
}

func encodeRequest(listener string, from int) string {
	b, _ := json.Marshal(resumeRequest{ListenerID: listener, FromIndex: from})
	return string(b)
}

func decodeRequest(s string) (resumeRequest, error) {
	var r resumeRequest
	err := json.Unmarshal([]byte(s), &r)
	return r, err
}

// resumeRemote joins a producer running on another pod. It subscribes to its own
// chunk channel, announces itself (re-publishing until acked to cover the window
// before the producer subscribed), and delivers chunks in index order.
func (m *Manager) resumeRemote(ctx context.Context, id string, fromIndex int) (<-chan string, error) {
	if fromIndex < 0 {
		fromIndex = 0
	}
	listenerID := m.newID()
	chunkCh := m.chunkChannel(listenerID)

	out := make(chan string)
	inbox := make(chan chunkMsg, 64)

	acked := make(chan struct{})
	var ackOnce sync.Once
	quit := make(chan struct{})
	var quitOnce sync.Once
	stop := func() { quitOnce.Do(func() { close(quit) }) }

	if err := m.sub.Subscribe(ctx, chunkCh, func(message string) {
		msg, err := decodeChunkMsg(message)
		if err != nil {
			return
		}
		ackOnce.Do(func() { close(acked) }) // any message proves the producer is alive
		select {
		case inbox <- msg:
		case <-quit:
		case <-ctx.Done():
		}
	}); err != nil {
		return nil, err
	}

	go m.deliver(ctx, chunkCh, fromIndex, inbox, out, quit, stop)
	go m.announce(ctx, id, listenerID, fromIndex, acked, quit)

	select {
	case <-acked:
		return out, nil
	case <-time.After(m.ackTimeout):
		state, _ := m.pub.Get(ctx, m.sentinelKey(id))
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

// deliver is the sole owner of out. It emits chunks strictly in index order,
// dropping duplicates (< next) and briefly holding any that arrive early.
func (m *Manager) deliver(ctx context.Context, chunkCh string, fromIndex int, inbox <-chan chunkMsg, out chan<- string, quit <-chan struct{}, stop func()) {
	defer close(out)
	defer stop()
	defer func() { _ = m.sub.Unsubscribe(context.WithoutCancel(ctx), chunkCh) }()

	next := fromIndex
	pending := make(map[int]string)
	for {
		select {
		case msg := <-inbox:
			switch msg.T {
			case msgDone:
				return
			case msgChunk:
				if msg.I < next {
					continue
				}
				pending[msg.I] = msg.S
				for {
					s, ok := pending[next]
					if !ok {
						break
					}
					delete(pending, next)
					select {
					case out <- s:
					case <-quit:
						return
					case <-ctx.Done():
						return
					}
					next++
				}
				if len(pending) > maxPendingReorder {
					return // unrecoverable gap (lost messages); end the stream
				}
			}
		case <-quit:
			return
		case <-ctx.Done():
			return
		}
	}
}

func (m *Manager) announce(ctx context.Context, id, listenerID string, fromIndex int, acked, quit <-chan struct{}) {
	payload := encodeRequest(listenerID, fromIndex)
	reqCh := m.requestChannel(id)
	_, _ = m.pub.Publish(ctx, reqCh, payload)

	ticker := time.NewTicker(m.ackTimeout / 5)
	defer ticker.Stop()
	for {
		select {
		case <-acked:
			return
		case <-quit:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = m.pub.Publish(ctx, reqCh, payload)
		}
	}
}

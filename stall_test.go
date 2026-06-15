package resumablestream_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	rs "github.com/singlestore-labs/resumable-stream"
	"github.com/singlestore-labs/resumable-stream/backend/memory"
)

// A reader that abandons the stream (ordinary client disconnect) must not stall
// the producer. The producer runs to completion, flips the sentinel to Done, and
// leaks no goroutines.
func TestProducerFinalizesWhenReaderAbandons(t *testing.T) {
	defer goleak.VerifyNone(t)

	mem := memory.New()
	m, err := rs.New(rs.Config{Publisher: mem, Subscriber: mem})
	require.NoError(t, err)

	mk, _ := indexedChunks(20, time.Millisecond)
	readerCtx, cancel := context.WithCancel(context.Background())

	stream, err := m.Stream(readerCtx, "abandon", mk, 0)
	require.NoError(t, err)

	<-stream // consume two chunks...
	<-stream
	cancel() // ...then abandon the reader without draining the rest

	require.Eventually(t, func() bool {
		st, _ := m.Status(context.Background(), "abandon")
		return st == rs.StatusDone
	}, 2*time.Second, 10*time.Millisecond, "producer should finalize despite abandoned reader")

	require.NoError(t, m.Close(context.Background()))
}

// A slow reader must not throttle the producer (or, by extension, other followers):
// the producer finalizes long before the slow reader finishes draining.
func TestSlowReaderDoesNotThrottleProducer(t *testing.T) {
	defer goleak.VerifyNone(t)

	mem := memory.New()
	m, err := rs.New(rs.Config{Publisher: mem, Subscriber: mem})
	require.NoError(t, err)

	mk, _ := indexedChunks(10, 0) // produced as fast as possible
	stream, err := m.Stream(context.Background(), "slow", mk, 0)
	require.NoError(t, err)

	go func() {
		for range stream {
			time.Sleep(20 * time.Millisecond) // slow consumer
		}
	}()

	require.Eventually(t, func() bool {
		st, _ := m.Status(context.Background(), "slow")
		return st == rs.StatusDone
	}, 50*time.Millisecond, 2*time.Millisecond, "producer should finish well before the ~200ms slow reader")

	require.NoError(t, m.Close(context.Background()))
}

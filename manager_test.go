package resumablestream_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	rs "github.com/singlestore-labs/resumable-stream"
	"github.com/singlestore-labs/resumable-stream/backend/memory"
)

func newManager(t *testing.T) *rs.Manager {
	t.Helper()
	mem := memory.New()
	m, err := rs.New(rs.Config{Publisher: mem, Subscriber: mem, AckTimeout: 100 * time.Millisecond})
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close(context.Background()) })
	return m
}

// indexedChunks emits n distinct chunks (optionally spaced by delay) and returns
// the full concatenation for comparison.
func indexedChunks(n int, delay time.Duration) (rs.MakeStream, string) {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf("<%d>", i)
	}
	mk := func(ctx context.Context) <-chan string {
		out := make(chan string)
		go func() {
			defer close(out)
			for _, p := range parts {
				if delay > 0 {
					select {
					case <-time.After(delay):
					case <-ctx.Done():
						return
					}
				}
				select {
				case out <- p:
				case <-ctx.Done():
					return
				}
			}
		}()
		return out
	}
	return mk, strings.Join(parts, "")
}

func collect(ch <-chan string) string {
	var b strings.Builder
	for v := range ch {
		b.WriteString(v)
	}
	return b.String()
}

func TestProducerReceivesFullStream(t *testing.T) {
	m := newManager(t)
	mk, full := indexedChunks(8, 0)
	stream, err := m.Stream(context.Background(), "s1", mk, 0)
	require.NoError(t, err)
	require.Equal(t, full, collect(stream))
}

func TestLocalResumeFromIndex(t *testing.T) {
	m := newManager(t)
	mk, _ := indexedChunks(6, 5*time.Millisecond)
	bg := context.Background()

	producer, err := m.Stream(bg, "s2", mk, 0)
	require.NoError(t, err)
	go func() { collect(producer) }() // producer never blocks on its reader, but drain anyway

	resumer, err := m.Resume(bg, "s2", 3)
	require.NoError(t, err)
	require.Equal(t, "<3><4><5>", collect(resumer))
}

func TestResumeAfterDoneReturnsNil(t *testing.T) {
	m := newManager(t)
	bg := context.Background()
	mk, _ := indexedChunks(3, 0)

	stream, err := m.Stream(bg, "s3", mk, 0)
	require.NoError(t, err)
	collect(stream)

	require.Eventually(t, func() bool {
		st, _ := m.Status(bg, "s3")
		return st == rs.StatusDone
	}, time.Second, 5*time.Millisecond)

	resumer, err := m.Resume(bg, "s3", 0)
	require.NoError(t, err)
	require.Nil(t, resumer)
}

func TestResumeAbsent(t *testing.T) {
	m := newManager(t)
	_, err := m.Resume(context.Background(), "nope", 0)
	require.ErrorIs(t, err, rs.ErrAbsent)
}

func TestStatusTransitions(t *testing.T) {
	m := newManager(t)
	bg := context.Background()

	st, err := m.Status(bg, "s4")
	require.NoError(t, err)
	require.Equal(t, rs.StatusAbsent, st)

	mk, _ := indexedChunks(2, 0)
	stream, err := m.Stream(bg, "s4", mk, 0)
	require.NoError(t, err)
	collect(stream)

	require.Eventually(t, func() bool {
		st, _ := m.Status(bg, "s4")
		return st == rs.StatusDone
	}, time.Second, 5*time.Millisecond)
}

func TestNewRequiresBackends(t *testing.T) {
	_, err := rs.New(rs.Config{})
	require.ErrorIs(t, err, rs.ErrMissingBackend)
}

func TestRemoteResumeAcrossManagers(t *testing.T) {
	// Two Managers sharing one backend = two pods sharing one Redis.
	mem := memory.New()
	a, err := rs.New(rs.Config{Publisher: mem, Subscriber: mem, AckTimeout: 200 * time.Millisecond})
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	b, err := rs.New(rs.Config{Publisher: mem, Subscriber: mem, AckTimeout: 200 * time.Millisecond})
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close(context.Background()) })

	bg := context.Background()
	mk, full := indexedChunks(8, 8*time.Millisecond)

	producer, err := a.Stream(bg, "x", mk, 0)
	require.NoError(t, err)
	go func() { collect(producer) }()

	time.Sleep(20 * time.Millisecond) // let a few chunks buffer
	resumer, err := b.Resume(bg, "x", 0)
	require.NoError(t, err)
	require.NotNil(t, resumer)
	require.Equal(t, full, collect(resumer)) // backlog + live, in order
}

func TestRemoteResumeAckTimeout(t *testing.T) {
	mem := memory.New()
	m, err := rs.New(rs.Config{Publisher: mem, Subscriber: mem, AckTimeout: 100 * time.Millisecond})
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close(context.Background()) })

	// Sentinel says active, but no producer is subscribed (its pod is gone).
	require.NoError(t, mem.Set(context.Background(), "resumable-stream:rs:sentinel:dead", "1", time.Hour))

	_, err = m.Resume(context.Background(), "dead", 0)
	require.ErrorIs(t, err, rs.ErrAckTimeout)
}

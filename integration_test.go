//go:build integration

package resumablestream_test

import (
	"context"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	rs "github.com/singlestore-labs/resumable-stream"
	rsredis "github.com/singlestore-labs/resumable-stream/backend/redis"
)

func startRedis(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	ctr, err := tcredis.Run(ctx, "redis:7-alpine")
	require.NoError(t, err)
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(ctr) })
	uri, err := ctr.ConnectionString(ctx)
	require.NoError(t, err)
	return uri
}

// managerPod builds an independent Manager with its own client — one per "pod".
func managerPod(t *testing.T, uri string) *rs.Manager {
	t.Helper()
	opt, err := goredis.ParseURL(uri)
	require.NoError(t, err)
	client := goredis.NewClient(opt)
	t.Cleanup(func() { _ = client.Close() })
	pub, sub := rsredis.New(client)
	m, err := rs.New(rs.Config{Publisher: pub, Subscriber: sub, AckTimeout: time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close(context.Background()) })
	return m
}

func TestIntegration_CrossPodResume(t *testing.T) {
	uri := startRedis(t)
	a := managerPod(t, uri)
	b := managerPod(t, uri)
	bg := context.Background()

	mk, full := indexedChunks(12, 15*time.Millisecond)
	producer, err := a.Stream(bg, "live", mk, 0)
	require.NoError(t, err)
	go func() { collect(producer) }()

	time.Sleep(45 * time.Millisecond) // let a few chunks buffer on pod A
	resumer, err := b.Resume(bg, "live", 0)
	require.NoError(t, err)
	require.NotNil(t, resumer)
	require.Equal(t, full, collect(resumer)) // backlog + live over real pub/sub, in order
}

func TestIntegration_ResumeFromIndex(t *testing.T) {
	uri := startRedis(t)
	a := managerPod(t, uri)
	b := managerPod(t, uri)
	bg := context.Background()

	mk, _ := indexedChunks(6, 15*time.Millisecond)
	producer, err := a.Stream(bg, "tail", mk, 0)
	require.NoError(t, err)
	go func() { collect(producer) }()

	time.Sleep(20 * time.Millisecond)
	resumer, err := b.Resume(bg, "tail", 4)
	require.NoError(t, err)
	require.Equal(t, "<4><5>", collect(resumer))
}

func TestIntegration_ResumeAfterDone(t *testing.T) {
	uri := startRedis(t)
	a := managerPod(t, uri)
	b := managerPod(t, uri)
	bg := context.Background()

	mk, full := indexedChunks(4, 0)
	stream, err := a.Stream(bg, "fin", mk, 0)
	require.NoError(t, err)
	require.Equal(t, full, collect(stream))

	require.Eventually(t, func() bool {
		st, _ := b.Status(bg, "fin")
		return st == rs.StatusDone
	}, 2*time.Second, 20*time.Millisecond)

	// Exercises incrOrDone catching real Redis's "not an integer" on the DONE sentinel.
	again, err := b.Stream(bg, "fin", mk, 0)
	require.NoError(t, err)
	require.Nil(t, again)
}

func TestIntegration_AckTimeoutWhenProducerGone(t *testing.T) {
	uri := startRedis(t)
	m := managerPod(t, uri)
	bg := context.Background()

	// Mark the sentinel active with no producer subscribed (the producer's pod is gone).
	opt, err := goredis.ParseURL(uri)
	require.NoError(t, err)
	raw := goredis.NewClient(opt)
	t.Cleanup(func() { _ = raw.Close() })
	require.NoError(t, raw.Set(bg, "resumable-stream:rs:sentinel:ghost", "1", time.Hour).Err())

	_, err = m.Resume(bg, "ghost", 0)
	require.ErrorIs(t, err, rs.ErrAckTimeout)
}

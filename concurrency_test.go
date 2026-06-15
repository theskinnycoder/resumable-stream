package resumablestream_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	rs "github.com/singlestore-labs/resumable-stream"
	"github.com/singlestore-labs/resumable-stream/backend/memory"
)

func TestConcurrentResumersStayInOrder(t *testing.T) {
	defer goleak.VerifyNone(t)

	mem := memory.New()
	m, err := rs.New(rs.Config{Publisher: mem, Subscriber: mem})
	require.NoError(t, err)

	mk, full := indexedChunks(200, 200*time.Microsecond)
	bg := context.Background()

	producer, err := m.Stream(bg, "fan", mk, 0)
	require.NoError(t, err)
	go func() { collect(producer) }()

	var wg sync.WaitGroup
	for r := 0; r < 50; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			time.Sleep(time.Duration(r) * 200 * time.Microsecond) // stagger joins across the stream
			resumer, err := m.Resume(bg, "fan", 0)
			require.NoError(t, err)
			require.Equal(t, full, collect(resumer)) // full content, in order
		}(r)
	}
	wg.Wait()

	require.NoError(t, m.Close(bg))
}

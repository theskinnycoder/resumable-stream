# resumable-stream

Resume a stream of string chunks after a disconnect, or let a second consumer
follow along with a stream already in progress — relayed through a Redis-like
pub/sub backend.

Built for long-lived, horizontally-scaled services: several replicas of a
Kubernetes `Deployment` behind a round-robin `Service`. One replica produces a
stream and drains it to completion regardless of whether the requesting client
stays connected; any replica can resume the stream by chunk index over the
shared backend.

In the common case where nothing resumes, a stream costs a single `INCR` and one
`SUBSCRIBE` — no chunk is published until a follower actually joins.

## Install

```bash
go get github.com/singlestore-labs/resumable-stream
```

## Quick start

```go
import (
	"context"
	"net/http"

	goredis "github.com/redis/go-redis/v9"
	rs "github.com/singlestore-labs/resumable-stream"
	rsredis "github.com/singlestore-labs/resumable-stream/backend/redis"
)

client := goredis.NewClient(&goredis.Options{Addr: "localhost:6379"})
pub, sub := rsredis.New(client)
m, err := rs.New(rs.Config{Publisher: pub, Subscriber: sub})
// ...

func handler(w http.ResponseWriter, r *http.Request) {
	// r.Context() is the consumer's delivery context: cancelling it on client
	// disconnect stops delivery but never the producer.
	stream, err := m.Stream(r.Context(), streamID, makeStream, 0)
	if err != nil { /* ... */ }
	if stream == nil {
		http.Error(w, "stream already finished", http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	flusher, _ := w.(http.Flusher)
	for chunk := range stream {
		fmt.Fprintf(w, "data: %s\n\n", chunk)
		if flusher != nil {
			flusher.Flush()
		}
	}
}
```

`makeStream` has the signature `func(ctx context.Context) <-chan string`. It runs
only for the producer and must close its channel when done. Honor `ctx.Done` so a
graceful shutdown can drain it.

See [`examples/server`](./examples/server) for a complete SSE server with
graceful shutdown, and [`examples/k8s`](./examples/k8s) for a sample Deployment.

## API

```go
func (m *Manager) Stream(ctx, id, makeStream, fromIndex) (<-chan string, error)
func (m *Manager) Resume(ctx, id, fromIndex)             (<-chan string, error)
func (m *Manager) Status(ctx, id)                        (Status, error)
func (m *Manager) Close(shutdownCtx)                      error
```

- **`Stream`** — produce or resume. The first caller for an `id` becomes the
  producer and runs `makeStream`; later callers resume from `fromIndex`. Returns
  `(nil, nil)` if the stream already completed — serve the persisted result.
- **`Resume`** — resume only, never produce (the cross-pod / restart path).
  Returns `ErrAbsent` if no such stream exists, `(nil, nil)` if already done.
- **`Status`** — `StatusAbsent`, `StatusActive`, or `StatusDone`.
- **`Close`** — stop accepting new producers and wait for in-flight ones to
  finish, up to the shutdown context's deadline, then force-cancel stragglers.

The two contexts are distinct: the per-call `ctx` controls **delivery** to that
consumer (cancel it on client disconnect), while producers run under the
**Manager lifecycle** and are stopped only by `Close`.

## Resume by chunk index

Chunks are buffered and addressed as discrete units. A resumer asks for
`fromIndex` (how many chunks it already has) and receives chunk `fromIndex`
onward, in order — boundaries preserved end to end. This suits streams of
discrete events (e.g. serialized SSE events) and is safe for multi-byte content,
unlike a byte/character offset.

## Backends

The engine depends only on the `Publisher` and `Subscriber` interfaces, so any
Redis-compatible client works.

- **go-redis**: `backend/redis` (imports go-redis; the core does not).
- **single process / tests**: `backend/memory` (standard library only).
- **anything else** (Upstash, Valkey, …): implement `Publisher` and
  `Subscriber`. Two contract rules: `Get` returns `ErrNil` for a missing key, and
  `Incr` returns `ErrNotInteger` when the value is not an integer.

## Graceful shutdown

Wire `Close` to `SIGTERM` and set `terminationGracePeriodSeconds` long enough for
in-flight streams to finish:

```go
ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
<-ctx.Done()
shutdownCtx, cancel := context.WithTimeout(context.Background(), 110*time.Second)
defer cancel()
_ = m.Close(shutdownCtx)
```

## Limitations

- **No producer failover.** The buffer lives in the producer's memory, not in
  Redis. If the producer's pod dies, in-flight resumers time out with
  `ErrAckTimeout`. Drain gracefully on shutdown and persist the final result for
  reads after completion.
- **Unbounded producer buffer.** A producer holds the whole stream in memory
  until it completes; size pod memory to your concurrent streams.

## Development

```bash
direnv allow          # nix devShell (go, golangci-lint, gopls, redis)
make test             # unit tests, race detector (via gotestsum, pinned with `go tool`)
make test-integration # spins a real Redis with testcontainers (needs Docker)
make lint             # golangci-lint v2
```

# resumable-stream (Go)

Stream resumption for string streams in Go. A client can resume a stream after
losing its connection, or a second client can follow along with an in-progress
stream.

Designed for serverless environments without sticky load balancing. The library
relies on a Redis-like pub/sub backend and is built to minimize latency and
Redis usage in the common case where resumption is never needed — that path
costs a single `INCR` and `SUBSCRIBE` per stream.

This is a Go port of [vercel/resumable-stream](https://github.com/vercel/resumable-stream).

## Install

```bash
go get github.com/theskinnycoder/resumable-stream
```

## How it works

- The first call to `ResumableStream` for a given stream ID becomes the
  **producer**. It runs your `MakeStream` function, buffers each chunk in
  memory, and always drains the source to completion — even if the original
  reader disconnects.
- The producer subscribes to a per-stream `request` channel.
- A later call for the same stream ID becomes a **resumer**. It announces itself
  on the `request` channel with a unique listener ID and an optional character
  offset, then listens on its own private `chunk` channel.
- The producer replays the buffered prefix (sliced at the requested offset) and
  forwards every subsequent live chunk to that listener.
- When the source ends, the producer marks the stream `DONE` in Redis (24h TTL)
  and broadcasts a done sentinel to all listeners.

Role election is a single atomic `INCR` on a sentinel key: `1` means producer,
`> 1` means resumer, and a non-integer value (`"DONE"`) means the stream already
finished.

## Usage

```go
client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

streamCtx, err := rs.NewContext(rs.Options{
    Publisher:  redisadapter.NewPublisher(client),
    Subscriber: redisadapter.NewSubscriber(client),
})
if err != nil {
    log.Fatal(err)
}

// In an HTTP handler. Use context.Background() (not the request context) for
// the producer so it keeps running if the client disconnects — the Go
// equivalent of Vercel's waitUntil.
stream, err := streamCtx.ResumableStream(context.Background(), streamID, makeStream, resumeAt)
if err != nil {
    // handle error
}
if stream == nil {
    // stream already completed; serve the persisted result instead
}
for chunk := range stream {
    fmt.Fprintf(w, "data: %s\n\n", chunk)
    flusher.Flush()
}
```

`makeStream` has the signature:

```go
func(ctx context.Context) <-chan string
```

It returns a channel of string chunks and closes it when done. It is only
invoked for the producer.

See [`example/main.go`](./example/main.go) for a complete SSE server.

## API

- `ResumableStream(ctx, id, makeStream, skipCharacters)` — idempotent: produce
  or resume automatically. Returns `(nil, nil)` if the stream already completed.
- `CreateNewResumableStream(ctx, id, makeStream)` — force a new producer
  (pairs with `ResumeExistingStream` for an explicit create/resume split, e.g.
  POST creates and GET resumes).
- `ResumeExistingStream(ctx, id, skipCharacters)` — resume only. Returns
  `(nil, ErrNil)` if no such stream exists, `(nil, nil)` if it is already done.
- `HasExistingStream(ctx, id)` — reports `StateAbsent`, `StateActive`, or
  `StateDone`.

## Backends

The core depends only on the `Publisher` and `Subscriber` interfaces, so any
Redis-compatible client works.

- **go-redis**: use the included `redisadapter` package.
- **Upstash, Valkey, anything else**: implement `Publisher` and `Subscriber`
  directly. Two contract requirements: `Publisher.Get` must return `ErrNil` for
  missing keys, and `Publisher.Incr` must return `ErrNotInteger` when the value
  is not an integer.
- **Single process / tests**: `InMemoryBackend` implements both interfaces.

## Notes and caveats

These match the upstream design:

- **Concurrent first-requests are racy.** Two simultaneous calls for the same
  brand-new stream ID could both try to produce. The library assumes that does
  not happen for a given ID.
- **1-second ack timeout.** A resumer that does not hear back from the producer
  within one second returns `ErrAckTimeout`. This matters if the producer is on
  a cold or suspended instance.
- **The buffer lives in producer memory**, not in Redis. Redis only carries the
  `INCR`, the subscriptions, and the published chunks; it never stores the
  stream body. This keeps the no-resume case cheap.

## License

MIT. Port of vercel/resumable-stream (also MIT).

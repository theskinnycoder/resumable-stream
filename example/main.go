// Command example demonstrates serving a resumable SSE stream over net/http,
// the Go equivalent of the upstream library's Next.js route handler example.
//
// Run a local Redis (e.g. `docker run -p 6379:6379 redis`), then:
//
//	go run ./example
//
// In one terminal:  curl -N http://localhost:8080/stream/demo
// If you disconnect (Ctrl-C) and reconnect, pass the offset you already saw:
//
//	curl -N "http://localhost:8080/stream/demo?resumeAt=10"
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"

	rs "github.com/theskinnycoder/resumable-stream"
	"github.com/theskinnycoder/resumable-stream/redisadapter"

	"github.com/redis/go-redis/v9"
)

func main() {
	client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

	streamCtx, err := rs.NewContext(rs.Options{
		Publisher:  redisadapter.NewPublisher(client),
		Subscriber: redisadapter.NewSubscriber(client),
	})
	if err != nil {
		log.Fatal(err)
	}

	http.HandleFunc("/stream/", func(w http.ResponseWriter, r *http.Request) {
		streamID := r.URL.Path[len("/stream/"):]
		if streamID == "" {
			http.Error(w, "missing stream id", http.StatusBadRequest)
			return
		}

		resumeAt := 0
		if v := r.URL.Query().Get("resumeAt"); v != "" {
			resumeAt, _ = strconv.Atoi(v)
		}

		// The producer is detached from the request context so it keeps running
		// (and stays resumable) even if this client disconnects — the Go
		// analogue of `waitUntil`.
		stream, err := streamCtx.ResumableStream(context.Background(), streamID, makeDemoStream, resumeAt)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if stream == nil {
			http.Error(w, "stream is already done", http.StatusUnprocessableEntity)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		flusher, _ := w.(http.Flusher)

		for chunk := range stream {
			fmt.Fprintf(w, "data: %s\n\n", chunk)
			if flusher != nil {
				flusher.Flush()
			}
		}
	})

	log.Println("listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

// makeDemoStream emits one token per 300ms for a few seconds.
func makeDemoStream(ctx context.Context) <-chan string {
	out := make(chan string)
	go func() {
		defer close(out)
		words := []string{"The ", "quick ", "brown ", "fox ", "jumps ", "over ", "the ", "lazy ", "dog."}
		for _, word := range words {
			select {
			case <-time.After(300 * time.Millisecond):
			case <-ctx.Done():
				return
			}
			out <- word
		}
	}()
	return out
}

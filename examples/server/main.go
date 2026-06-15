// Command server is an SSE server that streams a resumable response and drains
// in-flight streams on SIGTERM.
//
//	go run ./examples/server                          # needs a local Redis on :6379
//	curl -N localhost:8080/stream/demo                # start (or follow) a stream
//	curl -N "localhost:8080/stream/demo?from=5"       # resume from chunk index 5
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	goredis "github.com/redis/go-redis/v9"
	rs "github.com/singlestore-labs/resumable-stream"
	rsredis "github.com/singlestore-labs/resumable-stream/backend/redis"
)

func main() {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	client := goredis.NewClient(&goredis.Options{Addr: addr})
	pub, sub := rsredis.New(client)
	m, err := rs.New(rs.Config{Publisher: pub, Subscriber: sub})
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/stream/", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Path[len("/stream/"):]
		if id == "" {
			http.Error(w, "missing stream id", http.StatusBadRequest)
			return
		}
		from, _ := strconv.Atoi(r.URL.Query().Get("from"))

		stream, err := m.Stream(r.Context(), id, demoStream, from)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if stream == nil {
			http.Error(w, "stream already finished", http.StatusUnprocessableEntity)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		flusher, _ := w.(http.Flusher)
		for chunk := range stream {
			if _, err := fmt.Fprintf(w, "data: %s\n\n", chunk); err != nil {
				return // client gone; the producer keeps running for resumers
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
	})

	srv := &http.Server{Addr: ":8080", Handler: mux}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	go func() {
		log.Println("listening on :8080")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	<-ctx.Done()
	log.Println("draining in-flight streams...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 110*time.Second)
	defer cancel()
	_ = m.Close(shutdownCtx) // let producers finish before we stop serving
	_ = srv.Shutdown(shutdownCtx)
}

// demoStream emits one token every 300ms for a few seconds.
func demoStream(ctx context.Context) <-chan string {
	out := make(chan string)
	go func() {
		defer close(out)
		for _, word := range []string{"The ", "quick ", "brown ", "fox ", "jumps ", "over ", "the ", "lazy ", "dog."} {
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

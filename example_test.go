package resumablestream_test

import (
	"context"
	"fmt"

	rs "github.com/singlestore-labs/resumable-stream"
	"github.com/singlestore-labs/resumable-stream/backend/memory"
)

func Example() {
	mem := memory.New()
	m, _ := rs.New(rs.Config{Publisher: mem, Subscriber: mem})
	defer func() { _ = m.Close(context.Background()) }()

	stream, _ := m.Stream(context.Background(), "greeting", func(ctx context.Context) <-chan string {
		out := make(chan string)
		go func() {
			defer close(out)
			out <- "Hello, "
			out <- "world"
		}()
		return out
	}, 0)

	for chunk := range stream {
		fmt.Print(chunk)
	}
	// Output: Hello, world
}

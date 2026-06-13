package resumablestream

import (
	"context"
	"strings"
	"testing"
	"time"
)

// chunkStream returns a MakeStream that emits the given chunks with an optional
// delay between each, then closes.
func chunkStream(chunks []string, delay time.Duration) MakeStream {
	return func(ctx context.Context) <-chan string {
		out := make(chan string)
		go func() {
			defer close(out)
			for _, c := range chunks {
				if delay > 0 {
					select {
					case <-time.After(delay):
					case <-ctx.Done():
						return
					}
				}
				select {
				case out <- c:
				case <-ctx.Done():
					return
				}
			}
		}()
		return out
	}
}

func collect(ch <-chan string) string {
	var sb strings.Builder
	for v := range ch {
		sb.WriteString(v)
	}
	return sb.String()
}

func newTestContext(t *testing.T) *Context {
	t.Helper()
	be := NewInMemoryBackend()
	ctx, err := NewContext(Options{Publisher: be, Subscriber: be})
	if err != nil {
		t.Fatalf("NewContext: %v", err)
	}
	return ctx
}

func TestProducerReceivesFullStream(t *testing.T) {
	c := newTestContext(t)
	stream, err := c.ResumableStream(context.Background(), "s1",
		chunkStream([]string{"Hello", ", ", "world"}, 0), 0)
	if err != nil {
		t.Fatalf("ResumableStream: %v", err)
	}
	if got := collect(stream); got != "Hello, world" {
		t.Fatalf("got %q, want %q", got, "Hello, world")
	}
}

func TestSecondCallerResumes(t *testing.T) {
	c := newTestContext(t)
	bg := context.Background()

	producer, err := c.ResumableStream(bg, "s2",
		chunkStream([]string{"a", "b", "c", "d"}, 20*time.Millisecond), 0)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}

	// Give the producer time to emit a chunk or two and register.
	time.Sleep(30 * time.Millisecond)

	resumer, err := c.ResumableStream(bg, "s2", nil, 0)
	if err != nil {
		t.Fatalf("resumer: %v", err)
	}

	pOut := collect(producer)
	rOut := collect(resumer)

	if pOut != "abcd" {
		t.Fatalf("producer got %q, want abcd", pOut)
	}
	// The resumer should receive the buffered prefix plus the remaining live
	// chunks, ending at the same final content.
	if rOut != "abcd" {
		t.Fatalf("resumer got %q, want abcd", rOut)
	}
}

func TestSkipCharacters(t *testing.T) {
	c := newTestContext(t)
	bg := context.Background()

	producer, err := c.ResumableStream(bg, "s3",
		chunkStream([]string{"abcde", "fghij"}, 25*time.Millisecond), 0)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	// Wait until the first chunk is buffered.
	time.Sleep(35 * time.Millisecond)

	resumer, err := c.ResumableStream(bg, "s3", nil, 3) // skip "abc"
	if err != nil {
		t.Fatalf("resumer: %v", err)
	}

	_ = collect(producer)
	rOut := collect(resumer)
	if rOut != "defghij" {
		t.Fatalf("resumer got %q, want defghij", rOut)
	}
}

func TestDoneStreamReturnsNil(t *testing.T) {
	c := newTestContext(t)
	bg := context.Background()

	stream, err := c.ResumableStream(bg, "s4", chunkStream([]string{"x"}, 0), 0)
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	_ = collect(stream)

	// Allow finalization (sentinel -> DONE) to land.
	time.Sleep(20 * time.Millisecond)

	again, err := c.ResumableStream(bg, "s4", chunkStream([]string{"y"}, 0), 0)
	if err != nil {
		t.Fatalf("second call: %v", err)
	}
	if again != nil {
		t.Fatalf("expected nil channel for completed stream, got non-nil")
	}
}

func TestHasExistingStream(t *testing.T) {
	c := newTestContext(t)
	bg := context.Background()

	if st, _ := c.HasExistingStream(bg, "s5"); st != StateAbsent {
		t.Fatalf("want StateAbsent, got %v", st)
	}

	stream, _ := c.ResumableStream(bg, "s5", chunkStream([]string{"q"}, 0), 0)
	_ = collect(stream)
	time.Sleep(20 * time.Millisecond)

	if st, _ := c.HasExistingStream(bg, "s5"); st != StateDone {
		t.Fatalf("want StateDone, got %v", st)
	}
}

func TestMissingBackend(t *testing.T) {
	if _, err := NewContext(Options{}); err != ErrMissingBackend {
		t.Fatalf("want ErrMissingBackend, got %v", err)
	}
}

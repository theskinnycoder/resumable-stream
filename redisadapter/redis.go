// Package redisadapter wires the standard go-redis client (v9) into the
// resumablestream Publisher and Subscriber interfaces. Use it when you want the
// batteries-included Redis backend; for Upstash, Valkey or any other client,
// implement resumablestream.Publisher and resumablestream.Subscriber directly.
package redisadapter

import (
	"context"
	"sync"
	"time"

	rs "github.com/theskinnycoder/resumable-stream"

	"github.com/redis/go-redis/v9"
)

// Publisher adapts a *redis.Client to resumablestream.Publisher.
type Publisher struct {
	client *redis.Client
}

// NewPublisher returns a Publisher backed by client.
func NewPublisher(client *redis.Client) *Publisher {
	return &Publisher{client: client}
}

func (p *Publisher) Publish(ctx context.Context, channel, message string) (int64, error) {
	return p.client.Publish(ctx, channel, message).Result()
}

func (p *Publisher) Set(ctx context.Context, key, value string, expiration time.Duration) error {
	return p.client.Set(ctx, key, value, expiration).Err()
}

func (p *Publisher) Get(ctx context.Context, key string) (string, error) {
	v, err := p.client.Get(ctx, key).Result()
	if err == redis.Nil {
		return "", rs.ErrNil
	}
	return v, err
}

func (p *Publisher) Incr(ctx context.Context, key string) (int64, error) {
	n, err := p.client.Incr(ctx, key).Result()
	if err != nil && isNotIntegerErr(err) {
		return 0, rs.ErrNotInteger
	}
	return n, err
}

func isNotIntegerErr(err error) bool {
	// go-redis surfaces this as a *redis error whose message contains the
	// canonical Redis text.
	return err != nil && contains(err.Error(), "value is not an integer or out of range")
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && indexOf(s, substr) >= 0
}

func indexOf(s, substr string) int {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return i
		}
	}
	return -1
}

// Subscriber adapts a *redis.Client to resumablestream.Subscriber. It manages
// one *redis.PubSub per channel and pumps messages to the registered callback.
type Subscriber struct {
	client *redis.Client

	mu   sync.Mutex
	subs map[string]*subscription
}

type subscription struct {
	pubsub *redis.PubSub
	cancel context.CancelFunc
}

// NewSubscriber returns a Subscriber backed by client.
func NewSubscriber(client *redis.Client) *Subscriber {
	return &Subscriber{client: client, subs: make(map[string]*subscription)}
}

func (s *Subscriber) Subscribe(ctx context.Context, channel string, callback func(message string)) error {
	pubsub := s.client.Subscribe(ctx, channel)
	// Wait for the subscription to be established so we don't miss early
	// messages.
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return err
	}

	pumpCtx, cancel := context.WithCancel(context.Background())

	s.mu.Lock()
	s.subs[channel] = &subscription{pubsub: pubsub, cancel: cancel}
	s.mu.Unlock()

	ch := pubsub.Channel()
	go func() {
		for {
			select {
			case msg, ok := <-ch:
				if !ok {
					return
				}
				callback(msg.Payload)
			case <-pumpCtx.Done():
				return
			}
		}
	}()
	return nil
}

func (s *Subscriber) Unsubscribe(ctx context.Context, channel string) error {
	s.mu.Lock()
	sub, ok := s.subs[channel]
	if ok {
		delete(s.subs, channel)
	}
	s.mu.Unlock()
	if !ok {
		return nil
	}
	sub.cancel()
	return sub.pubsub.Close()
}

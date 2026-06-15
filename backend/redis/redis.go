// Package redis adapts the go-redis v9 client to the resumablestream Publisher
// and Subscriber interfaces. Importing it is what pulls in the go-redis
// dependency; the core engine itself stays dependency-light.
package redis

import (
	"context"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"
	rs "github.com/singlestore-labs/resumable-stream"
)

// New wraps a single client as both a Publisher and a Subscriber. go-redis
// checks out a dedicated connection for pub/sub, so one client is fine for both.
func New(client *goredis.Client) (*Publisher, *Subscriber) {
	return NewPublisher(client), NewSubscriber(client)
}

type Publisher struct{ client *goredis.Client }

func NewPublisher(client *goredis.Client) *Publisher { return &Publisher{client: client} }

func (p *Publisher) Publish(ctx context.Context, channel, message string) (int64, error) {
	return p.client.Publish(ctx, channel, message).Result()
}

func (p *Publisher) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	return p.client.Set(ctx, key, value, ttl).Err()
}

func (p *Publisher) Get(ctx context.Context, key string) (string, error) {
	v, err := p.client.Get(ctx, key).Result()
	if err == goredis.Nil {
		return "", rs.ErrNil
	}
	return v, err
}

func (p *Publisher) Incr(ctx context.Context, key string) (int64, error) {
	n, err := p.client.Incr(ctx, key).Result()
	if err != nil && strings.Contains(err.Error(), "value is not an integer or out of range") {
		return 0, rs.ErrNotInteger
	}
	return n, err
}

// Subscriber manages one *redis.PubSub per channel and pumps messages to the callback.
type Subscriber struct {
	client *goredis.Client
	mu     sync.Mutex
	subs   map[string]*subscription
}

type subscription struct {
	pubsub *goredis.PubSub
	cancel context.CancelFunc
}

func NewSubscriber(client *goredis.Client) *Subscriber {
	return &Subscriber{client: client, subs: make(map[string]*subscription)}
}

func (s *Subscriber) Subscribe(ctx context.Context, channel string, onMessage func(string)) error {
	pubsub := s.client.Subscribe(ctx, channel)
	// Block until the subscription is live so early messages aren't missed.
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
				onMessage(msg.Payload)
			case <-pumpCtx.Done():
				return
			}
		}
	}()
	return nil
}

func (s *Subscriber) Unsubscribe(_ context.Context, channel string) error {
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

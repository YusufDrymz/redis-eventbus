package eventbus

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type orderCreated struct {
	ID int
}

func newBus(t *testing.T, opts ...Option) *Bus {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	base := []Option{
		WithBlockTimeout(50 * time.Millisecond),
		WithReclaim(time.Millisecond, 40*time.Millisecond),
	}
	return New(client, append(base, opts...)...)
}

func TestPublishAndConsume(t *testing.T) {
	bus := newBus(t)
	topic := NewTopic[orderCreated](bus, "orders")
	ctx := context.Background()

	got := make(chan orderCreated, 1)
	c, err := topic.Consume(ctx, ConsumeConfig{Group: "billing", Consumer: "w1"},
		func(_ context.Context, e orderCreated) error {
			got <- e
			return nil
		})
	require.NoError(t, err)
	defer c.Stop()

	_, err = topic.Publish(ctx, orderCreated{ID: 42})
	require.NoError(t, err)

	select {
	case e := <-got:
		assert.Equal(t, 42, e.ID)
	case <-time.After(2 * time.Second):
		t.Fatal("event was not delivered")
	}
}

func TestRetriesUntilHandlerSucceeds(t *testing.T) {
	bus := newBus(t)
	topic := NewTopic[orderCreated](bus, "orders")
	ctx := context.Background()

	var attempts int32
	done := make(chan struct{})
	c, err := topic.Consume(ctx, ConsumeConfig{Group: "billing", Consumer: "w1"},
		func(_ context.Context, e orderCreated) error {
			if atomic.AddInt32(&attempts, 1) == 1 {
				return errors.New("transient failure")
			}
			close(done)
			return nil
		})
	require.NoError(t, err)
	defer c.Stop()

	_, err = topic.Publish(ctx, orderCreated{ID: 7})
	require.NoError(t, err)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("message was not retried after handler error")
	}
	assert.GreaterOrEqual(t, atomic.LoadInt32(&attempts), int32(2))
}

func TestPoisonMessageIsAckedAndReported(t *testing.T) {
	errs := make(chan error, 4)
	bus := newBus(t, WithErrorHandler(func(err error) { errs <- err }))
	topic := NewTopic[orderCreated](bus, "orders")
	ctx := context.Background()

	called := make(chan struct{}, 1)
	c, err := topic.Consume(ctx, ConsumeConfig{Group: "billing", Consumer: "w1"},
		func(_ context.Context, _ orderCreated) error {
			called <- struct{}{}
			return nil
		})
	require.NoError(t, err)
	defer c.Stop()

	// Append a payload that cannot decode into orderCreated.
	require.NoError(t, bus.client.XAdd(ctx, &redis.XAddArgs{
		Stream: "orders",
		Values: map[string]any{payloadField: "{not-json"},
	}).Err())

	select {
	case <-errs:
	case <-time.After(2 * time.Second):
		t.Fatal("decode error was not reported")
	}

	// Handler must not have been called for the poison message.
	select {
	case <-called:
		t.Fatal("handler ran on an undecodable message")
	case <-time.After(150 * time.Millisecond):
	}
}

func TestStopIsClean(t *testing.T) {
	bus := newBus(t)
	topic := NewTopic[orderCreated](bus, "orders")
	c, err := topic.Consume(context.Background(), ConsumeConfig{Group: "g", Consumer: "w1"},
		func(_ context.Context, _ orderCreated) error { return nil })
	require.NoError(t, err)

	done := make(chan struct{})
	go func() { c.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop did not return")
	}
}

func TestConsumeRequiresGroupAndConsumer(t *testing.T) {
	bus := newBus(t)
	topic := NewTopic[orderCreated](bus, "orders")
	_, err := topic.Consume(context.Background(), ConsumeConfig{}, func(context.Context, orderCreated) error { return nil })
	assert.Error(t, err)
}

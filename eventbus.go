package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const payloadField = "data"

// Bus owns the Redis client and the configuration shared by its topics.
type Bus struct {
	client redis.UniversalClient
	cfg    config
}

// New returns a Bus backed by the given Redis client.
func New(client redis.UniversalClient, opts ...Option) *Bus {
	cfg := defaults()
	for _, o := range opts {
		o(&cfg)
	}
	return &Bus{client: client, cfg: cfg}
}

// Topic is a typed view over a single Redis stream.
type Topic[T any] struct {
	bus  *Bus
	name string
}

// NewTopic creates a typed topic bound to the stream named name.
func NewTopic[T any](bus *Bus, name string) Topic[T] {
	return Topic[T]{bus: bus, name: name}
}

// Handler processes one event. Returning nil acknowledges it; returning an error
// leaves it pending to be retried.
type Handler[T any] func(ctx context.Context, event T) error

// Publish appends an event to the stream and returns its stream ID.
func (t Topic[T]) Publish(ctx context.Context, event T) (string, error) {
	b, err := json.Marshal(event)
	if err != nil {
		return "", err
	}
	args := &redis.XAddArgs{
		Stream: t.name,
		Values: map[string]any{payloadField: string(b)},
	}
	if t.bus.cfg.maxLen > 0 {
		args.MaxLen = t.bus.cfg.maxLen
		args.Approx = true
	}
	return t.bus.client.XAdd(ctx, args).Result()
}

// ConsumeConfig identifies a consumer within a group.
type ConsumeConfig struct {
	Group    string
	Consumer string
}

// Consume joins the consumer group and processes events until the returned
// Consumer is stopped. Delivery is at-least-once.
func (t Topic[T]) Consume(ctx context.Context, cc ConsumeConfig, h Handler[T]) (*Consumer, error) {
	if cc.Group == "" || cc.Consumer == "" {
		return nil, errors.New("eventbus: group and consumer are required")
	}

	// Create the group (and the stream) if they do not exist yet.
	if err := t.bus.client.XGroupCreateMkStream(ctx, t.name, cc.Group, "0").Err(); err != nil &&
		!strings.Contains(err.Error(), "BUSYGROUP") {
		return nil, err
	}

	cctx, cancel := context.WithCancel(ctx)
	wg := &sync.WaitGroup{}
	wg.Add(2)
	go func() { defer wg.Done(); t.readLoop(cctx, cc, h) }()
	go func() { defer wg.Done(); t.reclaimLoop(cctx, cc, h) }()

	return &Consumer{cancel: cancel, wg: wg}, nil
}

// Consumer is a running subscription. Stop it to release the goroutines.
type Consumer struct {
	cancel context.CancelFunc
	wg     *sync.WaitGroup
}

// Stop cancels the consumer and waits for its goroutines to finish.
func (c *Consumer) Stop() {
	c.cancel()
	c.wg.Wait()
}

func (t Topic[T]) readLoop(ctx context.Context, cc ConsumeConfig, h Handler[T]) {
	for {
		if ctx.Err() != nil {
			return
		}
		res, err := t.bus.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    cc.Group,
			Consumer: cc.Consumer,
			Streams:  []string{t.name, ">"},
			Count:    t.bus.cfg.batch,
			Block:    t.bus.cfg.block,
		}).Result()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, redis.Nil) {
				t.wait(ctx)
				continue
			}
			t.bus.cfg.onError(err)
			t.wait(ctx)
			continue
		}
		for _, s := range res {
			t.process(ctx, cc.Group, h, s.Messages)
		}
	}
}

func (t Topic[T]) reclaimLoop(ctx context.Context, cc ConsumeConfig, h Handler[T]) {
	if t.bus.cfg.reclaimEvery <= 0 {
		return
	}
	ticker := time.NewTicker(t.bus.cfg.reclaimEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			msgs, _, err := t.bus.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
				Stream:   t.name,
				Group:    cc.Group,
				Consumer: cc.Consumer,
				MinIdle:  t.bus.cfg.reclaimMinIdle,
				Start:    "0",
				Count:    t.bus.cfg.batch,
			}).Result()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				t.bus.cfg.onError(err)
				continue
			}
			t.process(ctx, cc.Group, h, msgs)
		}
	}
}

func (t Topic[T]) process(ctx context.Context, group string, h Handler[T], msgs []redis.XMessage) {
	for _, m := range msgs {
		raw, _ := m.Values[payloadField].(string)

		var event T
		if err := json.Unmarshal([]byte(raw), &event); err != nil {
			// A message we can never decode would loop forever; ack it and report.
			t.bus.cfg.onError(err)
			t.bus.client.XAck(ctx, t.name, group, m.ID)
			continue
		}
		if err := h(ctx, event); err != nil {
			t.bus.cfg.onError(err) // leave unacked → retried via reclaim
			continue
		}
		t.bus.client.XAck(ctx, t.name, group, m.ID)
	}
}

func (t Topic[T]) wait(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(t.bus.cfg.idleDelay):
	}
}

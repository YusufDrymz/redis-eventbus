package main

import (
	"context"
	"fmt"
	"time"

	eventbus "github.com/YusufDrymz/redis-eventbus"
	"github.com/redis/go-redis/v9"
)

type OrderCreated struct {
	ID     int
	Amount int64
}

func main() {
	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

	if err := client.Ping(ctx).Err(); err != nil {
		fmt.Println("could not reach Redis at localhost:6379 — is it running?")
		fmt.Println("start one with: docker run --rm -p 6379:6379 redis")
		return
	}

	bus := eventbus.New(client)
	orders := eventbus.NewTopic[OrderCreated](bus, "orders.created")

	c, err := orders.Consume(ctx,
		eventbus.ConsumeConfig{Group: "billing", Consumer: "worker-1"},
		func(_ context.Context, e OrderCreated) error {
			fmt.Printf("billing order %d (%d)\n", e.ID, e.Amount)
			return nil // nil → ack; returning an error retries it later
		})
	if err != nil {
		fmt.Println("consume:", err)
		return
	}
	defer c.Stop()

	if _, err := orders.Publish(ctx, OrderCreated{ID: 42, Amount: 10000}); err != nil {
		fmt.Println("publish:", err)
		return
	}

	time.Sleep(time.Second) // give the consumer a moment to process
}

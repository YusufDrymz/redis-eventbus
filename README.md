# redis-eventbus

A typed, **durable** event bus for Go, built on Redis Streams. No events lost
when a consumer is offline.

[![Go Reference](https://pkg.go.dev/badge/github.com/YusufDrymz/redis-eventbus.svg)](https://pkg.go.dev/github.com/YusufDrymz/redis-eventbus)
[![CI](https://github.com/YusufDrymz/redis-eventbus/actions/workflows/ci.yml/badge.svg)](https://github.com/YusufDrymz/redis-eventbus/actions)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Why not pub/sub?

Redis pub/sub is fire-and-forget: if no consumer is connected when you publish,
the message is gone. That is fine for "live" updates, but wrong for events you
must not lose (an order placed, a payment captured).

This bus uses Redis **Streams** instead. Events are appended to a stream and read
through a consumer group with **at-least-once** delivery: a message is
acknowledged only after its handler succeeds, and messages left behind by a
crashed consumer are reclaimed and retried.

## Install

```bash
go get github.com/YusufDrymz/redis-eventbus
```

## Usage

```go
bus := eventbus.New(redisClient)
orders := eventbus.NewTopic[OrderCreated](bus, "orders.created") // typed topic

// Publish
orders.Publish(ctx, OrderCreated{ID: 42})

// Consume in a group; return nil to ack, an error to retry later
c, err := orders.Consume(ctx,
    eventbus.ConsumeConfig{Group: "billing", Consumer: "worker-1"},
    func(ctx context.Context, e OrderCreated) error {
        return charge(e)
    })
defer c.Stop()
```

Run several consumers in the **same group** to share load; use **different
groups** to fan the same events out to independent subscribers.

## Try it

The tests need **no Redis** — they run against an in-memory fake (miniredis):

```bash
go test ./...
```

To run the example you need a real Redis:

```bash
docker run --rm -p 6379:6379 redis
go run ./examples
```

## Options

| Option | Default | Purpose |
|--------|---------|---------|
| `WithBlockTimeout(d)` | 1s | how long a read waits for new events |
| `WithBatchSize(n)` | 16 | events per read/claim |
| `WithReclaim(minIdle, every)` | 30s / 15s | retry messages left by a crashed consumer |
| `WithMaxLen(n)` | 0 | approximate stream cap on publish |
| `WithErrorHandler(fn)` | no-op | decode / handler / Redis errors |

## Delivery notes

At-least-once means a handler can see the same event more than once (a crash
between handling and ack, or a retry). Make handlers **idempotent**. A payload
that never decodes is acknowledged and reported through the error handler so it
cannot loop forever.

<details>
<summary>🇹🇷 Türkçe</summary>

Go için tip-güvenli, **kalıcı** bir event bus. Redis **Streams** üzerine kurulu;
tüketici offline olsa bile event kaybolmaz.

**Neden pub/sub değil?** Redis pub/sub fire-and-forget'tir: yayınladığında bağlı
tüketici yoksa mesaj kaybolur. "Canlı" güncellemeler için uygun, ama
kaybetmemen gereken event'ler (sipariş, ödeme) için yanlış. Bu bus Streams
kullanır: event'ler stream'e eklenir, consumer group ile **at-least-once**
okunur; handler başarılı olunca ACK'lenir, crash eden tüketicinin bıraktığı
mesajlar reclaim edilip yeniden denenir.

**Kurulum:** `go get github.com/YusufDrymz/redis-eventbus`

```go
bus := eventbus.New(redisClient)
orders := eventbus.NewTopic[OrderCreated](bus, "orders.created")
orders.Publish(ctx, OrderCreated{ID: 42})
c, _ := orders.Consume(ctx, eventbus.ConsumeConfig{Group: "billing", Consumer: "w1"},
    func(ctx context.Context, e OrderCreated) error { return charge(e) })
defer c.Stop()
```

Aynı grupta birden çok tüketici yükü paylaşır; farklı gruplar aynı event'i
bağımsız abonelere dağıtır. At-least-once olduğu için handler aynı event'i birden
çok görebilir; **idempotent** yaz. Testler Redis'siz çalışır (miniredis).
</details>

## License

MIT — see [LICENSE](LICENSE).

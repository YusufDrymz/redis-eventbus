// Package eventbus is a typed, durable event bus built on Redis Streams.
//
// Publishing appends a JSON-encoded event to a stream (XADD). Consuming joins a
// consumer group and processes events with at-least-once delivery: a message is
// acknowledged (XACK) only after its handler returns nil, and messages left
// unacknowledged by a crashed consumer are reclaimed (XAUTOCLAIM) and retried.
//
// Unlike Redis pub/sub, events are not lost when no consumer is connected — the
// stream retains them until they are read and acknowledged.
//
// Topics are generic, so publishers and handlers work with concrete event types
// rather than raw bytes.
package eventbus

package eventbus

import "time"

type config struct {
	block          time.Duration // XREADGROUP block duration
	idleDelay      time.Duration // pause when a read returns nothing
	batch          int64         // messages per read/claim
	reclaimMinIdle time.Duration // how long a message must be pending before reclaim
	reclaimEvery   time.Duration // reclaim sweep interval (0 disables)
	maxLen         int64         // approximate stream cap (0 = unbounded)
	onError        func(error)
}

func defaults() config {
	return config{
		block:          time.Second,
		idleDelay:      50 * time.Millisecond,
		batch:          16,
		reclaimMinIdle: 30 * time.Second,
		reclaimEvery:   15 * time.Second,
		onError:        func(error) {},
	}
}

// Option configures a Bus.
type Option func(*config)

// WithBlockTimeout sets how long a read blocks waiting for new events.
func WithBlockTimeout(d time.Duration) Option {
	return func(c *config) { c.block = d }
}

// WithBatchSize sets how many events are read or reclaimed at once.
func WithBatchSize(n int64) Option {
	return func(c *config) { c.batch = n }
}

// WithReclaim configures retry of messages left pending by a crashed consumer.
// minIdle is how long a message must be pending before it is reclaimed; every is
// the sweep interval (every <= 0 disables reclaim).
func WithReclaim(minIdle, every time.Duration) Option {
	return func(c *config) {
		c.reclaimMinIdle = minIdle
		c.reclaimEvery = every
	}
}

// WithMaxLen caps the stream length approximately on publish (0 = unbounded).
func WithMaxLen(n int64) Option {
	return func(c *config) { c.maxLen = n }
}

// WithErrorHandler sets a callback for decode, handler and Redis errors.
func WithErrorHandler(fn func(error)) Option {
	return func(c *config) {
		if fn != nil {
			c.onError = fn
		}
	}
}

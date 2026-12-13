package resilience

import (
	"sync/atomic"
	"time"
)

// Cooldown is a deadline before which something is skipped, such as a model
// on a provider after the provider answered 429. It is safe for concurrent
// use.
type Cooldown struct {
	now   func() time.Time
	until atomic.Int64 // unix nanoseconds
}

// NewCooldown returns a cooldown that is not running.
func NewCooldown(now func() time.Time) *Cooldown {
	if now == nil {
		now = time.Now
	}
	return &Cooldown{now: now}
}

// Start makes the cooldown last at least d from now. A longer one that is
// already running is kept.
func (c *Cooldown) Start(d time.Duration) {
	until := c.now().Add(d).UnixNano()
	for {
		cur := c.until.Load()
		if cur >= until || c.until.CompareAndSwap(cur, until) {
			return
		}
	}
}

// Remaining returns how long the cooldown still lasts; 0 when it is over.
func (c *Cooldown) Remaining() time.Duration {
	rem := c.until.Load() - c.now().UnixNano()
	if rem <= 0 {
		return 0
	}
	return time.Duration(rem)
}

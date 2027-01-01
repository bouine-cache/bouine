package platform

import (
	"context"
	"sync/atomic"
	"time"
)

// DefaultCoarseClockInterval is the refresh period of the engine's cached
// wall clock: the staleness bound of every CoarseClock reading. The consumers
// (Age/Date headers, TTL evaluation, deadline refresh thresholds) are
// second-scale — h1parser's refreshThreshold is 2s, writeRefreshThreshold
// 1min — so a 1ms bound is noise there while removing the per-hit vDSO
// clock_gettime (31.6ns/call, 2-3 calls per fast-path hit; time.Now was
// runtimeNow 0.8% flat + time.Now 1.1% cum of hit-path CPU in the
// pr-top5perf-172e977 mixed-arm profile).
const DefaultCoarseClockInterval = time.Millisecond

// CoarseClock is a cached wall clock for hot paths: Now() is one atomic
// pointer load, and a single refresher goroutine (owned by the engine's
// supervised group via Run) republishes time.Now() every interval, bounding
// staleness by the interval regardless of request rate.
//
// The refresher is a plain time.Now (not CLOCK_REALTIME_COARSE): a prior
// revision's direct unix.ClockGettime trapped instead of being vDSO-serviced
// and cost 3 syscalls per hit (see CoarseNow's comment) — the cache gets the
// vDSO price down to one call per interval.
//
// Readings are monotonic non-decreasing: time.Now carries a monotonic reading
// and the refresher only ever publishes newer values, so a reader that has
// seen a value never observes an older one, and deadline Sub arithmetic stays
// immune to wall-clock steps.
type CoarseClock struct {
	now      atomic.Pointer[time.Time]
	source   func() time.Time
	interval time.Duration
}

// NewCoarseClock returns a clock seeded with an immediate source reading, so
// Now() is valid before Run starts. Run must be started (typically via the
// supervised group) to keep the cache fresh.
func NewCoarseClock(interval time.Duration) *CoarseClock {
	return newCoarseClock(interval, time.Now)
}

func newCoarseClock(interval time.Duration, source func() time.Time) *CoarseClock {
	if interval <= 0 {
		interval = DefaultCoarseClockInterval
	}
	c := &CoarseClock{source: source, interval: interval}
	t := source()
	c.now.Store(&t)
	return c
}

// Run refreshes the cached time every interval until ctx is done, matching
// the supervised-group contract (always a nil error). It blocks; the owner
// (supervised.Group) joins it during shutdown, and Now() keeps serving the
// last cached value afterwards.
func (c *CoarseClock) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			c.refresh()
		}
	}
}

// refresh publishes a new source reading; split from Run so tests can drive
// the cache deterministically.
func (c *CoarseClock) refresh() {
	t := c.source()
	c.now.Store(&t)
}

// Now returns the cached wall-clock time, stale by at most one refresh
// interval while Run is active.
func (c *CoarseClock) Now() time.Time {
	return *c.now.Load()
}

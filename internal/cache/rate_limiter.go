package cache

import (
	"sync"
	"time"
)

// refreshRateLimiter is a per-second-refill token bucket gating refresh goroutines; a
// missing token makes the caller defer with jitter. Mutex (not atomics): background path only.
type refreshRateLimiter struct {
	mu     sync.Mutex
	tokens int64
	max    int64
	lastNs int64
}

func newRefreshRateLimiter(rps int) *refreshRateLimiter {
	return &refreshRateLimiter{
		tokens: int64(rps),
		max:    int64(rps),
		lastNs: time.Now().UnixNano(),
	}
}

// Allow reports whether a token is available, refilling from elapsed time since the last call.
func (r *refreshRateLimiter) Allow(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	elapsed := now.UnixNano() - r.lastNs
	if elapsed > 0 {
		refill := r.max * elapsed / int64(time.Second)
		if refill > 0 {
			r.tokens = min(r.tokens+refill, r.max)
			r.lastNs = now.UnixNano()
		}
	}
	if r.tokens <= 0 {
		return false
	}
	r.tokens--
	return true
}

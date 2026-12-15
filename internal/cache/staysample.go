package cache

import "sync/atomic"

// stayinAliveLogSample: 1-in-N sampling for stayin-alive stale-serve Info logs (issue #935).
const stayinAliveLogSample = 1024

// stayinLogSampler gates Info-level stayin-alive stale-serve logging per route: one atomic counter,
// no lock/map/time/alloc on the serve path. Logs the first event, then every N-th (issue #935).
type stayinLogSampler struct {
	n atomic.Uint64
}

// shouldLog increments the counter and reports whether this event should be logged.
func (s *stayinLogSampler) shouldLog() bool {
	c := s.n.Add(1)
	return c == 1 || c%stayinAliveLogSample == 0
}

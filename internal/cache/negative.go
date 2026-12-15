package cache

import (
	"math/rand/v2"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
)

// StatusTTL resolves per-status negative-caching TTLs (order: exact > class > uncacheable);
// defined in pkg/api so config and lookup share one path. Nil disables negative caching.
type StatusTTL = api.StatusTTLPolicy

// JitterTTL applies random ±pct% jitter to a TTL; pct clamped to 0–50, no-op when pct <= 0.
func JitterTTL(ttl time.Duration, pct int) time.Duration {
	if pct <= 0 || ttl <= 0 {
		return ttl
	}
	if pct > 50 {
		pct = 50
	}
	factor := 1.0 + float64(rand.IntN(2*pct+1)-pct)/100.0 //nolint:gosec // jitter, not crypto
	jittered := time.Duration(float64(ttl) * factor)
	if jittered < 0 {
		return 0
	}
	return jittered
}

// SoftPurge marks an object stale by zeroing its TTL at now, so the next request
// revalidates conditionally instead of taking a full miss.
func SoftPurge(obj *api.Object, now time.Time) {
	if obj == nil {
		return
	}
	// Exactly expired at now (TTL is StoredAt-relative) so SWR/SIE windows survive.
	obj.TTL = now.Sub(obj.StoredAt)
	if obj.TTL < 0 {
		obj.TTL = 0
	}
}

package admin

import (
	"context"
	"net/url"
	"time"

	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
)

// DaemonState carries the live daemon surfaces the admin providers read, rebuilt
// per request so reloads are visible. Store is read-only here by layer contract;
// ban writes stay in the engine glue. NearCache is nil when the near cache is off.
type DaemonState struct {
	MatchRoute func(host, path string) string
	Handlers   []*cache.Handler
	Store      storage.Store
	NearCache  *cache.NearCache
	Rings      *observability.Rings
	Cluster    *cluster.Cluster
	PeerFetch  *cluster.PeerFetcher
	Peers      func() []api.PeerInfo
	StartedAt  time.Time
	Ready      func() bool
	Gen        func() uint64
	Storage    config.Storage
}

// ResolveRoute matches host+path (first-match-wins): label, handler, policy; zeros if unmatched.
func ResolveRoute(st *DaemonState, rawURL string) (label string, handler *cache.Handler, policy *cache.KeyPolicy) {
	if st == nil || st.MatchRoute == nil {
		return "", nil, nil
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return "", nil, nil
	}
	label = st.MatchRoute(u.Host, u.Path)
	if label == "" {
		return "", nil, nil
	}
	for _, h := range st.Handlers {
		if h.RouteName() == label {
			return label, h, h.KeyPolicy()
		}
	}
	return label, nil, nil
}

// CacheCheck reports a URL's cache decision, keyed via the matched route's policy.
func CacheCheck(st *DaemonState, ctx context.Context, rawURL string) CacheCheckResult {
	policy := PolicyForURL(st, rawURL)
	key := cache.BuildKeyFromURL(rawURL, policy)
	result := CacheCheckResult{
		URL:    rawURL,
		KeyHex: key.Hex(),
	}
	if key.IsZero() {
		result.CacheResult = "BYPASS"
		result.Source = "origin"
		return result
	}
	obj, source, err := st.Store.Get(ctx, key)
	if err != nil || obj == nil {
		result.CacheResult = "MISS"
		result.Source = "origin"
		return result
	}
	result.Source = string(source)
	now := time.Now()
	switch {
	case obj.Fresh(now):
		result.CacheResult = "HIT"
	case obj.StaleButServable(now):
		result.CacheResult = "STALE"
	default:
		result.CacheResult = "MISS"
	}
	return result
}

// PolicyForURL resolves the matched route's key policy (nil when unmatched).
func PolicyForURL(st *DaemonState, rawURL string) *cache.KeyPolicy {
	_, _, policy := ResolveRoute(st, rawURL)
	return policy
}

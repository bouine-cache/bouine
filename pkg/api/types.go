package api

import "time"

// CacheResult describes how a request was served from a cache
// perspective. Clients MUST tolerate unknown values.
//
// Stable.
type CacheResult string

const (
	// CacheResultHit — served entirely from the cache.
	CacheResultHit CacheResult = "hit"
	// CacheResultMiss — not in the cache; fetched from origin or peer.
	CacheResultMiss CacheResult = "miss"
	// CacheResultStaleHit — served stale (SWR / SIE window).
	CacheResultStaleHit CacheResult = "stale_hit"
	// CacheResultRevalidated — origin confirmed freshness (304).
	CacheResultRevalidated CacheResult = "revalidated"
	// CacheResultBypass — route or directive forbade caching.
	CacheResultBypass CacheResult = "bypass"
)

// Source describes where a cached response was served from. It feeds the
// `source` Prometheus label on data-plane request metrics (carried to
// the middleware as a fasthttp UserValue, not as a response header).
// Clients MUST tolerate unknown values.
//
// Stable.
type Source string

const (
	// SourceHot — served from the hot tier (in-RAM, L0).
	SourceHot Source = "hot"
	// SourceWarm — served from the warm tier (mmap disk, L1), promoted
	// to hot on access.
	SourceWarm Source = "warm"
	// SourcePeer — served from a cluster peer via peer-fetch RPC.
	SourcePeer Source = "peer"
	// SourceNear — served from this node's experimental near-cache of
	// peer-fetched objects (experimental.near_cache): the bytes the
	// owner would have sent, held locally for a bounded freshness
	// window (ADR-0088). Only appears when the feature is enabled.
	SourceNear Source = "near"
	// SourceOrigin — a fetch was dispatched toward the upstream origin:
	// misses (including failed-fetch error responses), write-through
	// proxy, and BYPASS.
	SourceOrigin Source = "origin"
	// SourceBouine — the response was synthesized by bouine itself (an
	// only-if-cached 504, a shed 503, or the no-client-no-upstream 502):
	// no tier and no origin fetch is behind it. Carried as an empty
	// source; the metrics layer labels that default slot "bouine" (the
	// same named-fallback pattern as upstream_pool "_default" and
	// traffic_class "unclassified").
	SourceBouine Source = "bouine"
)

// TrafficClassUnclassified is the traffic_class label value for
// requests whose Host matches no configured traffic class (ADR-0047).
// It is the fallback on all data-plane request metrics; a non-zero
// rate on it is a self-documenting misconfiguration signal.
//
// Stable.
const TrafficClassUnclassified = "unclassified"

// RequestContext is the canonical metadata captured for a single
// processed request. Phase 1+ populate fields as features land.
//
// Unstable until the data plane ships.
type RequestContext struct {
	RequestID    string        `json:"request_id"`
	StartTime    time.Time     `json:"start_time"`
	Method       string        `json:"method"`
	Host         string        `json:"host"`
	URL          string        `json:"url"`
	Route        string        `json:"route,omitempty"`
	UpstreamPool string        `json:"upstream_pool,omitempty"`
	CacheResult  CacheResult   `json:"cache_result,omitempty"`
	Status       int           `json:"status,omitempty"`
	BytesIn      int64         `json:"bytes_in,omitempty"`
	BytesOut     int64         `json:"bytes_out,omitempty"`
	Duration     time.Duration `json:"duration_ns,omitempty"`
	PeerHops     int           `json:"peer_hops,omitempty"`
}

// VersionInfo is the JSON shape returned by GET /version on the admin
// API.
//
// Stable.
type VersionInfo struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
	Date    string `json:"date"`
	// Node is the answering node's name (issue #971): behind a
	// load-balanced admin Service the answering pod is arbitrary, so
	// the response names it. Empty on older daemons.
	Node string `json:"node,omitempty"`
}

// HealthStatus is the JSON shape returned by /healthz and /readyz.
//
// Stable.
type HealthStatus struct {
	Status string `json:"status"`
}

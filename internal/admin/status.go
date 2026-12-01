package admin

import "time"

// StatusReport is the JSON document served by GET /v1/status and
// rendered by `bouine status` (issue #813): the node's one-glance
// operational overview: identity, cache counters, upstream pool
// health, cluster view, and evaluated insight rules.
//
// Unstable: the admin-surface epic (#812..#817) may still adjust
// sections additively.
//
//nolint:govet // fieldalignment: field order mirrors the wire JSON order
type StatusReport struct {
	Origins  []StatusPool    `json:"origins,omitempty"`
	Insights []StatusInsight `json:"insights,omitempty"`
	Node     StatusNode      `json:"node"`
	Cluster  StatusCluster   `json:"cluster"`
	Cache    StatusCache     `json:"cache"`
	// CacheCluster is the cluster-aggregated cache section, present
	// in the default cluster view (node=false, issue #971) when the
	// fan-out covered more than this node — on a standalone node the
	// aggregate would duplicate Cache. It sums the cumulative store
	// stats of every answering peer; Cache stays the node-local view.
	// Never mixes in the ring-window counters — those are a different
	// number.
	CacheCluster *StatusCacheCluster `json:"cache_cluster,omitempty"`
}

// StatusCacheCluster is the cluster-aggregated cache section
// (issue #971): the sum of the cumulative store stats across the
// peers that answered the fan-out. Partial is set when at least one
// peer was unreachable or answered stale; Peers names the
// contributors.
//
//nolint:govet // fieldalignment: field order mirrors the wire JSON order
type StatusCacheCluster struct {
	StatusCache
	Partial bool           `json:"partial,omitempty"`
	Peers   []PeerCoverage `json:"peers,omitempty"`
}

// PeerCoverage names one peer that answered an aggregate fan-out and
// whether its numbers came from the last-known (stale) summary
// instead of a live answer (issue #971 phase 3: aggregates report
// who answered, never silently substituting stale data).
type PeerCoverage struct {
	Name  string `json:"name"`
	Stale bool   `json:"stale,omitempty"`
}

// StatusNode identifies the serving node and its process state.
type StatusNode struct {
	Name      string `json:"name"`
	Version   string `json:"version"`
	Commit    string `json:"commit,omitempty"`
	StartedAt string `json:"started_at,omitempty"`
	// UptimeSec is seconds since process start.
	UptimeSec int64 `json:"uptime_sec"`
	// Ready mirrors the /readyz gate. A drained node reports false
	// here (drain marks the node not-ready), so `bouine status` is
	// the fastest way to see a mid-drain pod.
	Ready bool `json:"ready"`
	// ConfigGen is the monotonically increasing config generation
	// (boot = 1, each applied reload increments; issue #951). Compare
	// across peers for the generation-skew convergence alarm.
	ConfigGen uint64 `json:"config_gen,omitempty"`
}

// StatusCache holds the node-local cache counters since boot. Tier
// MaxBytes of 0 means unlimited (no configured budget).
type StatusCache struct {
	Hits      int64      `json:"hits"`
	Misses    int64      `json:"misses"`
	HitRatio  float64    `json:"hit_ratio"`
	Evictions int64      `json:"evictions"`
	Hot       StatusTier `json:"hot"`
	Warm      StatusTier `json:"warm"`
}

// StatusTier is one storage tier's fill level.
type StatusTier struct {
	Entries   int64 `json:"entries"`
	Bytes     int64 `json:"bytes"`
	MaxBytes  int64 `json:"max_bytes,omitempty"`
	DiskBytes int64 `json:"disk_bytes,omitempty"`
}

// StatusPool is one upstream pool's target health snapshot. The
// manual health override (bouine origins drain/restore, the
// backend.set_health equivalent) is a separate write op; AdminOverride
// is reserved for it and always "none" today.
type StatusPool struct {
	Name    string         `json:"name"`
	Targets []StatusTarget `json:"targets"`
}

// StatusTarget reports one origin target's health-transition state.
// Counters are consecutive streaks, not totals: the passive and probe
// paths reset on restore. LastChange is empty when no transition was
// recorded since boot.
type StatusTarget struct {
	Addr              string `json:"addr"`
	AdminOverride     string `json:"admin_override"`
	LastChange        string `json:"last_change,omitempty"`
	PassiveErrors     int64  `json:"passive_errors"`
	ProbeErrors       int64  `json:"probe_errors"`
	ProbeSuccesses    int64  `json:"probe_successes"`
	ConsecutiveErrors int64  `json:"consecutive_errors"`
	Healthy           bool   `json:"healthy"`
}

// StatusCluster is the cluster section. The default (cluster view)
// fills the request counters from the dashboard aggregator's
// one-round-trip peer-metrics collection; node-local mode (node=1)
// lists peers (identity only, no request counters; those need a peer
// fan-out).
type StatusCluster struct {
	Peers     []StatusPeer    `json:"peers,omitempty"`
	PeerFetch StatusPeerFetch `json:"peer_fetch"`
}

// StatusPeer is one gossip peer.
type StatusPeer struct {
	Name      string `json:"name"`
	Addr      string `json:"addr,omitempty"`
	AdminAddr string `json:"admin_addr,omitempty"`
	DataAddr  string `json:"data_addr,omitempty"`
	Version   string `json:"version,omitempty"`
	JoinedAt  string `json:"joined_at,omitempty"`
	// Stale marks a peer that was unreachable during the last
	// aggregation and whose numbers come from its last-known summary.
	Stale bool `json:"stale,omitempty"`
	// Requests/Hits/Misses are ring-window counters; only populated
	// in cluster mode (they require the peer fan-out).
	Requests int64 `json:"requests,omitempty"`
	Hits     int64 `json:"hits,omitempty"`
	Misses   int64 `json:"misses,omitempty"`
}

// StatusPeerFetch is the local node's peer-fetch telemetry.
type StatusPeerFetch struct {
	Hits         int64   `json:"hits"`
	Misses       int64   `json:"misses"`
	HopLimitHits int64   `json:"hop_limit_hits"`
	AvgLatencyMs float64 `json:"avg_latency_ms"`
}

// StatusInsight is one evaluated insight rule, mapped from the
// dashboard insights engine (same rules the dashboard renders; no
// separate engine).
type StatusInsight struct {
	ID       string   `json:"id"`
	Severity string   `json:"severity"`
	Category string   `json:"category,omitempty"`
	Title    string   `json:"title"`
	Detail   string   `json:"detail,omitempty"`
	Evidence string   `json:"evidence,omitempty"`
	Action   string   `json:"action,omitempty"`
	Routes   []string `json:"routes,omitempty"`
}

// FormatStatusTime renders a Unix-nanosecond timestamp as RFC3339 for
// the wire, or "" when zero. Keeping the conversion here means engine
// closures stay free of formatting concerns.
func FormatStatusTime(unixNano int64) string {
	if unixNano == 0 {
		return ""
	}
	return time.Unix(0, unixNano).UTC().Format(time.RFC3339)
}

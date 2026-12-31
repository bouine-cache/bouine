// Package config loads, validates, and exposes the bouine YAML configuration
// tree — the single source of truth for runtime settings (listeners, TLS,
// upstream pools, storage, cluster, routes). Additive changes only: removing
// or renaming a field requires a major version bump.
package config

import "time"

// Config is the root of the bouine configuration tree (Stable).
//
//nolint:govet // fieldalignment: field order is wire-stable: declaration order drives the canonical YAML/JSON marshal that resolvedConfigSHA256 hashes (rolling-upgrade hash stability)
type Config struct {
	// GOGC is the Go GC trigger percentage: nil defers to the GOGC env var
	// (default 100); -1 disables the percentage trigger (GOMEMLIMIT only);
	// raising it trades GC frequency for transient heap. Safe to raise when
	// GOMEMLIMIT is set (the soft limit caps it).
	GOGC *int `yaml:"gogc,omitempty" json:"gogc,omitempty"`
	// Listen controls every network listener; empty addresses disable the
	// corresponding listener.
	Listen Listen `yaml:"listen,omitempty" json:"listen,omitempty"`
	// TLS configures the data-plane TLS handshake; the control-plane admin
	// listener has its own minimal TLS hook (see internal/admin).
	TLS TLS `yaml:"tls,omitempty" json:"tls,omitempty"`
	// Tracing configures OpenTelemetry span export. Empty endpoint = no-op.
	Tracing TracingConfig `yaml:"tracing,omitempty" json:"tracing,omitempty"`
	// UpstreamPools declares the origin / backend pools that routes
	// reference by name.
	UpstreamPools []UpstreamPool `yaml:"upstream_pools,omitempty" json:"upstream_pools,omitempty"`
	// Routes are matched in declaration order; the first match wins.
	Routes []Route `yaml:"routes,omitempty" json:"routes,omitempty"`
	// Metrics configures observability axes derived from the request Host;
	// empty = no traffic classes (all requests "unclassified", metric shape
	// unchanged). Grouped with the slice fields for the GC-scan region
	// (fieldalignment).
	Metrics MetricsConfig `yaml:"metrics,omitempty" json:"metrics,omitempty"`
	// RouteDefaults is merged into every route before validation (see
	// mergeRouteDefaults) so per-route blocks that repeat can be declared once.
	// Mergeable today: request.forwarded, cache.bypass_on_user_agent,
	// cache.downstream_freshness, cache.key.cookie_values, and
	// cache.stayin_alive; other fields are rejected at decode so their merge
	// semantics get designed when needed. Unstable. Sits with the slice-typed
	// fields (fieldalignment).
	RouteDefaults RouteDefaults `yaml:"route_defaults,omitempty" json:"route_defaults,omitempty"`
	// Admin controls the admin API security settings.
	Admin AdminConfig `yaml:"admin,omitempty" json:"admin,omitempty"`
	// Cluster controls peer discovery and fan-out.
	Cluster Cluster `yaml:"cluster,omitempty" json:"cluster,omitempty"`
	// Cloudflare configures optional invalidation propagation to the downstream
	// Cloudflare CDN: when zone_id and api_token are set, purge/ban/refresh are
	// forwarded to the CF edge.
	Cloudflare CloudflareConfig `yaml:"cloudflare,omitempty" json:"cloudflare,omitempty"`
	// Fastly CDN: when service_id and api_token are set, purge/ban/refresh are
	// forwarded to the Fastly edge.
	Fastly FastlyConfig `yaml:"fastly,omitempty" json:"fastly,omitempty"`
	// Storage controls the hot + warm tiers.
	Storage Storage `yaml:"storage,omitempty" json:"storage,omitempty"`
	// URLRingSampleRate controls 1-in-N sampling for the dashboard URL ring:
	// 0 (default) records every non-HIT request, 100 records 1 in 100, 1 is
	// debug mode (every call).
	URLRingSampleRate int `yaml:"url_ring_sample_rate,omitempty" json:"url_ring_sample_rate,omitempty"`
	// Experimental holds opt-in features that are not yet stable; fields
	// default to off (zero value) and must be explicitly enabled.
	Experimental ExperimentalConfig `yaml:"experimental,omitempty" json:"experimental,omitempty"`

	// Warnings holds non-fatal advisories produced by Validate (valid but
	// likely not what the operator intended). Not serialized; recomputed on
	// every Load/Parse.
	Warnings []*FieldError `yaml:"-" json:"-"`
}

// MetricsConfig configures data-plane metric axes that need operator-declared
// inputs (see ADR-0047).
type MetricsConfig struct {
	// TrafficClasses declares named traffic populations distinguished by the
	// request Host (declaration order is precedence), capped at 8 classes with
	// at most 64 host patterns each; the reserved "unclassified" is rejected —
	// it is the no-match fallback.
	TrafficClasses []TrafficClass `yaml:"traffic_classes,omitempty" json:"traffic_classes,omitempty"`
}

// TrafficClass is one named traffic population matched by host patterns;
// class names carry no semantics — the csr/ssr-style meaning is a deployment
// convention.
type TrafficClass struct {
	// Name is the Prometheus traffic_class label value: lowercase identifier,
	// unique, never the reserved "unclassified".
	Name string `yaml:"name" json:"name"`
	// Hosts holds glob host patterns: an exact host, leading "*." (suffix
	// match), or trailing ".*"/"*" (prefix match); a "*" anywhere else or a
	// bare "*" is a config error (it would match every host and dead-config
	// every later class).
	Hosts []string `yaml:"hosts" json:"hosts"`
}

// ExperimentalConfig holds opt-in experimental features.
type ExperimentalConfig struct {
	// NearCache enables the experimental peer near-cache (ADR-0088):
	// on non-owner nodes, peer-fetched objects for hot keys are held
	// in a small bounded local store and served fresh from it instead
	// of re-asking the owner per request. Fresh-only serving, TTL
	// bounded by max_ttl, invalidation riding the existing
	// purge/refresh/ban cluster broadcast. Nil (default) = disabled.
	// See NearCacheConfig.
	NearCache *NearCacheConfig `yaml:"near_cache,omitempty" json:"near_cache,omitempty"`

	// ConfigReload enables POST /v1/config/reload (bouine config reload, issue
	// #817): re-parse and validate the config file, apply the hot-appliable
	// subset atomically, and report what needs a restart; parse/validation
	// failure leaves the running config untouched. Default false; phase 2
	// (route table and pool target swap) lands under the same flag.
	ConfigReload bool `yaml:"config_reload,omitempty" json:"config_reload,omitempty"`
}

// NearCacheConfig configures the experimental peer near-cache
// (ADR-0088). Every bound exists to keep the feature's blast radius
// explicit; see the ADR for the safety model.
//
// Unstable — the experimental feature owns its own surface.
type NearCacheConfig struct {
	// Routes is the allowlist of route names the feature may act on:
	// only a route whose name is listed gets a near-cache branch
	// (slow path and fast path); every other route keeps paying peer
	// RPCs exactly as before. Empty (the default) means the near path
	// runs NOWHERE even when enabled — the fail-closed rollout shape:
	// a route must be explicitly named to have its peer answers
	// remembered locally, so identity-bearing funnels (routes whose
	// cache key omits request-identity headers — the cross-client
	// leak class a shared cache keyed without request identity
	// invites) stay out by construction. Route names are the
	// post-validation names (an explicit `name:` or the
	// derived host:path / path label); validation rejects names that
	// match no configured route so a typo cannot silently disable a
	// selected route. Declared first: fieldalignment wants the slice
	// before the scalar knobs.
	Routes []string `yaml:"routes,omitempty" json:"routes,omitempty"`
	// Enabled turns the near-cache on. Exists separately from the
	// block's presence so a config can carry the knobs ahead of the
	// flip.
	Enabled bool `yaml:"enabled" json:"enabled"`
	// MaxBytes bounds the near store per node (bodies + per-object
	// overhead, the same accounting as the hot tier). Zero applies
	// the built-in default; validation caps it so a typo cannot
	// silently double a node's memory.
	MaxBytes ByteSize `yaml:"max_bytes,omitempty" json:"max_bytes,omitempty"`
	// MaxTTL bounds every admitted entry's freshness lifetime
	// independently of the origin's TTL: even without invalidation
	// propagation, a near copy cannot outlive it. Zero applies the
	// built-in default (10s); validation caps it.
	MaxTTL time.Duration `yaml:"max_ttl,omitempty" json:"max_ttl,omitempty"`
	// MaxObjectSize bounds the body size of a near copy: a peer answer
	// with a larger body is never copied and keeps being fetched from
	// the owner. Zero applies the built-in default (2 MiB). A copy is
	// never larger than half of max_bytes, whatever this says.
	MaxObjectSize ByteSize `yaml:"max_object_size,omitempty" json:"max_object_size,omitempty"`
}

// Listen enumerates the listener addresses. Empty strings disable.
type Listen struct {
	// TCPFastOpen enables Linux TCP_FASTOPEN on data-plane listeners; nil
	// defaults to disabled, no-op on other platforms.
	TCPFastOpen *bool `yaml:"tcp_fast_open,omitempty" json:"tcp_fast_open,omitempty"`
	// TCPDeferAccept enables Linux TCP_DEFER_ACCEPT on data-plane listeners;
	// nil defaults to true on Linux, no-op elsewhere.
	TCPDeferAccept *bool `yaml:"tcp_defer_accept,omitempty" json:"tcp_defer_accept,omitempty"`
	// ReusePort enables SO_REUSEPORT on data-plane listeners — N parallel
	// accept loops (one per GOMAXPROCS) for better distribution. nil defaults
	// to true on Linux, false elsewhere (macOS/BSD SO_REUSEPORT semantics
	// differ).
	ReusePort *bool `yaml:"reuse_port,omitempty" json:"reuse_port,omitempty"`
	// EnableHTTP2 turns on HTTP/2 on the data-plane listeners (h2 over TLS
	// via ALPN and cleartext prior knowledge on the plaintext listener,
	// next to HTTP/1.1 on the same port). nil defaults to disabled, which
	// keeps the exact HTTP/1.1-only behavior. The H1 fast path stays on:
	// its accept loop dispatches per connection, handing h2 connections to
	// fasthttp and the rest to the H1 parser. Experimental: backed by the
	// fasthttp HTTP/2 branch (valyala/fasthttp#2347) until it merges.
	EnableHTTP2 *bool  `yaml:"enable_http2,omitempty" json:"enable_http2,omitempty"`
	HTTP        string `yaml:"http,omitempty" json:"http,omitempty"`
	HTTPS       string `yaml:"https,omitempty" json:"https,omitempty"`
	Admin       string `yaml:"admin,omitempty" json:"admin,omitempty"`
	Cluster     string `yaml:"cluster,omitempty" json:"cluster,omitempty"`
	// MaxConnections caps simultaneously open data-plane connections; zero
	// disables the limit.
	MaxConnections int `yaml:"max_connections,omitempty" json:"max_connections,omitempty"`
	// IdleTimeout is the keep-alive idle timeout for data-plane connections
	// (fasthttp listener and H1 fast-path parser, kept in sync); zero applies
	// 120s. With an upstream proxy/LB in front, keep its idle timeout below
	// this so it closes idle connections first. Idle keep-alive connections
	// still hold a Listen.MaxConnections slot.
	IdleTimeout time.Duration `yaml:"idle_timeout,omitempty" json:"idle_timeout,omitempty"`
	// ReadTimeout bounds reading one request's header and body — the slowloris
	// defense, NOT an end-to-end deadline (origin fetches are bounded by
	// fetch_timeout); zero applies 30s. Must be less than the data-plane
	// safety-net WriteTimeout (5 minutes).
	ReadTimeout time.Duration `yaml:"read_timeout,omitempty" json:"read_timeout,omitempty"`
	// MaxRequestBody caps the body of one data-plane request (413 when larger);
	// zero applies a 4 MiB default.
	MaxRequestBody ByteSize `yaml:"max_request_body,omitempty" json:"max_request_body,omitempty"`
}

// TLSVersion is the minimum TLS protocol version accepted on the data-plane
// listener (wire strings for tls.min_version); zero means the documented
// default (TLSVersion1_2).
type TLSVersion string

const (
	// TLSVersion1_2 is TLS 1.2, the minimum supported version (AGENTS.md §6).
	TLSVersion1_2 TLSVersion = "1.2"
	// TLSVersion1_3 is TLS 1.3.
	TLSVersion1_3 TLSVersion = "1.3"
)

// TLS configures the data-plane TLS handshake; multiple certs are supported
// via SNI, the first matching cert wins.
type TLS struct {
	MinVersion TLSVersion `yaml:"min_version,omitempty" json:"min_version,omitempty"`
	Certs      []TLSCert  `yaml:"certs,omitempty" json:"certs,omitempty"`
}

// TLSCert is a single cert/key pair plus its SNI matches.
type TLSCert struct {
	CertFile string   `yaml:"cert_file,omitempty" json:"cert_file,omitempty"`
	KeyFile  string   `yaml:"key_file,omitempty" json:"key_file,omitempty"`
	SNI      []string `yaml:"sni,omitempty" json:"sni,omitempty"`
}

// EvictionAlgorithm selects a cache eviction policy for the storage tiers
// (wire strings for storage.*_eviction_algorithm); zero means the documented
// default (EvictionSieve).
type EvictionAlgorithm string

const (
	// EvictionSieve uses the SIEVE visited-bit sweep.
	EvictionSieve EvictionAlgorithm = "sieve"
	// EvictionCachaner uses SIEVE with a 3-bit frequency counter giving hot
	// objects up to 7 second chances (vs SIEVE's 1) before eviction.
	EvictionCachaner EvictionAlgorithm = "cachaner"
)

// DownstreamFreshness selects how client-facing serves communicate freshness
// to a downstream CDN (ADR-0063; wire strings for
// routes.*.cache.downstream_freshness); zero means the default (passthrough).
type DownstreamFreshness string

const (
	// DownstreamFreshnessPassthrough forwards headers byte-for-byte as today
	// (ADR-0011); the downstream CDN's clock may outlive bouine's.
	DownstreamFreshnessPassthrough DownstreamFreshness = "passthrough"
	// DownstreamFreshnessSync synthesizes CDN-Cache-Control (RFC 9213) on every
	// client-facing serve class so no downstream cache trusts content beyond
	// bouine's clock: fresh carries max-age=<TTL-Age>, sanctioned stale mirrors
	// max-age=0,stale-while-revalidate=<window remaining>, fills carry
	// min(origin effective max-age, bouine final TTL); Cache-Control itself is
	// never mutated. See ADR-0063 for the behavior matrix and per-CDN
	// portability (Cloudflare is the design target; Fastly caps at the origin's
	// clock via Age subtraction; bunny.net is inert).
	DownstreamFreshnessSync DownstreamFreshness = "sync"
)

// Storage controls embedded hot + warm tiers. Phase 2+.
type Storage struct {
	// EvictionAlgorithm selects the eviction policy for both tiers (the shared
	// default; "" = EvictionSieve); per-tier fields below override it. See the
	// EvictionAlgorithm type for the supported values.
	EvictionAlgorithm EvictionAlgorithm `yaml:"eviction_algorithm,omitempty" json:"eviction_algorithm,omitempty"`
	// WarmEvictionAlgorithm overrides the eviction policy for the warm tier
	// only (takes precedence over EvictionAlgorithm when non-empty).
	WarmEvictionAlgorithm EvictionAlgorithm `yaml:"warm_eviction_algorithm,omitempty" json:"warm_eviction_algorithm,omitempty"`
	WarmDir               string            `yaml:"warm_dir,omitempty" json:"warm_dir,omitempty"`
	// HotEvictionAlgorithm overrides the eviction policy for the hot tier
	// only (takes precedence over EvictionAlgorithm when non-empty).
	HotEvictionAlgorithm EvictionAlgorithm `yaml:"hot_eviction_algorithm,omitempty" json:"hot_eviction_algorithm,omitempty"`
	// WarmSyncInterval controls how often the hot→warm background sync runs;
	// default 60s, -1 disables the sync loop. Only effective when warm_dir is
	// set.
	WarmSyncInterval time.Duration `yaml:"warm_sync_interval,omitempty" json:"warm_sync_interval,omitempty"`
	// CompactStartupDelay delays the first compaction check after startup —
	// compaction scans all segments and competes with WAL replay, cluster join,
	// and initial traffic for I/O, causing probe timeouts and CrashLoopBackOff.
	// Default 5m; 0 uses the default, -1 starts immediately.
	CompactStartupDelay time.Duration `yaml:"compact_startup_delay,omitempty" json:"compact_startup_delay,omitempty"`
	// MinFreeDisk is the minimum free disk space on the warm-tier filesystem:
	// below it, compaction triggers immediately and warm promotion pauses.
	// Zero disables filesystem monitoring. Defense-in-depth alongside
	// WarmMaxDiskBytes: that catches bouine's own disk growth, this catches
	// external growth (orphaned PVCs, other workloads).
	MinFreeDisk ByteSize `yaml:"min_free_disk,omitempty" json:"min_free_disk,omitempty"`
	// WarmPreallocate pre-creates segment files totaling this size at startup:
	// the warm store is a circular buffer, so full pre-allocated segments evict
	// the oldest sealed one — eliminating append-only disk amplification.
	// Zero creates segments on demand (subject to amplification).
	WarmPreallocate ByteSize `yaml:"warm_preallocate,omitempty" json:"warm_preallocate,omitempty"`
	// CompactInterval controls how often the warm-tier compaction check runs;
	// default 30m, -1 disables periodic compaction (not recommended — dead
	// bytes accumulate without bound).
	CompactInterval time.Duration `yaml:"compact_interval,omitempty" json:"compact_interval,omitempty"`
	// BodyThreshold is the hot/warm admission boundary during normal operation:
	// objects larger than it go to warm on every Put (with fsync), smaller ones
	// only via the background sync loop. Default 64 KiB; 0 writes all objects
	// to warm on every Put (high disk I/O).
	BodyThreshold ByteSize `yaml:"body_threshold,omitempty" json:"body_threshold,omitempty"`
	HotMaxBytes   ByteSize `yaml:"hot_max_bytes,omitempty" json:"hot_max_bytes,omitempty"`
	// WarmSyncBatchSize caps entries written to warm per sync cycle (default
	// 5000); a larger hot working set rotates across cycles.
	WarmSyncBatchSize int `yaml:"warm_sync_batch_size,omitempty" json:"warm_sync_batch_size,omitempty"`
	// WALSyncInterval controls the async WAL fsync batching interval (default
	// 100ms; -1 = synchronous per-entry fsync, the pre-ADR-0024 behavior).
	// Only effective when warm_dir is configured. See ADR-0024.
	WALSyncInterval time.Duration `yaml:"wal_sync_interval,omitempty" json:"wal_sync_interval,omitempty"`
	// WarmMaxDiskBytes caps total physical disk usage of warm-tier segment
	// files (live + dead bytes) — unlike WarmMaxBytes (logical index bytes);
	// exceeded triggers immediate compaction. Zero means unlimited.
	WarmMaxDiskBytes ByteSize `yaml:"warm_max_disk_bytes,omitempty" json:"warm_max_disk_bytes,omitempty"`
	// CheckpointInterval controls how often a snapshot + WAL truncate
	// checkpoint runs; default 5m (0 uses the default, -1 disables — the WAL
	// grows until compaction). Shorter = faster restart but more background I/O.
	CheckpointInterval time.Duration `yaml:"checkpoint_interval,omitempty" json:"checkpoint_interval,omitempty"`
	// CheckpointWALThreshold triggers a checkpoint when the WAL entry count
	// exceeds it regardless of the interval, bounding WAL replay time on
	// unclean restart. Default 100000.
	CheckpointWALThreshold int64 `yaml:"checkpoint_wal_threshold,omitempty" json:"checkpoint_wal_threshold,omitempty"`
	// SegmentCacheSize caps concurrently open warm-tier segment file descriptors:
	// 0 = auto (min(segCount, 256)), -1 = unlimited; when full, the
	// least-recently-accessed segment with zero in-flight readers is closed.
	SegmentCacheSize int `yaml:"segment_cache_size,omitempty" json:"segment_cache_size,omitempty"`
	// TombstoneQueueSize is the hot→warm tombstone channel buffer; when full,
	// tombstones are dropped (the on-disk tombstone still guarantees durability
	// via segment scan; the WAL delete is a fast-replay optimization). Default
	// 65536; raising it reduces drops under bursty eviction pressure.
	TombstoneQueueSize int `yaml:"tombstone_queue_size,omitempty" json:"tombstone_queue_size,omitempty"`
	// TombstoneDrainInterval is how often the dedicated drain goroutine flushes
	// the tombstone and warm-evict queues to the warm tier + WAL; default 1s
	// (0 uses the default, -1 disables the drain goroutine — drains only on the
	// warm sync cycle, which may drop under sustained eviction).
	TombstoneDrainInterval time.Duration `yaml:"tombstone_drain_interval,omitempty" json:"tombstone_drain_interval,omitempty"`
	// WarmMaxEntries caps the warm-tier index size in entries: zero derives
	// from GOMEMLIMIT (see WarmMaxEntriesRatio), positive overrides, negative
	// means unlimited.
	WarmMaxEntries int64    `yaml:"warm_max_entries,omitempty" json:"warm_max_entries,omitempty"`
	WarmMaxBytes   ByteSize `yaml:"warm_max_bytes,omitempty" json:"warm_max_bytes,omitempty"`
	// HotMmapSlab enables the mmap'd slab allocator for hot store body bytes
	// on Linux (bodies from mmap'd regions instead of the Go heap); default
	// false (Go heap). A hit on a slab-allocated body serves the body from a
	// pooled buffer, because eviction recycles the slab memory. It has no
	// effect on other platforms.
	HotMmapSlab bool `yaml:"hot_mmap_slab,omitempty" json:"hot_mmap_slab,omitempty"`
}

// ClusterMode is the cluster consistency model (wire strings for
// cluster.mode); zero means the documented default (ClusterModeStrong).
type ClusterMode string

// Cluster consistency modes: how cache keys are distributed across nodes and
// how invalidations propagate.
const (
	// ClusterModeStrong shards keys via consistent hash ring; peer fetch on
	// miss; 1 copy per key; invalidation via HTTP fan-out + gossip.
	ClusterModeStrong ClusterMode = "strong"
	// ClusterModeEventual caches locally with no peer fetch; N independent
	// copies; invalidation via gossip only (eventual consistency).
	ClusterModeEventual ClusterMode = "eventual"
)

// maxHandoffQueueDepth bounds cluster.handoff_queue_depth: each slot costs a
// pointer + message header in memberlist's per-peer linked list (1<<20 × 50
// peers ≈ 50 M entries worst case). Keep in sync with
// cluster.MaxHandoffQueueDepth.
const maxHandoffQueueDepth = 1 << 20 // 1,048,576

// Cluster controls peer membership and fan-out; the cluster is enabled when
// Listen.Cluster is non-empty (no separate enabled flag).
type Cluster struct {
	// PeerTCPFastOpen enables the client side of TCP Fast Open
	// (TCP_FASTOPEN_CONNECT) on peer-bound dials: with a kernel-cached TFO
	// cookie the first RPC bytes ride in the SYN packet, saving one RTT per
	// fresh peer connection. End-to-end TFO needs server-side TFO on each
	// peer's data-plane listeners (listen.tcp_fast_open, also opt-in) and the
	// peer kernels' net.ipv4.tcp_fastopen bit 2. Linux only; nil = disabled
	// (needs Linux 4.11+). Leads the struct (fieldalignment: pure pointer
	// before the string/slice fields; YAML decode order unaffected).
	PeerTCPFastOpen *bool `yaml:"peer_tcp_fast_open,omitempty" json:"peer_tcp_fast_open,omitempty"`
	// TLS configures mTLS for peer-to-peer cluster communication; non-empty
	// means peer-fetch and broadcast RPCs use TLS with client certificates.
	// Empty = plain HTTP (dev / single-node).
	TLS ClusterTLS `yaml:"tls,omitempty" json:"tls,omitempty"`
	// NodeName overrides the hostname used for gossip membership (empty =
	// os.Hostname()); required when running multiple nodes on the same host
	// (e.g. integration tests).
	NodeName string `yaml:"node_name,omitempty" json:"node_name,omitempty"`
	// Mode is the cluster consistency model: "strong" (consistent hash ring,
	// peer fetch on miss, default) or "eventual" (local cache, gossip
	// invalidation, no peer fetch); empty defaults to strong for back-compat.
	Mode     ClusterMode `yaml:"mode,omitempty" json:"mode,omitempty"`
	Join     []string    `yaml:"join,omitempty" json:"join,omitempty"`
	HopLimit int         `yaml:"hop_limit,omitempty" json:"hop_limit,omitempty"`
	// JoinTimeout is the max wait for cluster join: strong mode stays not-ready
	// if join fails within it; eventual mode becomes ready and retries in the
	// background. Default 120s (0 = default).
	JoinTimeout time.Duration `yaml:"join_timeout,omitempty" json:"join_timeout,omitempty"`
	// HandoffQueueDepth sets memberlist's per-peer buffered message count; 0
	// uses bouine's default 4096 (4× memberlist's 1024, which typical
	// invalidation bursts exceed and drop). Negative rejected.
	HandoffQueueDepth int `yaml:"handoff_queue_depth,omitempty" json:"handoff_queue_depth,omitempty"`
	// PeerMaxConnsPerHost limits HTTP/1.1 pipelined connections per peer; with
	// 16 pending requests each, the default 16 gives 256 concurrent peer
	// fetches per peer (2× the old HTTP/2 capacity). 1 disables pipelining.
	PeerMaxConnsPerHost int `yaml:"peer_max_conns_per_host,omitempty" json:"peer_max_conns_per_host,omitempty"`
	// PeerMaxIdleConnDuration is how long idle peer connections are kept
	// (default 120s). MUST stay below the peer's admin idle timeout (default
	// 300s) — the client must close before the server reaps, or the first RPC
	// on a reaped connection fails EOF/broken pipe and falls back to origin.
	// validatePeerFetchConfig enforces the ordering against admin.idle_timeout.
	PeerMaxIdleConnDuration time.Duration `yaml:"peer_max_idle_conn_duration,omitempty" json:"peer_max_idle_conn_duration,omitempty"`
	// PeerFetchConcurrency bounds concurrent peer-fetch/peer-put RPCs per node
	// (the semaphore against miss fan-out memory blow-up, issue #133; the
	// default 64 keeps the semaphore off the queueing knee for peer-hit-heavy
	// traffic). Raise together with peer_max_conns_per_host so the pipeline
	// clients stay the binding constraint. 0 = default (64); negative and >128
	// rejected by validatePeerFetchConfig.
	PeerFetchConcurrency int `yaml:"peer_fetch_concurrency,omitempty" json:"peer_fetch_concurrency,omitempty"`
	// BanTTL is how long a lazy invalidation ban stays in the store's active
	// ban list before the reaper prunes it. RFC 9111 §4.4 invalidation only
	// removes responses that already existed, so post-ban objects are naturally
	// exempt and the TTL only bounds how long PRE-ban copies keep being
	// rejected (reclaimed by TTL expiry, the reaper, and exempt refills
	// anyway). The 24h default is conservative: minutes scale bounds the
	// hit-ratio damage of an over-broad ban. 0 = default; negative and <1s
	// rejected by validatePeerFetchConfig.
	BanTTL time.Duration `yaml:"ban_ttl,omitempty" json:"ban_ttl,omitempty"`
}

// ClusterTLS holds the mTLS configuration for cluster inter-node RPCs.
type ClusterTLS struct {
	// CABundle is the path to the CA certificate that signed all cluster peer
	// certificates; required when TLS is enabled.
	CABundle string `yaml:"ca_bundle,omitempty" json:"ca_bundle,omitempty"`
	// CertFile is the path to this node's client certificate.
	CertFile string `yaml:"cert_file,omitempty" json:"cert_file,omitempty"`
	// KeyFile is the path to this node's private key.
	KeyFile string `yaml:"key_file,omitempty" json:"key_file,omitempty"`
}

// UpstreamPool is a named set of origin targets with a shared health policy
// and connect policy.
type UpstreamPool struct {
	Name    string   `yaml:"name,omitempty" json:"name,omitempty"`
	Targets []string `yaml:"targets,omitempty" json:"targets,omitempty"`
	// Connect leads Health so the pointer-bearing ConnectPolicy stays in the
	// contiguous pointer block (fieldalignment); YAML decode order unaffected.
	Connect ConnectPolicy `yaml:"connect,omitempty" json:"connect,omitempty"`
	Health  HealthPolicy  `yaml:"health,omitempty" json:"health,omitempty"`
}

// HealthPolicy aggregates active + passive health checks.
type HealthPolicy struct {
	Active  ActiveHealthCheck  `yaml:"active,omitempty" json:"active,omitempty"`
	Passive PassiveHealthCheck `yaml:"passive,omitempty" json:"passive,omitempty"`
}

// ActiveHealthCheck is the optional probe sent by the upstream pool.
type ActiveHealthCheck struct {
	Path                string        `yaml:"path,omitempty" json:"path,omitempty"`
	Method              string        `yaml:"method,omitempty" json:"method,omitempty"`
	ExpectedStatusCodes []int         `yaml:"expected_status_codes,omitempty" json:"expected_status_codes,omitempty"`
	Interval            time.Duration `yaml:"interval,omitempty" json:"interval,omitempty"`
	Timeout             time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	HealthyThreshold    int           `yaml:"healthy_threshold,omitempty" json:"healthy_threshold,omitempty"`
	UnhealthyThreshold  int           `yaml:"unhealthy_threshold,omitempty" json:"unhealthy_threshold,omitempty"`
}

// PassiveHealthCheck is the rolling-error-rate ejection policy.
type PassiveHealthCheck struct {
	Consecutive5xx int `yaml:"consecutive_5xx,omitempty" json:"consecutive_5xx,omitempty"`
	// EjectFor bounds how long a passively ejected target stays out before the
	// reaper restores it; zero applies a 30s default when consecutive_5xx is
	// configured — without a restore window, a transient burst ejected
	// single-target pools for the process lifetime. To disable automatic
	// restore, set a very long window (there is no eject-forever sentinel).
	EjectFor time.Duration `yaml:"eject_for,omitempty" json:"eject_for,omitempty"`
}

// ConnectPolicy bounds dial behaviour and origin connection lifetimes.
type ConnectPolicy struct {
	// TCPFastOpen enables the client side of TCP Fast Open
	// (TCP_FASTOPEN_CONNECT) on origin-bound dials: with a kernel-cached TFO
	// cookie the first request bytes ride in the SYN, saving one RTT per fresh
	// origin connection. Origins without server-side TFO never issue a cookie,
	// so the dial transparently falls back — no penalty for enabling it.
	// Linux only; nil = disabled (needs Linux 4.11+). Leads the struct
	// (fieldalignment: pointer fields contiguous).
	TCPFastOpen *bool `yaml:"tcp_fast_open,omitempty" json:"tcp_fast_open,omitempty"`
	// Timeout bounds the TCP dial to an origin target; zero applies a 10s
	// default.
	Timeout time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	// KeepAlive is the TCP keep-alive probe interval on origin connections;
	// zero applies a 30s default.
	KeepAlive time.Duration `yaml:"keep_alive,omitempty" json:"keep_alive,omitempty"`
	// MaxConcurrentFetches bounds concurrent origin fetches across all routes
	// using this pool (zero = 256 default). This is the single admission-control
	// semaphore shared by every route handler wired to the pool — it replaces
	// both the former per-route cache.max_fetch_concurrency and the fasthttp
	// client's MaxConnsPerHost (now 0/unlimited), eliminating the double queue
	// where a slot holder waited again inside the client for a connection.
	// Size from Little's law: slots >= miss-rate x origin latency. Distinct
	// from Listen.MaxConnections (total data-plane TCP connections).
	MaxConcurrentFetches int `yaml:"max_concurrent_fetches,omitempty" json:"max_concurrent_fetches,omitempty"`
	// MaxIdleConnDuration is how long an idle pooled origin connection is kept
	// (zero = 90s default). Keep below any LB idle timeout between bouine and
	// the origin (e.g. AWS NLB 350s) so bouine closes first and never reuses a
	// connection the LB already dropped.
	MaxIdleConnDuration time.Duration `yaml:"max_idle_conn_duration,omitempty" json:"max_idle_conn_duration,omitempty"`
	// ResponseHeaderTimeout bounds waiting for the origin's response headers
	// after the request is fully sent (zero = 30s default). Doubles as the
	// per-route origin timeout default: routes without their own
	// cache.fetch_timeout inherit it as their origin wait (header + body), the
	// primary defense against slow-origin exhaustion now that data-plane
	// WriteTimeout is 0. Must stay below the 5-minute safety-net WriteTimeout
	// (config.maxFetchTimeout).
	ResponseHeaderTimeout time.Duration `yaml:"response_header_timeout,omitempty" json:"response_header_timeout,omitempty"`
	// HedgeTimeout fires a duplicate request to the same pool when the primary
	// does not respond within this duration (zero disables; idempotent methods
	// only — GET, HEAD, OPTIONS).
	HedgeTimeout time.Duration `yaml:"hedge_timeout,omitempty" json:"hedge_timeout,omitempty"`
	// PreserveHost keeps the request's own Host header on the origin-bound
	// request instead of the pool target (the dial target is always the
	// configured target — only the wire-level Host header changes). Origins
	// deriving behavior from the request Host (market/country selection,
	// virtual-host routing) need this; host-blind origins keep it off.
	// Orthogonal to host-agnostic cache keys (cache.key.include_host: false):
	// this changes the origin-bound header, not the key.
	PreserveHost bool `yaml:"preserve_host,omitempty" json:"preserve_host,omitempty"`
}

// Route declares a host/path match and its per-request behaviour; a route
// must specify exactly one of Pool or Static.Root — the former proxies to an
// upstream pool, the latter serves files from a local directory. Fields follow
// operator-facing config grouping (match, request, response, static, cache)
// rather than size order; the padding is irrelevant (routes swap hot under
// config reload, issue #951).
//
//nolint:govet // fieldalignment: fields follow the operator-facing
type Route struct {
	// Name is the human-readable route label used in Prometheus metrics and the
	// operator dashboard; defaults to host:path_prefix when empty.
	Name     string        `yaml:"name,omitempty" json:"name,omitempty"`
	Pool     string        `yaml:"pool,omitempty" json:"pool,omitempty"`
	Match    RouteMatch    `yaml:"match,omitempty" json:"match,omitempty"`
	Request  RouteRequest  `yaml:"request,omitempty" json:"request,omitempty"`
	Response RouteResponse `yaml:"response,omitempty" json:"response,omitempty"`
	Static   StaticConfig  `yaml:"static,omitempty" json:"static,omitempty"`
	Cache    RouteCache    `yaml:"cache,omitempty" json:"cache,omitempty"`
}

// StaticConfig configures a route to serve files from a local directory
// instead of proxying to an upstream pool. The directory is resolved and
// symlink-evaluated once at startup; per-request path traversal is
// prevented by path.Clean + filepath.Rel containment check.
type StaticConfig struct {
	// Root is the absolute path to the directory files are served from;
	// required when the route has no Pool (symlinks resolved once at startup).
	Root string `yaml:"root,omitempty" json:"root,omitempty"`
	// Index files tried (in order) when the request path maps to a directory;
	// none match → 404. Entries must not contain "/".
	Index []string `yaml:"index,omitempty" json:"index,omitempty"`
	// MaxFileSize is the per-file size cap (413 when larger); zero (default)
	// applies a 10 MiB limit.
	MaxFileSize ByteSize `yaml:"max_file_size,omitempty" json:"max_file_size,omitempty"`
}

// RouteMatch is the predicate for selecting a route; fields follow the
// operator-facing config-file order, the padding is irrelevant.
type RouteMatch struct {
	Host       string `yaml:"host,omitempty" json:"host,omitempty"`
	PathPrefix string `yaml:"path_prefix,omitempty" json:"path_prefix,omitempty"`
	// Path is an RE2 regular expression matched against the request path (query
	// excluded), e.g. `^/[a-z]{2}-[a-z]{2}/l/campaign-.*$` (issue #772).
	// Mutually exclusive with PathPrefix; must be anchored (^...$); compiled
	// once at startup so the data plane never pays compile cost. Empty = no
	// path constraint. Validated by config.Validate.
	Path string `yaml:"path,omitempty" json:"path,omitempty"`
	// Methods restricts this route to the listed HTTP methods (e.g.
	// [GET, HEAD]); empty matches all methods. Normalised to upper-case at
	// parse time.
	Methods []string `yaml:"methods,omitempty" json:"methods,omitempty"`
}

// PathLabel returns the route's path predicate as a display string (the RE2
// pattern when Path is set, the path prefix otherwise); it feeds the
// auto-derived route name, the dashboard route tables, and the config
// insights, so every surface shows the predicate that actually selects.
func (m RouteMatch) PathLabel() string {
	if m.Path != "" {
		return m.Path
	}
	return m.PathPrefix
}

// RouteCache is the per-route cache policy.
//
// operators read (toggles, key, refresh, TTLs) rather than size
// order; the route table is cold, the padding is irrelevant.
//
//nolint:govet // fieldalignment: fields follow the config-file order
type RouteCache struct {
	// AllowSetCookie controls whether responses containing a client-state
	// header — Set-Cookie, or Set-Login (WICG Sign-In Cookies; both carry
	// per-user session state, ADR-0067) — are cacheable. Default (nil/false):
	// either header blocks caching unconditionally (nginx proxy_cache parity,
	// no session-state replay across users). Explicit true: caching permitted
	// per RFC 9111, but both headers are stripped from the stored object so
	// HITs never replay the first client's session state.
	AllowSetCookie *bool `yaml:"allow_set_cookie,omitempty" json:"allow_set_cookie,omitempty"`
	// Enabled turns this route's cache off entirely (ADR-0074): every
	// safe-method request takes the BYPASS path decided once at boot (no
	// store lookup/write, no peer RPC, no in-flight sharing), X-Cache: BYPASS,
	// route policies still applied. nil (default) and true keep today's
	// behavior. Validation rejects storage-side cache knobs as dead config on
	// a disabled route; no route_defaults form.
	Enabled *bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// BypassOnCookie, when true, routes any request carrying a non-empty Cookie
	// header entirely around the cache — no lookup, no storage, no in-flight
	// sharing (the Varnish `return (pass)` for req.http.Cookie; ADR-0052/0054).
	// Default (nil/false): cookied requests participate per RFC 9111 (the
	// cache-tests `other-cookie` optimal case keeps passing). The trigger is
	// Cookie-header presence, not a name list: an A/B or analytics cookie also
	// bypasses — scope the flag per route accordingly.
	BypassOnCookie *bool `yaml:"bypass_on_cookie,omitempty" json:"bypass_on_cookie,omitempty"`
	// BypassOnUserAgent lists User-Agent glob patterns routing the request
	// entirely around the cache (issue #771, ADR-0055) — the bypass_on_cookie
	// contract triggered by User-Agent; built for layered deployments (client →
	// edge → bouine) where the edge already bypasses for a verified crawler and
	// bouine must mirror the rule or silently defeat it. Patterns match the
	// full UA case-insensitively; `*` is the only wildcard (any byte run,
	// including `/`); an exact pattern matches the whole string — use
	// `*ShoppingFeedBot*` for substring semantics. A spoofed UA only costs an
	// origin fetch (same as no-cache), never an invalidation (bypass ≠ purge;
	// threat-model T52). Checked only on routes with patterns; pattern-less
	// routes pay one nil check. Default (empty): RFC 9111 semantics unchanged.
	BypassOnUserAgent []string `yaml:"bypass_on_user_agent,omitempty" json:"bypass_on_user_agent,omitempty"`
	// BypassOnCookieNames routes a request carrying any cookie whose name is in
	// this list entirely around the cache — the bypass_on_cookie contract
	// scoped to the listed names (issue #768), for ubiquitous analytics/consent
	// cookies that should not force the blunt presence trigger. Names match
	// case-insensitively on the cookie-name token only, never values or
	// substrings (RFC 6265 §4.1.1). Unlisted-only requests participate per
	// RFC 9111. Mutually exclusive with bypass_on_cookie (the presence trigger
	// is a strict superset — names under it are dead config); capped at 16
	// entries; empty entries and case-insensitive duplicates rejected.
	BypassOnCookieNames []string `yaml:"bypass_on_cookie_names,omitempty" json:"bypass_on_cookie_names,omitempty"`
	// Key controls cache key construction for this route.
	Key RouteKey `yaml:"key,omitempty" json:"key,omitempty"`
	// RefreshMinHits is the minimum hits an object must accumulate during its
	// TTL window to qualify for re-scheduling after a background refresh; zero
	// disables the gate (every cached object refreshes). With N > 0, unpopular
	// long-tail objects expire naturally. The first TTL window always gets one
	// refresh cycle; the gate only applies on re-scheduling.
	RefreshMinHits int `yaml:"refresh_min_hits,omitempty" json:"refresh_min_hits,omitempty"`
	// RefreshPersistCycles is the number of extra TTL cycles to keep refreshing
	// after the popularity gate would block re-scheduling: each refresh finding
	// Hits < minHits decrements it, any popular refresh resets it to the
	// configured value. Zero (default) disables persistence; requires
	// refresh_min_hits > 0.
	RefreshPersistCycles int `yaml:"refresh_persist_cycles,omitempty" json:"refresh_persist_cycles,omitempty"`
	// JitterPercent adds a random ±N% to every TTL against synchronized expiry
	// stampedes; range 0–50, 0 disables.
	JitterPercent int `yaml:"jitter_percent,omitempty" json:"jitter_percent,omitempty"`
	// TTLDefault is the fallback cache lifetime when the origin sends no
	// freshness information (no max-age/s-maxage, valid Expires, or
	// Last-Modified); when > 0 it also makes such a response storable (a bare
	// 200 is otherwise uncacheable — every request a MISS). Blocking
	// directives (no-store, private, no-cache, Set-Cookie without freshness,
	// Vary: *, Authorization) are always honoured. Mirrors nginx's
	// proxy_cache_valid. Zero disables the fallback.
	TTLDefault   time.Duration `yaml:"ttl_default,omitempty" json:"ttl_default,omitempty"`
	StaleIfError time.Duration `yaml:"stale_if_error,omitempty" json:"stale_if_error,omitempty"`
	// TTLOverride, when > 0, forces bouine's internal TTL regardless of the
	// upstream's freshness headers — the upstream headers are still forwarded
	// unaltered, decoupling bouine's storage lifetime from what a downstream
	// CDN should observe. RFC 9111 boolean directives (no-store, private,
	// no-cache, must-revalidate, proxy-revalidate) are always respected; only
	// the numeric freshness lifetime is replaced. Error responses (>= 400) are
	// exempt and keep the negative-caching ladder (origin explicit freshness
	// > negative_ttl > heuristic > ttl_default) so an override never pins errors
	// fresh beyond policy (ADR-0059). Zero = honour the upstream.
	TTLOverride time.Duration `yaml:"ttl_override,omitempty" json:"ttl_override,omitempty"`
	// DownstreamFreshness controls whether bouine synthesizes CDN-Cache-Control
	// (RFC 9213) on client-facing serves so a downstream CDN (e.g. Cloudflare)
	// cannot trust content beyond bouine's clock (ADR-0063). "passthrough"
	// (default): headers forwarded byte-for-byte. "sync": fresh carries public,
	// max-age=<TTL-Age>; sanctioned SWR/SIE stale mirrors public, max-age=0,
	// stale-while-revalidate=<window remaining>; grace and max-stale clamp to
	// strict public, max-age=0; fills carry min(origin effective max-age, bouine
	// final TTL) plus the origin's qualitative revalidation directives.
	// Cache-Control itself is never mutated (ADR-0011). Caveats (runbook 58):
	// Cloudflare Cache Rules with Edge Cache TTL or set_cache_control override
	// the synthesized header; Always Online zones ignore stale-while-revalidate
	// (degrades to strict, never unsafe).
	DownstreamFreshness DownstreamFreshness `yaml:"downstream_freshness,omitempty" json:"downstream_freshness,omitempty"`
	// MaxObjectSize, when > 0, skips caching for responses whose body exceeds
	// it — the response is still proxied, only storage is skipped (prevents
	// large downloads evicting useful entries). Zero = no limit.
	MaxObjectSize ByteSize `yaml:"max_object_size,omitempty" json:"max_object_size,omitempty"`
	// MaxResponseBytes is a hard limit on response body bytes buffered in
	// memory during an upstream fetch; exceeded aborts the fetch (502).
	// Unlike MaxObjectSize (skips storage only), this prevents the allocation
	// that causes OOM. Zero (default) applies a safe built-in limit (4 MiB).
	MaxResponseBytes ByteSize `yaml:"max_response_bytes,omitempty" json:"max_response_bytes,omitempty"`
	// MaxVariants caps distinct Vary variants stored per primary key on this
	// route; at the cap, further variant storage is skipped and
	// vary_cap_hits_total increments — requests keep being proxied, only
	// caching is affected. Guards against Vary explosion (RFC 9110 §12.5.5).
	// Zero (default) applies the built-in 2048. Negative rejected; no upper
	// bound, and the cap itself cannot be disabled.
	MaxVariants int `yaml:"max_variants,omitempty" json:"max_variants,omitempty"`
	// FetchTimeout bounds the total time for an origin fetch (header + body);
	// exceeded aborts the fetch and the client gets 502 (or stale under
	// stayin-alive). It is the per-route origin timeout: it overrides the
	// pool-wide connect.response_header_timeout for this route, enforced
	// verbatim. Zero (unset) inherits the pool's
	// connect.response_header_timeout (default 30s) instead of the built-in
	// 60s fetch default. Must be strictly below the data plane's safety-net
	// WriteTimeout (5 minutes, config.maxFetchTimeout) or the write deadline
	// can fire mid-fetch and abort the client connection first.
	FetchTimeout time.Duration `yaml:"fetch_timeout,omitempty" json:"fetch_timeout,omitempty"`
	// FetchWaitTimeout bounds how long a foreground miss may wait for a
	// pool-level origin-fetch semaphore slot (connect.max_concurrent_fetches)
	// before shedding (503 + Retry-After with no stale object, stale content
	// with one); zero applies the 100ms default, negative rejected. Independent
	// of fetch_timeout, which bounds the fetch itself and starts only after the
	// slot is acquired.
	FetchWaitTimeout time.Duration `yaml:"fetch_wait_timeout,omitempty" json:"fetch_wait_timeout,omitempty"`
	// MaxStreamingBufferBytes caps the total bytes held in live streaming tee
	// buffers across concurrent miss-fetches on this route; exceeded, new
	// cacheable misses fall back to synchronous buffering (streamMissBuffered)
	// so the SetBodyStreamWriter callback cannot pin unbounded memory during
	// slow-origin events. Zero (default) derives from GOMEMLIMIT at startup
	// (7% of the soft memory limit; 64 MiB built-in fallback).
	MaxStreamingBufferBytes ByteSize `yaml:"max_streaming_buffer_bytes,omitempty" json:"max_streaming_buffer_bytes,omitempty"`
	// RefreshMaxRPS caps background refresh fetches per second per route; at
	// the cap, pending refreshes defer with jittered backoff rather than drop.
	// Zero (default) = no rate limit. Requires refresh_before_expiry. Range 0
	// or 1–10000.
	RefreshMaxRPS int `yaml:"refresh_max_rps,omitempty" json:"refresh_max_rps,omitempty"`
	// RefreshMarginPercent controls when the background refresh fires, as a
	// percentage of TTL; default 10 (fire at 90% of TTL). Range 1-50.
	RefreshMarginPercent int `yaml:"refresh_margin_percent,omitempty" json:"refresh_margin_percent,omitempty"`
	// RefreshConcurrency bounds concurrent background refresh fetches per
	// route; default 8, zero uses the default. Range 1-64.
	RefreshConcurrency int `yaml:"refresh_concurrency,omitempty" json:"refresh_concurrency,omitempty"`
	// RefreshTimeout is the max duration for one background refresh fetch;
	// default 10s. Range 5s-120s.
	RefreshTimeout       time.Duration `yaml:"refresh_timeout,omitempty" json:"refresh_timeout,omitempty"`
	StaleWhileRevalidate time.Duration `yaml:"stale_while_revalidate,omitempty" json:"stale_while_revalidate,omitempty"`
	// SWROverride, when > 0, forces the stale-while-revalidate window stamped
	// onto stored objects regardless of what the upstream sends — the SWR
	// sibling of TTLOverride (ADR-0011, and its own ADR-0083). stale_while_revalidate
	// is only a default (an origin directive always wins over it); SWROverride
	// exists to bound bouine's own stale window without touching the origin.
	// Like TTLOverride it governs content responses only (status < 400; errors
	// keep the origin's directives and the negative-caching ladder, ADR-0059)
	// and is not jittered — the value is an operator bound and jittering could
	// serve past the configured window. Takes precedence over both the origin
	// directive and stale_while_revalidate. Zero = today's semantics (origin
	// swr wins when present, the default applies when absent).
	SWROverride time.Duration `yaml:"swr_override,omitempty" json:"swr_override,omitempty"`
	// NegativeTTL is the route's negative-caching policy, written as one key
	// with two forms — `negative_ttl: 30s` (shorthand expanding to the default
	// error set 404/405/410/501) or `negative_ttl: {404: 1m, 5xx: 10s, 410: 0}`
	// (per-status map mirroring Cloudflare's "Cache TTL by status code": keys
	// are one error status or a class ("4xx", "5xx"), exact codes in 400-599
	// only — 2xx/3xx rejected; an exact code shadows its class for the
	// "blanket + exception" idiom; zero explicitly disables caching for that
	// status). Applies only when the origin sends no explicit freshness and
	// outranks ttl_default and heuristics for the statuses it covers; RFC 9111
	// blocking directives (no-store, private, Set-Cookie, ...) still win.
	NegativeTTL NegativeTTLConfig `yaml:"negative_ttl,omitempty" json:"negative_ttl,omitempty"`
	// RefreshMinScore is the minimum refresh priority score for re-scheduling
	// after a background refresh; the score is staleHits × obj.BodySize from
	// the previous TTL window, weighting the decision by object size (a 4 MB
	// object with 1 hit outranks a 512 B object with 100 hits). Zero disables
	// the score gate; when both refresh_min_hits and refresh_min_score are
	// set, both gates must pass. Requires refresh_before_expiry and
	// refresh_min_hits > 0.
	RefreshMinScore int64 `yaml:"refresh_min_score,omitempty" json:"refresh_min_score,omitempty"`
	// RefreshBeforeExpiry enables proactive background conditional
	// revalidation: a timer fires at TTL - margin performing a conditional
	// fetch (If-None-Match / If-Modified-Since) — 304 refreshes the TTL in
	// place (the object never expires, clients always hit), 200 replaces it.
	// Requires caching enabled; objects with TTL < 5s are not scheduled; error
	// statuses covered by negative_ttl are never refreshed — proactively
	// re-fetching an origin already returning errors would amplify the outage.
	RefreshBeforeExpiry bool `yaml:"refresh_before_expiry,omitempty" json:"refresh_before_expiry,omitempty"`
	// RefreshReactiveFirst switches the initial TTL window from proactive to
	// reactive refresh: new objects are not scheduled; if accessed while
	// stale, SWR revalidates them and the popularity gate decides whether to
	// promote them to proactive refresh for subsequent windows. Requires
	// refresh_before_expiry, stale_while_revalidate > 0, and refresh_min_hits > 0.
	RefreshReactiveFirst bool `yaml:"refresh_reactive_first,omitempty" json:"refresh_reactive_first,omitempty"`
	// StayinAlive enables emergency stale mode: when the upstream is
	// unreachable or returns 5xx, serve the cached object regardless of how
	// long ago it expired. The TTL reaper also withholds this route's expired
	// entries while its origin pool has no healthy target, so the promise
	// survives outages longer than TTL + SWR + SIE (ADR-0051). Full protection
	// requires a passive or active health signal on the pool — without one
	// the reaper keeps its normal schedule (load-time warning emitted).
	// Inheritable from route_defaults.cache.stayin_alive (issue #934): routes
	// that set the field themselves keep their value (see stayinAliveSet).
	StayinAlive bool `yaml:"stayin_alive,omitempty" json:"stayin_alive,omitempty"`
	// stayinAliveSet records that StayinAlive was explicitly set on this route
	// (YAML key present), so the route_defaults merge can distinguish "unset"
	// from "explicitly false" (issue #934). Not serialized; set by RouteCache's
	// UnmarshalYAML.
	stayinAliveSet bool `yaml:"-" json:"-"`
	// Compression is the per-route edge-compression policy: on a cacheable fill
	// whose origin response is identity-encoded and eligible, bouine compresses
	// the body to the negotiated Accept-Encoding bucket coding before storing.
	// Disabled by default; the cache-hit path is never touched. See
	// docs/plans/edge-compression.md.
	Compression CompressionConfig `yaml:"compression,omitempty" json:"compression,omitempty"`
}

// CompressionConfig is the routes.*.cache.compression block: opt-in fill-path
// compression of identity-encoded origin responses into the negotiated
// Accept-Encoding bucket (br | zstd | gzip). The stored variant keeps the
// existing variant key (the bucket is already in it); hits are served verbatim.
//
//nolint:govet // fieldalignment: fields follow the config-file order
type CompressionConfig struct {
	// Enabled turns fill-path compression on for this route; default false
	// (passthrough, store as the origin produced).
	Enabled bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// Encodings restricts which bucket codings may be produced, e.g.
	// [zstd, gzip] when no brotli encoder is deployed; empty = every coding
	// the build supports. Validated against {br, zstd, gzip}.
	Encodings []string `yaml:"encodings,omitempty" json:"encodings,omitempty"`
	// ContentTypes is the media-type allow-list matched against the essence
	// (type/subtype, parameters stripped) of the origin Content-Type,
	// case-insensitively; a trailing "/*" is a wildcard. Required when Enabled
	// is true.
	ContentTypes []string `yaml:"content_types,omitempty" json:"content_types,omitempty"`
	// MinSize is the minimum identity body size worth compressing; smaller
	// bodies are proxied as-is and never stored compressed. Default 1024.
	MinSize ByteSize `yaml:"min_size,omitempty" json:"min_size,omitempty"`
	// MaxSize caps the identity body size eligible for compression and
	// storage; larger bodies still stream (compressed when eligible) to the
	// filling client but are never stored. Default 1 MiB, hard-capped at 1 MiB
	// by validation so one fill cannot pin unbounded memory.
	MaxSize ByteSize `yaml:"max_size,omitempty" json:"max_size,omitempty"`
}

// Disabled reports whether the route's cache is explicitly off: only
// enabled: false disables it — nil and true keep the cache.
func (rc RouteCache) Disabled() bool {
	return rc.Enabled != nil && !*rc.Enabled
}

// RouteKey configures cache key construction for a route.
type RouteKey struct {
	// IncludeHost controls whether the request Host participates in the primary
	// cache key: nil (absent) and true keep today's scheme|host|path|query|method
	// form; explicitly false omits the host segment so the same URL+query resolves
	// to one entry under any Host (requests still forward with their original
	// Host; only key computation changes). A pointer because the default is true.
	// Use only on routes whose origin is provably host-blind (no redirects,
	// absolute Location/links, or host-keyed flags): collapsing two hosts the
	// origin serves differently is a wrong-body bug, not a miss. Must be
	// identical across all cluster nodes serving the route (a divergent node
	// splits ring ownership — same hazard class as exclude_headers /
	// include_headers); combining it with match.host is rejected.
	IncludeHost *bool `yaml:"include_host,omitempty" json:"include_host,omitempty"`
	// StripQueryParams removes the listed query parameter names from the cache
	// key (the parameters are still forwarded upstream), preventing
	// tracking/analytics params (utm_source, fbclid, ...) from fragmenting the
	// cache. Cluster hazard (issue #951 decision 7): this alters the PRIMARY
	// key, which drives consistent-hash ring ownership — the value must be
	// identical across all cluster nodes serving the route (a divergent node
	// splits ownership: silent miss storms, no wrong body). The config-reload
	// key-form gate refuses a change unless every live peer acks.
	StripQueryParams []string `yaml:"strip_query_params,omitempty" json:"strip_query_params,omitempty"`
	// ExcludeHeaders removes the listed request header names from the
	// Vary-based variant key; the headers are still forwarded upstream and the
	// origin's Vary response header is left intact — only key computation skips
	// them. Use to prevent per-request headers (X-Request-ID, X-Trace-ID) from
	// fragmenting the cache when the origin includes them in Vary. Cluster
	// hazard (issue #951 decision 7): like include_headers, alters the key form
	// and must be identical across all cluster nodes serving the route (ring
	// ownership / variant resolution diverge otherwise; peer gates fail safe —
	// miss, never a wrong body). The config-reload key-form gate refuses a
	// change unless every live peer acks.
	ExcludeHeaders []string `yaml:"exclude_headers,omitempty" json:"exclude_headers,omitempty"`
	// IncludeHeaders adds the listed request header names to the Vary-based
	// variant key exactly as if the origin had listed them in Vary (the
	// effective Vary is the union with the response's Vary field names, never a
	// replacement); a header absent from the request hashes as an empty value
	// (one variant), matching RFC 9111. Use when the origin varies by a header
	// but does not — or cannot — send Vary. Each entry must be a single RFC 9110
	// §5.1 header name (one comma-free token; comparisons on the trimmed
	// entry); validation rejects "*", whitespace-only or non-token entries,
	// case-insensitive duplicates, entries also in exclude_headers (an excluded
	// header force-included would collapse variants), and more than 16 entries.
	// Must be identical across all cluster nodes serving the route (same hazard
	// class as exclude_headers).
	IncludeHeaders []string `yaml:"include_headers,omitempty" json:"include_headers,omitempty"`
	// CookiePresence lists cookie names whose PRESENCE participates in the
	// variant key (cache.key.cookie_presence, issue #768): each name contributes
	// one bit — present or absent, never the value (values are PII and would
	// explode the variant space; the CDN equivalent is check_presence). Use when
	// the origin renders different content depending on whether a
	// consent/analytics/A/B cookie exists while all value-spellings share one
	// variant. The bits multiply the stored variant count (N names = up to 2^N
	// combinations per key); capped at 16 (same as include_headers) — prefer
	// listing only cookies the origin reads. max_variants bounds the total (a
	// Put over the cap is refused, never a wrong variant served). Names must be
	// valid RFC 6265 §4.1.1 tokens, unique case-insensitively. Mutually
	// exclusive with bypass_on_cookie_names and bypass_on_cookie (a bypassed
	// request never reaches the cache, so keying it is dead config). Like
	// include_headers: identical across all cluster nodes serving the route, or
	// nodes store/resolve variants under different keys (peer gates fail safe —
	// miss, never a wrong body).
	CookiePresence []string `yaml:"cookie_presence,omitempty" json:"cookie_presence,omitempty"`
	// CookieValues lists cookie names whose VALUE participates in the variant
	// key (cache.key.cookie_values, issue #870) — the Cloudflare
	// `cache_key.custom_key.cookie.include` equivalent (cookie_presence is
	// check_presence). Each listed name contributes its trimmed value (RFC 6265
	// §5.2) hashed into the synthetic x-bouine-cookie-values Vary field. Use when
	// the origin renders per-value content (locale, currency, experiment) and the
	// value space is small and operator-known; a session-ID-valued cookie here
	// is a hit-ratio killer (one variant per value). Distinct values are
	// unbounded (unlike presence's 2^N): the list is capped at 4 names, and
	// max_variants still bounds stored variants per key (a Put over the cap is
	// refused, never a wrong variant; VaryDrift and the dashboard insight
	// surface sustained refusals). Values are PII: they exist only inside the
	// transient variant-key hash input — never stored, logged, in metrics
	// labels, or admin output (threat-model T06). Canonicalization is pinned
	// for cluster agreement (ADR-0072): case-insensitive name match over every
	// Cookie line (the §4.2 "; "-joined value), value trimmed of OWS and kept
	// case-sensitive, the LAST occurrence of a duplicate listed name wins (RFC
	// 6265 §5.4 — browsers send longer-path cookies first), absent/empty hashes
	// as the empty value (one variant, RFC 9111). A name must not appear in both
	// cookie_values and cookie_presence (ambiguous — rejected); neither list
	// combines with bypass_on_cookie / bypass_on_cookie_names (bypassed requests
	// never reach the cache); listing "cookie" in include_headers alongside
	// either list is rejected (the lists are the sanctioned single-keying path,
	// T06). Must be identical across all cluster nodes serving the route, or
	// nodes store/resolve variants under different keys (peer gates fail safe —
	// miss, never a wrong body).
	CookieValues []string `yaml:"cookie_values,omitempty" json:"cookie_values,omitempty"`
	// KeepQueryParams, when non-empty, restricts the cache key to only these
	// query parameters (all others excluded). Mutually exclusive with
	// strip_query_params and strip_query_prefix. Equivalent to Varnish
	// qs.keep(). Cluster hazard: primary-key field, same warning as
	// strip_query_params (issue #951 decision 7).
	KeepQueryParams []string `yaml:"keep_query_params,omitempty" json:"keep_query_params,omitempty"`
	// StripQueryPrefix strips query params whose names start with any of these
	// prefixes ("strip all utm_* / fb_* / _ga" without enumerating every
	// variant); capped at 16 entries. Cluster hazard: primary-key field, same
	// warning as strip_query_params (issue #951 decision 7).
	StripQueryPrefix []string `yaml:"strip_query_prefix,omitempty" json:"strip_query_prefix,omitempty"`
	// StripEmptyParams removes query params with empty values
	// (?foo=&bar=1 -> ?bar=1); does NOT apply to keep_query_params
	// (allowlisted params are always kept, even empty). Cluster hazard:
	// primary-key field, same warning as strip_query_params (issue #951
	// decision 7).
	StripEmptyParams bool `yaml:"strip_empty_params,omitempty" json:"strip_empty_params,omitempty"`
	// DedupQueryParams keeps only the first value for duplicate query params
	// (?a=2&a=1 -> ?a=2); "first" is first in request order (matches Varnish
	// qs.unique()); values are NOT sorted when enabled. Cluster hazard:
	// primary-key field, same warning as strip_query_params (issue #951
	// decision 7).
	DedupQueryParams bool `yaml:"dedup_query_params,omitempty" json:"dedup_query_params,omitempty"`
	// VerbatimEncoding selects how the Accept-Encoding request header
	// participates in the cache key (docs/architecture.md §3.3). false
	// (default, bucket): the value is reduced to the negotiated coding (zstd >
	// br > gzip by q-value; absent/unacceptable -> identity) and origin-bound
	// requests carry the canonical token, so all clients accepting the same
	// best coding share one variant. true (verbatim): the raw value is
	// lowercased+sorted (pre-bucketing behavior) and forwarded unchanged — use
	// only when the origin varies bodies by the full AE string; it re-fragments
	// the variant space. Must be identical across all cluster nodes serving the
	// route (peer gates fail safe — miss, never a wrong body).
	VerbatimEncoding bool `yaml:"verbatim_encoding,omitempty" json:"verbatim_encoding,omitempty"`
}

// RouteRequest is the per-route request-side rewrite block.
type RouteRequest struct {
	HeaderSet map[string]string `yaml:"header_set,omitempty" json:"header_set,omitempty"`
	// StripPrefix removes this path prefix from the request URL before
	// forwarding upstream; the cache key uses the original path so different
	// routes with the same stripped path don't collide. Must start with "/"
	// when non-empty. Mutually exclusive with path_rewrite.
	StripPrefix string `yaml:"strip_prefix,omitempty" json:"strip_prefix,omitempty"`
	// PathRewrite is a regex path rewrite applied to the origin-bound request
	// URI (nginx `rewrite ... break` / Varnish regsub equivalent); mutually
	// exclusive with strip_prefix. See PathRewriteConfig.
	PathRewrite PathRewriteConfig `yaml:"path_rewrite,omitempty" json:"path_rewrite,omitempty"`
	// HeaderRemove removes the listed request headers from the origin-bound
	// fetch.
	HeaderRemove []string `yaml:"header_remove,omitempty" json:"header_remove,omitempty"`
	// Forwarded injects client-identity headers on the origin-bound fetch
	// (issue #769); off by default, requires a pool.
	Forwarded ForwardedConfig `yaml:"forwarded,omitempty" json:"forwarded,omitempty"`
}

// ForwardedConfig is the per-route client-identity forwarding block
// (request.forwarded, issue #769). Injection happens at origin-bound request
// construction only — miss, invalidating proxy, bypass, revalidate, background
// revalidate/refresh, shed refill, and streaming fetches — never on the
// cache-hit path, never into the cache key, never into the stored RequestInfo
// headers (threat-model T06: headers participate in keying ONLY via Vary or
// cache.key.include_headers). Spoofing model (T04): a client-supplied
// X-Forwarded-For is untrusted — bouine appends its immediate peer's address
// and never parses existing entries; X-Forwarded-Proto and X-Forwarded-Host
// are SET (bouine is authoritative about what it received). The YAML value
// accepts four shapes (the negative_ttl dual-form precedent): `forwarded:
// standard` (preset), `forwarded: [client_ip, proto]` (token list),
// `forwarded: false` (opt-out, kills a route_default), and `forwarded:
// {client_ip: true, max_append: 10}` (full mapping); all decode to this one
// struct, so downstream never sees a second representation. Unstable.
type ForwardedConfig struct {
	// ClientIP appends the address of bouine's immediate peer to any existing
	// X-Forwarded-For chain (append-only, never rewritten).
	ClientIP bool `yaml:"client_ip,omitempty" json:"client_ip,omitempty"`
	// Proto sets X-Forwarded-Proto to the scheme bouine received the request
	// on ("https" on a TLS listener, "http" otherwise) — not the scheme used
	// towards the origin.
	Proto bool `yaml:"proto,omitempty" json:"proto,omitempty"`
	// Host sets X-Forwarded-Host to the Host header bouine received, replacing
	// any client-supplied value: it tells multi-host origins which hostname was
	// requested and matters wherever the outbound Host is rewritten to a pool
	// target.
	Host bool `yaml:"host,omitempty" json:"host,omitempty"`
	// Via appends "1.1 bouine" to any existing Via chain (RFC 9110 §7.6.3) for
	// loop detection, complementing the internal Bouine-Hop hop limit.
	Via bool `yaml:"via,omitempty" json:"via,omitempty"`

	// form records which YAML shape the block was written in, so the
	// route_defaults merge knows whether this value replaces, combines with,
	// or opts out of the inherited default (see mergeRouteDefaults).
	// Unexported; zero on programmatically built configs. Grouped with the
	// flags so the struct stays one machine word of bools + one int
	// (fieldalignment).
	form forwardedForm
	// inherited marks a value wholly supplied by route_defaults, so validation
	// can distinguish "the operator asked for forwarded headers on a static
	// route" (error) from "a default landed on a static route" (silently
	// ignored, see mergeRouteDefaults).
	inherited bool

	// MaxAppend caps the entries kept in the X-Forwarded-For and Via chains
	// after bouine's append: the rightmost (nearest, most recent) entries are
	// kept, and the chain also stays under the 8 KiB per-header cap
	// (threat-model T37) by dropping the oldest. 0 = DefaultForwardedMaxAppend
	// (5); range 1..64.
	MaxAppend int `yaml:"max_append,omitempty" json:"max_append,omitempty"`
}

// forwardedForm is the YAML shape a ForwardedConfig was decoded from; it
// drives the route_defaults merge semantics.
type forwardedForm uint8

const (
	// forwardedFormUnset: block absent (or programmatically built). Inherits
	// route_defaults wholesale when all fields are zero; a non-zero value is
	// treated as forwardedFormExact so the merge never clobbers programmatic
	// values.
	forwardedFormUnset forwardedForm = iota
	// forwardedFormOff: written as `forwarded: false` or `none` — the explicit
	// opt-out: nothing inherited, nothing injected.
	forwardedFormOff
	// forwardedFormExact: a preset or token list — the flags are the complete
	// set; only max_append can still be inherited.
	forwardedFormExact
	// forwardedFormMerge: the mapping form — flags OR with the route_defaults
	// flags (a false field means "not set here"); dropping a single default
	// flag requires the token-list form.
	forwardedFormMerge
)

// Forwarded token names for the list form, and preset names for the scalar
// form; tokens map 1:1 to the struct's header flags.
const (
	// ForwardedTokenClientIP enables X-Forwarded-For appending.
	ForwardedTokenClientIP = "client_ip"
	// ForwardedTokenProto enables X-Forwarded-Proto.
	ForwardedTokenProto = "proto"
	// ForwardedTokenHost enables X-Forwarded-Host.
	ForwardedTokenHost = "host"
	// ForwardedTokenVia enables Via.
	ForwardedTokenVia = "via"

	// ForwardedPresetStandard enables all four headers — the shape an
	// edge-fronted origin wants.
	ForwardedPresetStandard = "standard"
	// ForwardedPresetNone disables the block — the explicit opt-out.
	ForwardedPresetNone = "none"
)

// ForwardedStandard returns the "standard" preset programmatically (tests,
// SDK): every header on, max_append left to validation's defaulting. The
// single construction path for the preset — the YAML scalar form decodes
// through it too, so the two can never disagree.
func ForwardedStandard() ForwardedConfig {
	return ForwardedConfig{
		ClientIP: true,
		Proto:    true,
		Host:     true,
		Via:      true,
		form:     forwardedFormExact,
	}
}

// RouteDefaults holds defaults merged into every route before validation,
// so blocks that would otherwise repeat on every route are declared once;
// the merge is field-scoped and form-aware (see mergeRouteDefaults in
// loader.go). Unstable.
type RouteDefaults struct {
	// Cache holds cache-side defaults. Mergeable today: bypass_on_user_agent,
	// downstream_freshness, key.cookie_values, and stayin_alive; other
	// RouteCache fields are rejected here at decode (strict mode), same
	// rationale as Request. Declared before Request (fieldalignment: it carries
	// the block's only slice).
	Cache RouteDefaultsCache `yaml:"cache,omitempty" json:"cache,omitempty"`
	// Request holds request-side defaults. Only forwarded is mergeable;
	// other RouteRequest fields are rejected here at decode (strict mode) so
	// their merge semantics are designed when needed, not inherited by
	// accident.
	Request RouteDefaultsRequest `yaml:"request,omitempty" json:"request,omitempty"`
}

// RouteDefaultsRequest is the request half of route_defaults — a distinct
// type from RouteRequest on purpose: sharing the type would silently accept
// every route field under route_defaults, including ones with no defined
// merge semantics (lists, regexes, static roots).
type RouteDefaultsRequest struct {
	// Forwarded is the request.forwarded default inherited by every route that
	// does not opt out. See ForwardedConfig for the shapes and
	// mergeRouteDefaults for the precedence rules.
	Forwarded ForwardedConfig `yaml:"forwarded,omitempty" json:"forwarded,omitempty"`
}

// RouteDefaultsCache is the cache half of route_defaults — a distinct type
// from RouteCache for the same reason as RouteDefaultsRequest: sharing the
// type would silently accept every cache field before its merge semantics
// are designed.
type RouteDefaultsCache struct {
	// Key holds cache-side key defaults (issue #870). Only cookie_values is
	// mergeable today; other RouteKey fields are rejected here at decode
	// (strict mode), same rationale as the rest of RouteDefaultsCache. Declared
	// first (fieldalignment: the block's only nested struct with a slice).
	Key RouteDefaultsKey `yaml:"key,omitempty" json:"key,omitempty"`
	// DownstreamFreshness is the cache.downstream_freshness default (ADR-0063),
	// so a CDN-fronted deployment declares the mode once; a route's own value
	// replaces it (`passthrough` is the explicit opt-out — no empty-form escape
	// hatch for an enum). Both pool and static routes inherit (consumed by
	// every cache handler); the enum is validated at route_defaults' own path
	// before the merge. Declared before BypassOnUserAgent (fieldalignment:
	// slice goes after string).
	DownstreamFreshness DownstreamFreshness `yaml:"downstream_freshness,omitempty" json:"downstream_freshness,omitempty"`
	// BypassOnUserAgent is the cache.bypass_on_user_agent default (issue #771,
	// ADR-0055), so a layered deployment declares its verified-bot bypass
	// patterns once. Pool routes without their own list inherit wholesale; a
	// route's own list replaces it (never a union); an explicit empty list
	// (`bypass_on_user_agent: []`) opts out. Static routes inherit nothing
	// (pool routes only); patterns validated at route_defaults' own path
	// before the merge.
	BypassOnUserAgent []string `yaml:"bypass_on_user_agent,omitempty" json:"bypass_on_user_agent,omitempty"`
	// StayinAlive is the cache.stayin_alive default (issue #934, ADR-0011 /
	// ADR-0051): true gives every route that did not set the field itself
	// emergency stale mode; a route that sets it explicitly (true or false)
	// keeps its own value (unset-vs-false tracked by stayinAliveSet, so
	// `route_defaults: true` + route-level `stayin_alive: false` is a real
	// opt-out). Static routes inherit too (consumed by every cache handler).
	// Declared after the slice field (fieldalignment).
	StayinAlive bool `yaml:"stayin_alive,omitempty" json:"stayin_alive,omitempty"`
}

// RouteDefaultsKey is the key half of route_defaults.cache — a distinct type
// from RouteKey for the same reason as RouteDefaultsCache: sharing the type
// would silently accept every key field before its merge semantics are
// designed.
type RouteDefaultsKey struct {
	// CookieValues is the cache.key.cookie_values default (issue #870), so a
	// deployment keys every route on the same locale/currency/experiment
	// cookies. Routes without their own cookie_values inherit wholesale; a
	// route's own list replaces it (never a union); an explicit empty list
	// (`cookie_values: []`) opts out. Names validated at route_defaults' own
	// path before the merge; conflicts that only exist post-merge (a route's
	// cookie_presence overlapping the default's names, bypass knobs) are
	// reported at the route's path by per-route validation.
	CookieValues []string `yaml:"cookie_values,omitempty" json:"cookie_values,omitempty"`
}

// DefaultForwardedMaxAppend is the X-Forwarded-For / Via chain cap applied
// when request.forwarded.max_append is unset: five entries cover the
// realistic hop count (client → edge → bouine → origin) while staying well
// inside the per-header 8 KiB budget even with IPv6-with-port entries.
const DefaultForwardedMaxAppend = 5

// MaxForwardedAppend is the upper bound for request.forwarded.max_append —
// a larger cap only bloats every origin-bound request header (the per-header
// 8 KiB budget would clamp it anyway).
const MaxForwardedAppend = 64

// PathRewriteConfig is the per-route regex path rewrite. The pattern is
// compiled once at startup (Go RE2 — linear time, no backtracking) and
// applied to every origin-bound request URI for this route: miss, bypass,
// revalidation, background refresh, and streaming fetches. The cache key, ban
// matching, purges, and every client-facing surface keep the original (public)
// path — the same contract as strip_prefix. Only the first match is replaced
// (nginx semantics), and the query string is never matched or modified.
// Unstable.
type PathRewriteConfig struct {
	// Match is the RE2 pattern applied to the path part of the request URI —
	// use capture groups (`(.*)`) referenced from Replace (`$1`); anchors are
	// the operator's choice, exactly like nginx rewrite. Capped at
	// MaxPathRewritePatternBytes. Raw control bytes (CR, LF, NUL, ...) are
	// rejected at validation (request paths cannot carry them; escaped forms
	// like `\x0d` stay legal — they simply never match a path). Required.
	Match string `yaml:"match,omitempty" json:"match,omitempty"`
	// Replace is the replacement template substituted for the first
	// Replace is the replacement template substituted for the first match.
	// `$1`, `$2`, ... reference capture groups (`$0` = whole match), `(?P<name>...)`
	// groups as `$name`; `$name` grabs the longest word-run that follows, so
	// write `${1}x` for "group 1 plus literal x" — `$1x` references a group named
	// "1x". Every reference must resolve against the pattern's groups: an
	// out-of-range index, leading-zero index (`$01`), or unknown name is
	// rejected, because Go's Expand would otherwise silently expand it to "".
	// Raw bytes that cannot appear in a request-target (control bytes, space,
	// '?', '#') are rejected too — the query string is never modified by the
	// template, and those bytes could only corrupt the origin request.
	// Config-file notes: ${VAR} interpolation only applies to env-var-shaped
	// names, so `${1}x` loads as written; a braced `${name}` collides with env
	// interpolation when an env var of that name is set — escape as `$${name}`;
	// a literal dollar is `$$`, written `$$$$` in a config file. Capped at
	// MaxPathRewritePatternBytes. Required. The rewritten path must start with
	// "/" — a relative result would corrupt the origin request line, so the
	// rewrite is skipped at runtime instead (the origin sees the original path).
	Replace string `yaml:"replace,omitempty" json:"replace,omitempty"`
}

// MaxPathRewritePatternBytes bounds the match pattern and replacement
// template: rewrites are route configuration, not user input — 512 B leaves
// room for a dozen labeled groups while keeping the compiled program and
// per-route config small enough to audit by eye.
const MaxPathRewritePatternBytes = 512

// MaxRoutePathPatternBytes bounds the match.path RE2 pattern — same rationale
// as MaxPathRewritePatternBytes (route configuration, not user input); the
// cap keeps the compiled program and per-request match work auditable
// (issue #772).
const MaxRoutePathPatternBytes = 512

// RouteResponse is the per-route response-side header rewrite block.
type RouteResponse struct {
	HeaderSet    map[string]string `yaml:"header_set,omitempty" json:"header_set,omitempty"`
	HeaderRemove []string          `yaml:"header_remove,omitempty" json:"header_remove,omitempty"`
}

// CloudflareConfig configures Cloudflare Cache API invalidation propagation.
//
//nolint:govet // fieldalignment: field order is wire-stable: declaration order drives the canonical YAML/JSON marshal that resolvedConfigSHA256 hashes (rolling-upgrade hash stability)
type CloudflareConfig struct {
	// Async controls whether CF propagation blocks the admin response; defaults
	// to true (response returns immediately, CF invalidation fires in a
	// background goroutine). async: false waits for CF confirmation (~50–300 ms
	// extra latency).
	Async *bool `yaml:"async,omitempty" json:"async,omitempty"`
	// ZoneID is the Cloudflare zone identifier (non-secret; visible in the
	// dashboard URL); required when propagation is enabled.
	ZoneID string `yaml:"zone_id,omitempty" json:"zone_id,omitempty"`
	// APIToken must have the "Cache Purge" permission for this zone; inject
	// via the CF_API_TOKEN environment variable, never hardcode.
	APIToken string `yaml:"api_token,omitempty" json:"api_token,omitempty"`
	// APITokens is an optional list of extra API tokens for rate-limit
	// spreading: when non-empty the client rotates across all tokens (including
	// APIToken) to multiply the effective rate limit budget. Inject via
	// CF_API_TOKENS (comma-separated).
	APITokens []string `yaml:"api_tokens,omitempty" json:"api_tokens,omitempty"`
	// Retry configures the dead-letter queue for failed purges: failed items are
	// enqueued and retried with exponential backoff, surviving transient
	// outages without losing invalidations. An item is retried on its own,
	// outside the batcher, so its attempts are bounded by MaxRetries and only
	// the attempts that reached the API count.
	Retry CDNRetryConfig `yaml:"retry,omitempty" json:"retry,omitempty"`
	// Circuit configures the circuit breaker protecting against cascading
	// failures during CF API outages: it opens after N consecutive failures,
	// failing fast instead of wasting resources on a known-down API.
	Circuit CDNCircuitConfig `yaml:"circuit,omitempty" json:"circuit,omitempty"`
	// Batch configures purge batching and deduplication to reduce CF API call
	// volume: with MaxBatchSize > 0, individual purges coalesce into batched,
	// deduplicated calls; 0 (default) is passthrough (immediate individual
	// calls).
	Batch CDNBatchConfig `yaml:"batch,omitempty" json:"batch,omitempty"`
	// Timeout for individual CF API calls (default 10s).
	Timeout time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	// Propagate controls which bouine operations forward to Cloudflare.
	Propagate CDNPropagation `yaml:"propagate,omitempty" json:"propagate,omitempty"`
}

// CDNBatchConfig configures the batching of purge items into single API calls.
type CDNBatchConfig struct {
	// MaxBatchSize is the largest number of items held back to send them in
	// one API call; a batch that reaches it is sent at once. 0 disables
	// batching and sends every item as it comes.
	MaxBatchSize int `yaml:"max_batch_size,omitempty" json:"max_batch_size,omitempty"`
	// MaxWait is the max time an item waits before a flush triggers; default
	// 500ms when 0 and batching is enabled. A bucket flushes every MaxWait, so
	// an item waits less when it arrives just before the next flush.
	MaxWait time.Duration `yaml:"max_wait,omitempty" json:"max_wait,omitempty"`
	// MaxPending is the largest number of items a batch holds; an item past it
	// is refused and counted `batch_full`, so a CDN that answers slowly bounds
	// what piles up behind it. Default 10000 when 0.
	MaxPending int `yaml:"max_pending,omitempty" json:"max_pending,omitempty"`
}

// CDNCircuitConfig configures the circuit breaker in front of the purge API.
type CDNCircuitConfig struct {
	// Enabled controls whether the circuit breaker is active.
	Enabled bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// FailureThreshold is the number of consecutive failures before the
	// circuit opens; default 5 when 0.
	FailureThreshold int `yaml:"failure_threshold,omitempty" json:"failure_threshold,omitempty"`
	// OpenTimeout is how long the circuit stays open before probing; default
	// 30s when 0.
	OpenTimeout time.Duration `yaml:"open_timeout,omitempty" json:"open_timeout,omitempty"`
	// HalfOpenMaxCalls is the number of probe calls in half-open state;
	// default 1 when 0.
	HalfOpenMaxCalls int `yaml:"half_open_max_calls,omitempty" json:"half_open_max_calls,omitempty"`
}

// CDNRetryConfig configures the queue that retries the purge items the API did not take.
type CDNRetryConfig struct {
	// Enabled controls whether the retry queue is active.
	Enabled bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// MaxQueueSize is the max items the retry queue holds; when full, new
	// failed items are dropped. Default 1000 when 0.
	MaxQueueSize int `yaml:"max_queue_size,omitempty" json:"max_queue_size,omitempty"`
	// MaxRetries is the max retry attempts per item; default 3 when 0.
	MaxRetries int `yaml:"max_retries,omitempty" json:"max_retries,omitempty"`
	// BaseDelay is the initial retry delay, growing exponentially; default 1s
	// when 0.
	BaseDelay time.Duration `yaml:"base_delay,omitempty" json:"base_delay,omitempty"`
	// MaxDelay caps the exponential backoff; default 30s when 0.
	MaxDelay time.Duration `yaml:"max_delay,omitempty" json:"max_delay,omitempty"`
}

// Settings returns the part of the Cloudflare block that every CDN provider shares.
func (c CloudflareConfig) Settings() CDNSettings {
	return CDNSettings{
		Async:     c.Async,
		Retry:     c.Retry,
		Circuit:   c.Circuit,
		Batch:     c.Batch,
		Propagate: c.Propagate,
	}
}

// FastlyConfig configures Fastly purge API invalidation propagation. A refresh is a soft
// purge on Fastly; path and host bans have no Fastly equivalent and are not forwarded.
//
//nolint:govet // fieldalignment: field order is wire-stable: declaration order drives the canonical YAML/JSON marshal that resolvedConfigSHA256 hashes (rolling-upgrade hash stability)
type FastlyConfig struct {
	// Async controls whether Fastly propagation blocks the admin response;
	// defaults to true. async: false waits for the Fastly API.
	Async *bool `yaml:"async,omitempty" json:"async,omitempty"`
	// ServiceID is the Fastly service identifier (non-secret); required when
	// propagation is enabled.
	ServiceID string `yaml:"service_id,omitempty" json:"service_id,omitempty"`
	// APIToken must be allowed to purge the service; inject via the
	// FASTLY_API_TOKEN environment variable, never hardcode. Fastly limits purges
	// per customer, so extra tokens would buy nothing and none are accepted.
	APIToken string `yaml:"api_token,omitempty" json:"api_token,omitempty"`
	// Retry configures the queue of failed Fastly purges.
	Retry CDNRetryConfig `yaml:"retry,omitempty" json:"retry,omitempty"`
	// Circuit configures the circuit breaker protecting against cascading
	// failures during Fastly API outages.
	Circuit CDNCircuitConfig `yaml:"circuit,omitempty" json:"circuit,omitempty"`
	// Batch configures purge batching: keys are sent up to 256 per API call;
	// every URL costs one call whatever the batch size, so batching only
	// removes duplicates for URLs. 0 (default) is passthrough.
	Batch CDNBatchConfig `yaml:"batch,omitempty" json:"batch,omitempty"`
	// Timeout for individual Fastly API calls (default 10s).
	Timeout time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	// Propagate controls which bouine operations forward to Fastly.
	Propagate CDNPropagation `yaml:"propagate,omitempty" json:"propagate,omitempty"`
}

// Settings returns the part of the Fastly block that every CDN provider shares.
func (c FastlyConfig) Settings() CDNSettings {
	return CDNSettings{
		Async:     c.Async,
		Retry:     c.Retry,
		Circuit:   c.Circuit,
		Batch:     c.Batch,
		Propagate: c.Propagate,
	}
}

// CDNSettings is the part of a CDN provider block that does not depend on the provider.
type CDNSettings struct {
	// Async lets the provider's API be called from a background goroutine, so the admin
	// response does not wait for it. Nil (omitted) and true both mean asynchronous.
	Async *bool
	// Propagate selects which bouine operations are forwarded.
	Propagate CDNPropagation
	Retry     CDNRetryConfig
	Circuit   CDNCircuitConfig
	Batch     CDNBatchConfig
}

// IsAsync reports whether propagation runs in the background: a nil Async and true both say so.
func (s CDNSettings) IsAsync() bool {
	return s.Async == nil || *s.Async
}

// CDNPropagation selects which bouine invalidation operations are forwarded to a CDN.
type CDNPropagation struct {
	// URLScheme pins the scheme of the URLs bouine derives for a data-plane
	// write. A CDN keys its cache on the URL it served, so when a
	// TLS-terminating proxy stands between the CDN and bouine the scheme bouine
	// sees differs from the one clients used, and every purge addresses a
	// cache entry that does not exist. One of "" / "auto" (keep the scheme
	// bouine received), "http", "https".
	URLScheme string `yaml:"url_scheme,omitempty" json:"url_scheme,omitempty"`
	// Purge forwards URL purges (POST /v1/purge).
	Purge bool `yaml:"purge,omitempty" json:"purge,omitempty"`
	// Ban forwards bans (POST /v1/ban).
	Ban bool `yaml:"ban,omitempty" json:"ban,omitempty"`
	// Refresh forwards soft purges (POST /v1/refresh).
	Refresh bool `yaml:"refresh,omitempty" json:"refresh,omitempty"`
	// Writes forwards data-plane invalidations (POST/PUT/DELETE, RFC 9111
	// §4.4); off by default: every authenticated write triggers one purge,
	// so enable the provider's batch settings alongside it under write-heavy
	// traffic.
	Writes bool `yaml:"writes,omitempty" json:"writes,omitempty"`
}

// TracingConfig configures OTel trace export.
type TracingConfig struct {
	// Endpoint is the OTLP/HTTP collector, e.g. "http://otel-collector:4318";
	// empty disables tracing (no-op).
	Endpoint     string  `yaml:"endpoint,omitempty" json:"endpoint,omitempty"`
	ServiceName  string  `yaml:"service_name,omitempty" json:"service_name,omitempty"`
	SamplingRate float64 `yaml:"sampling_rate,omitempty" json:"sampling_rate,omitempty"`
}

// AdminConfig controls admin API security.
type AdminConfig struct {
	// Token is the bearer token required on all admin write endpoints; empty
	// generates a random token at startup and logs it as a WARN so operators
	// are forced to notice it.
	Token string `yaml:"token,omitempty" json:"token,omitempty"`
	// ProxyPeerCIDRs lists peer IPs/CIDRs allowed to authenticate with the
	// X-Forwarded-Authorization header (requests arriving through the
	// Kubernetes API-server services/proxy subresource, whose Authorization
	// header the API server owns and strips); empty (default) disables
	// forwarded-credential auth entirely.
	ProxyPeerCIDRs []string `yaml:"proxy_peer_cidrs,omitempty" json:"proxy_peer_cidrs,omitempty"`
	// MaxBatchSize caps the URLs accepted in one POST /v1/purge/batch; zero
	// (default) applies the built-in 1000.
	MaxBatchSize int `yaml:"max_batch_size,omitempty" json:"max_batch_size,omitempty"`
	// MaxBodyBytes caps the request body for admin write endpoints (POST);
	// zero (default) applies a 1 MiB limit. The write-to-owner peer RPC
	// (/v1/peer/put) is exempt — bounded by the cluster wire limit
	// (api.MaxPeerObjectBytes) instead.
	MaxBodyBytes int `yaml:"max_body_bytes,omitempty" json:"max_body_bytes,omitempty"`
	// RateLimitPerSecond caps write requests per second on the admin API; zero
	// (default) disables rate limiting.
	RateLimitPerSecond int `yaml:"rate_limit_per_second,omitempty" json:"rate_limit_per_second,omitempty"`
	// PprofEnabled enables net/http/pprof handlers under /debug/pprof/* on the
	// admin port; the routes are auth-exempt and the admin port is expected to
	// be network-isolated in production. Default false.
	PprofEnabled bool `yaml:"pprof_enabled,omitempty" json:"pprof_enabled,omitempty"`
	// DrainDuration is how long the /drain endpoint blocks before returning —
	// used by the K8s preStop httpGet hook to keep the pod alive while
	// kube-proxy deregisters it; zero defaults to 10s.
	DrainDuration time.Duration `yaml:"drain_duration,omitempty" json:"drain_duration,omitempty"`
	// IdleTimeout is the keep-alive idle timeout for admin-server connections,
	// including cluster peer RPCs (/v1/peer/*); zero defaults to 300s so idle
	// peer connections survive quiet periods. Peer clients MUST configure
	// cluster.peer_max_idle_conn_duration below this value so they close idle
	// connections first, or the first peer RPC on a server-reaped connection
	// fails EOF/broken pipe (validatePeerFetchConfig enforces the ordering).
	IdleTimeout time.Duration `yaml:"idle_timeout,omitempty" json:"idle_timeout,omitempty"`
}

// ByteSize is a typed size in bytes parsed from strings like "2Go" or
// "512Mo", implemented as int64 so it composes with stdlib arithmetic.
// Stable surface — the YAML representation is what matters.
type ByteSize int64

// Package config loads, validates, and exposes the bouine YAML
// configuration tree. It is the single source of truth for runtime
// settings (listeners, TLS, upstream pools, storage, cluster, routes).
//
// Additive changes only — removing or renaming a field requires a
// major version bump.
package config

import "time"

// Config is the root of the bouine configuration tree.
//
// Stable.
type Config struct {
	// GOGC controls the Go GC trigger percentage. nil defers to the
	// GOGC env var (Go default 100). A value of -1 disables the
	// percentage-based trigger entirely, relying solely on GOMEMLIMIT.
	// Raising GOGC (e.g. 200) reduces GC frequency at the cost of higher
	// transient heap usage. Safe to raise when GOMEMLIMIT is set, since
	// the soft memory limit acts as a hard cap.
	GOGC *int `yaml:"gogc,omitempty" json:"gogc,omitempty"`
	// Listen controls every network listener. Empty addresses disable
	// the corresponding listener.
	Listen Listen `yaml:"listen,omitempty" json:"listen,omitempty"`
	// TLS configures the data-plane TLS handshake. The control-plane
	// admin listener has its own minimal TLS hook (see internal/admin).
	TLS TLS `yaml:"tls,omitempty" json:"tls,omitempty"`
	// Tracing configures OpenTelemetry span export. Empty endpoint = no-op.
	Tracing TracingConfig `yaml:"tracing,omitempty" json:"tracing,omitempty"`
	// UpstreamPools declares the origin / backend pools that routes
	// reference by name.
	UpstreamPools []UpstreamPool `yaml:"upstream_pools,omitempty" json:"upstream_pools,omitempty"`
	// Routes are matched in declaration order; the first match wins.
	Routes []Route `yaml:"routes,omitempty" json:"routes,omitempty"`
	// Metrics configures observability axes derived from the request
	// Host. Empty = no traffic classes (all requests fall into the
	// "unclassified" label value; the metric shape is unchanged).
	// Grouped with the slice fields so the GC-scan region stays
	// contiguous (fieldalignment).
	Metrics MetricsConfig `yaml:"metrics,omitempty" json:"metrics,omitempty"`
	// RouteDefaults is merged into every route before validation
	// (see mergeRouteDefaults), so per-route blocks that repeat across
	// routes can be declared once. Mergeable today: request.forwarded,
	// cache.bypass_on_user_agent, cache.downstream_freshness,
	// cache.key.cookie_values, and cache.stayin_alive; other fields are
	// rejected at decode so their merge semantics get designed when
	// they are needed, not inherited by accident. Unstable. Sits with
	// the slice-typed fields (fieldalignment: the block carries a
	// slice once cache defaults exist).
	RouteDefaults RouteDefaults `yaml:"route_defaults,omitempty" json:"route_defaults,omitempty"`
	// Admin controls the admin API security settings.
	Admin AdminConfig `yaml:"admin,omitempty" json:"admin,omitempty"`
	// Cluster controls peer discovery and fan-out.
	Cluster Cluster `yaml:"cluster,omitempty" json:"cluster,omitempty"`
	// Cloudflare configures optional invalidation propagation to the
	// downstream Cloudflare CDN. When zone_id and api_token are set,
	// purge/ban/refresh operations are forwarded to the CF edge.
	Cloudflare CloudflareConfig `yaml:"cloudflare,omitempty" json:"cloudflare,omitempty"`
	// Storage controls the hot + warm tiers.
	Storage Storage `yaml:"storage,omitempty" json:"storage,omitempty"`
	// URLRingSampleRate controls 1-in-N sampling for the dashboard URL
	// ring buffer. Default 0 = record every non-HIT request. A value of
	// 100 records 1 in 100, reducing sync.Map overhead under high miss
	// rates. Set to 1 to record every call (debug mode).
	URLRingSampleRate int `yaml:"url_ring_sample_rate,omitempty" json:"url_ring_sample_rate,omitempty"`
	// Experimental holds opt-in features that are not yet stable.
	// Fields default to off (zero value) and must be explicitly enabled.
	Experimental ExperimentalConfig `yaml:"experimental,omitempty" json:"experimental,omitempty"`

	// Warnings holds non-fatal advisories produced by Validate (config
	// is valid but likely not what the operator intended). Not serialized:
	// recomputed on every Load/Parse. Populated only by Validate.
	Warnings []*FieldError `yaml:"-" json:"-"`
}

// MetricsConfig configures data-plane metric axes that need
// operator-declared inputs (see ADR-0047).
type MetricsConfig struct {
	// TrafficClasses declares named traffic populations distinguished
	// by the request Host. Declaration order is precedence. Capped at
	// 8 classes, each with at most 64 host patterns (validated). The
	// reserved name "unclassified" is rejected — it is the fallback
	// for requests matching no class.
	TrafficClasses []TrafficClass `yaml:"traffic_classes,omitempty" json:"traffic_classes,omitempty"`
}

// TrafficClass is one named traffic population matched by host
// patterns. Class names carry no semantics — the csr/ssr-style meaning
// is a deployment convention.
type TrafficClass struct {
	// Name is the Prometheus traffic_class label value: lowercase
	// identifier, unique across classes, never the reserved
	// "unclassified".
	Name string `yaml:"name" json:"name"`
	// Hosts holds the glob host patterns: an exact host, leading
	// "*." (suffix match), or trailing ".*"/"*" (prefix match); a
	// "*" anywhere else is a config error, as is a bare "*" (it would
	// match every host and dead-config every later class).
	Hosts []string `yaml:"hosts" json:"hosts"`
}

// ExperimentalConfig holds opt-in experimental features.
type ExperimentalConfig struct {
	// H1FastPath is retired: the custom HTTP/1.1 parser that bypasses
	// fasthttp's pooled *fasthttp.RequestCtx machinery on cache hits is
	// now the default path and always enabled when a cache-enabled route
	// exists. The key is still accepted (strict parse keeps working for
	// pre-promotion configs) but is ignored — there is no opt-out.
	// Retirement logged at startup when set. See ADR-0069.
	H1FastPath bool `yaml:"h1_fast_path,omitempty" json:"h1_fast_path,omitempty"`

	// H1FastPeerPath is retired: on a local cache miss the H1 fast path
	// now always asks the key's ring owner before falling through to the
	// slow path (issue #636) — the same owner-first peer fetch the slow
	// path has always performed in strong mode. The key is still
	// accepted but is ignored; the branch wires whenever a cluster runs
	// in strong mode. Retirement logged at startup when set. See
	// ADR-0069.
	H1FastPeerPath bool `yaml:"h1_fast_peer_path,omitempty" json:"h1_fast_peer_path,omitempty"`

	// ConfigReload enables POST /v1/config/reload (bouine config
	// reload, issue #817): re-parse and validate the config file,
	// apply the hot-appliable subset (the hot-config knobs)
	// atomically, and report the fields that need a restart. Parse or
	// validation failure leaves the running config untouched.
	// Default false; phase 2 (route table and pool target swap) lands
	// separately under the same flag.
	ConfigReload bool `yaml:"config_reload,omitempty" json:"config_reload,omitempty"`
}

// Listen enumerates the listener addresses. Empty strings disable.
type Listen struct {
	// TCPFastOpen enables Linux TCP_FASTOPEN on data-plane listeners.
	// nil defaults to disabled; set true to opt in (no-op on other
	// platforms).
	TCPFastOpen *bool `yaml:"tcp_fast_open,omitempty" json:"tcp_fast_open,omitempty"`
	// TCPDeferAccept enables Linux TCP_DEFER_ACCEPT on data-plane
	// listeners. nil defaults to true on Linux and no-op elsewhere.
	TCPDeferAccept *bool `yaml:"tcp_defer_accept,omitempty" json:"tcp_defer_accept,omitempty"`
	// ReusePort enables SO_REUSEPORT on data-plane listeners, creating
	// N parallel accept loops (one per GOMAXPROCS) for better connection
	// distribution under high load. nil defaults to true on Linux, false
	// on other platforms (macOS/BSD have different SO_REUSEPORT semantics).
	ReusePort *bool  `yaml:"reuse_port,omitempty" json:"reuse_port,omitempty"`
	HTTP      string `yaml:"http,omitempty" json:"http,omitempty"`
	HTTPS     string `yaml:"https,omitempty" json:"https,omitempty"`
	Admin     string `yaml:"admin,omitempty" json:"admin,omitempty"`
	Cluster   string `yaml:"cluster,omitempty" json:"cluster,omitempty"`
	// MaxConnections caps simultaneously open data-plane connections.
	// Zero disables the limit.
	MaxConnections int `yaml:"max_connections,omitempty" json:"max_connections,omitempty"`
	// IdleTimeout is the keep-alive idle timeout for data-plane
	// connections: how long a connection with no in-flight request is
	// kept open before bouine closes it. It applies to both the
	// fasthttp listener and the H1 fast-path parser so the two stay in
	// sync (previously a hard-coded 120s duplicated in three places).
	// Zero applies a 120s built-in default. When an upstream proxy or
	// LB sits in front of bouine, keep its keep-alive idle timeout
	// below this so the upstream closes idle connections first;
	// otherwise bouine may close a connection mid-reuse and the
	// upstream logs "upstream prematurely closed connection". Note
	// that idle keep-alive connections still hold a
	// Listen.MaxConnections slot.
	IdleTimeout time.Duration `yaml:"idle_timeout,omitempty" json:"idle_timeout,omitempty"`
	// ReadTimeout bounds how long reading a single request's header and
	// body may take, per request. It is the slowloris defense for
	// clients that drip-feed bytes; it is NOT an end-to-end request
	// deadline (origin fetches are bounded by fetch_timeout). Zero
	// applies a 30s built-in default. Must be less than the data-plane
	// safety-net WriteTimeout (5 minutes).
	ReadTimeout time.Duration `yaml:"read_timeout,omitempty" json:"read_timeout,omitempty"`
	// MaxRequestBody caps the body of one request on the data-plane
	// listeners, in bytes. Larger requests are answered with 413. Zero
	// applies a 4 MiB built-in default.
	MaxRequestBody ByteSize `yaml:"max_request_body,omitempty" json:"max_request_body,omitempty"`
}

// TLSVersion is the minimum TLS protocol version accepted on the
// data-plane listener. Values are the wire strings used in
// tls.min_version; the zero value means the documented default
// (TLSVersion1_2).
type TLSVersion string

const (
	// TLSVersion1_2 is TLS 1.2, the minimum supported version (AGENTS.md §6).
	TLSVersion1_2 TLSVersion = "1.2"
	// TLSVersion1_3 is TLS 1.3.
	TLSVersion1_3 TLSVersion = "1.3"
)

// TLS configures the data-plane TLS handshake. Multiple certs are
// supported via SNI; the first matching cert wins.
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

// EvictionAlgorithm selects a cache eviction policy for the storage
// tiers. Values are the wire strings used in the
// storage.*_eviction_algorithm config fields; the zero value means the
// documented default (EvictionSieve).
type EvictionAlgorithm string

const (
	// EvictionSieve uses the SIEVE visited-bit sweep.
	EvictionSieve EvictionAlgorithm = "sieve"
	// EvictionCachaner uses SIEVE with a 3-bit frequency counter that
	// gives hot objects up to 7 second chances (vs SIEVE's 1) before
	// eviction.
	EvictionCachaner EvictionAlgorithm = "cachaner"
)

// DownstreamFreshness selects how client-facing serves communicate
// freshness to a downstream CDN (ADR-0063). Values are the wire
// strings used in routes.*.cache.downstream_freshness; the zero value
// means the documented default (DownstreamFreshnessPassthrough).
type DownstreamFreshness string

const (
	// DownstreamFreshnessPassthrough forwards headers byte-for-byte as
	// today (ADR-0011); the downstream CDN's clock may outlive
	// bouine's.
	DownstreamFreshnessPassthrough DownstreamFreshness = "passthrough"
	// DownstreamFreshnessSync synthesizes CDN-Cache-Control (RFC 9213)
	// on every client-facing serve class so no downstream cache trusts
	// content beyond bouine's own clock: fresh serves carry
	// max-age=<TTL-Age>, sanctioned stale serves mirror
	// max-age=0,stale-while-revalidate=<window remaining>, and fills
	// carry min(origin effective max-age, bouine final TTL).
	// Cache-Control itself is never mutated. See ADR-0063 for the
	// behavior matrix and per-CDN portability (Cloudflare is the design
	// target; Fastly caps at the origin's clock via Age subtraction;
	// bunny.net is inert).
	DownstreamFreshnessSync DownstreamFreshness = "sync"
)

// Storage controls embedded hot + warm tiers. Phase 2+.
type Storage struct {
	// EvictionAlgorithm selects the eviction policy for both tiers.
	// "" and EvictionSieve (the default) use the SIEVE visited-bit
	// sweep. This is the shared default; per-tier fields below
	// override it. See the EvictionAlgorithm type for the supported
	// values and their semantics.
	EvictionAlgorithm EvictionAlgorithm `yaml:"eviction_algorithm,omitempty" json:"eviction_algorithm,omitempty"`
	// WarmEvictionAlgorithm overrides the eviction policy for the warm
	// tier only. When non-empty, it takes precedence over
	// EvictionAlgorithm. Accepts the same values.
	WarmEvictionAlgorithm EvictionAlgorithm `yaml:"warm_eviction_algorithm,omitempty" json:"warm_eviction_algorithm,omitempty"`
	WarmDir               string            `yaml:"warm_dir,omitempty" json:"warm_dir,omitempty"`
	// HotEvictionAlgorithm overrides the eviction policy for the hot
	// tier only. When non-empty, it takes precedence over
	// EvictionAlgorithm. Accepts the same values.
	HotEvictionAlgorithm EvictionAlgorithm `yaml:"hot_eviction_algorithm,omitempty" json:"hot_eviction_algorithm,omitempty"`
	// WarmSyncInterval controls how often the hot→warm background sync
	// runs. Default 60s (applied when warm_dir is set and the field is
	// zero). Set to -1 to explicitly disable the sync loop. Only
	// effective when warm_dir is configured.
	WarmSyncInterval time.Duration `yaml:"warm_sync_interval,omitempty" json:"warm_sync_interval,omitempty"`
	// CompactStartupDelay delays the first compaction check after
	// startup. Compaction scans all segments and can take seconds with
	// millions of keys — running it during startup (when WAL replay,
	// cluster join, and initial traffic compete for I/O) causes probe
	// timeouts and CrashLoopBackOff. Default 5 minutes. 0 means use the
	// default. Set to -1 to start compaction immediately.
	CompactStartupDelay time.Duration `yaml:"compact_startup_delay,omitempty" json:"compact_startup_delay,omitempty"`
	// MinFreeDisk is the minimum free disk space (in bytes) to maintain
	// on the warm-tier filesystem. When free space drops below this,
	// compaction is triggered immediately and warm promotion is paused.
	// Zero means no filesystem-level monitoring (backward compatible).
	// This is defense-in-depth alongside WarmMaxDiskBytes: the latter
	// catches bouine's own disk growth, while MinFreeDisk catches
	// external growth (orphaned PVCs, other workloads).
	MinFreeDisk ByteSize `yaml:"min_free_disk,omitempty" json:"min_free_disk,omitempty"`
	// WarmPreallocate, when non-zero, pre-creates segment files at
	// startup totaling this size. The warm store operates as a circular
	// buffer: when all pre-allocated segments are full, the oldest sealed
	// segment is evicted and overwritten. This eliminates disk
	// amplification from append-only segments. Zero means create segments
	// on demand (backward compatible, subject to disk amplification).
	WarmPreallocate ByteSize `yaml:"warm_preallocate,omitempty" json:"warm_preallocate,omitempty"`
	// CompactInterval controls how often the warm-tier compaction check
	// runs. Default 30m (applied when warm_dir is set and the field is
	// zero). Set to -1 to disable periodic compaction (not recommended —
	// dead bytes accumulate without bound).
	CompactInterval time.Duration `yaml:"compact_interval,omitempty" json:"compact_interval,omitempty"`
	// BodyThreshold controls the hot/warm admission boundary during
	// normal operation. Objects with BodySize > this value are written
	// to warm on every Put (with fsync). Objects below this value are
	// written to warm only by the background sync loop. Default 64 KiB.
	// Set to 0 to write all objects to warm on every Put (high disk I/O).
	BodyThreshold ByteSize `yaml:"body_threshold,omitempty" json:"body_threshold,omitempty"`
	HotMaxBytes   ByteSize `yaml:"hot_max_bytes,omitempty" json:"hot_max_bytes,omitempty"`
	// WarmSyncBatchSize caps the number of entries written to warm per
	// sync cycle. Default 5000. When the hot working set exceeds this,
	// entries are rotated across cycles.
	WarmSyncBatchSize int `yaml:"warm_sync_batch_size,omitempty" json:"warm_sync_batch_size,omitempty"`
	// WALSyncInterval controls the async WAL fsync batching interval.
	// Default 100ms. Entries are enqueued to a bounded channel and
	// fsynced in batches by a background goroutine. Set to -1 for
	// synchronous mode (per-entry fsync, same as pre-ADR-0024 behavior).
	// Only effective when warm_dir is configured. See ADR-0024.
	WALSyncInterval time.Duration `yaml:"wal_sync_interval,omitempty" json:"wal_sync_interval,omitempty"`
	// WarmMaxDiskBytes caps the total physical disk usage of warm-tier
	// segment files (live + dead bytes). Unlike WarmMaxBytes which limits
	// logical bytes in the index, this limits actual disk consumption.
	// When exceeded, compaction is triggered immediately. Zero means
	// unlimited (backward compatible).
	WarmMaxDiskBytes ByteSize `yaml:"warm_max_disk_bytes,omitempty" json:"warm_max_disk_bytes,omitempty"`
	// CheckpointInterval controls how often a snapshot + WAL truncate
	// checkpoint runs. Default 5m. 0 means use the default. Set to -1
	// to disable periodic checkpointing (WAL grows until compaction).
	// Shorter intervals = faster restart but more background I/O.
	CheckpointInterval time.Duration `yaml:"checkpoint_interval,omitempty" json:"checkpoint_interval,omitempty"`
	// CheckpointWALThreshold triggers a checkpoint when the WAL entry
	// count exceeds this value, regardless of the interval. Bounds WAL
	// replay time on unclean restart. Default 100000.
	CheckpointWALThreshold int64 `yaml:"checkpoint_wal_threshold,omitempty" json:"checkpoint_wal_threshold,omitempty"`
	// SegmentCacheSize caps the number of concurrently open segment
	// file descriptors in the warm tier. 0 means auto (min(segCount,
	// 256)). -1 means unlimited (no eviction, all segments stay open).
	// When the cache is full and a new segment is opened, the least-
	// recently-accessed segment with zero in-flight readers is closed.
	SegmentCacheSize int `yaml:"segment_cache_size,omitempty" json:"segment_cache_size,omitempty"`
	// TombstoneQueueSize controls the buffer size of the hot→warm
	// tombstone channel. When the buffer fills, tombstones are dropped
	// (the on-disk tombstone still guarantees durability via segment scan;
	// the WAL delete is a fast-replay optimization). Default 65536.
	// Increasing this reduces drops under bursty eviction pressure.
	TombstoneQueueSize int `yaml:"tombstone_queue_size,omitempty" json:"tombstone_queue_size,omitempty"`
	// TombstoneDrainInterval controls how often the dedicated drain
	// goroutine flushes the tombstone and warm-evict queues to the warm
	// tier + WAL. Default 1s. 0 means use the default. Set to -1 to
	// disable the dedicated drain goroutine (drains only on the warm
	// sync cycle, which may cause drops under sustained eviction).
	TombstoneDrainInterval time.Duration `yaml:"tombstone_drain_interval,omitempty" json:"tombstone_drain_interval,omitempty"`
	// WarmMaxEntries caps the warm-tier index size in entries. Zero means
	// derive from GOMEMLIMIT (see WarmMaxEntriesRatio). A positive value
	// overrides the derived limit. Negative means unlimited.
	WarmMaxEntries int64    `yaml:"warm_max_entries,omitempty" json:"warm_max_entries,omitempty"`
	WarmMaxBytes   ByteSize `yaml:"warm_max_bytes,omitempty" json:"warm_max_bytes,omitempty"`
	// HotMmapSlab enables the mmap'd slab allocator for hot store body
	// bytes. When true, bodies are allocated from mmap'd regions instead
	// of Go heap, reducing GC pressure. Default false (Go heap).
	HotMmapSlab bool `yaml:"hot_mmap_slab,omitempty" json:"hot_mmap_slab,omitempty"`
}

// ClusterMode is the cluster consistency model. Values are the wire
// strings used in cluster.mode; the zero value means the documented
// default (ClusterModeStrong).
type ClusterMode string

// Cluster consistency modes. The mode controls how cache keys are
// distributed across nodes and how invalidations propagate.
const (
	// ClusterModeStrong shards keys via consistent hash ring; peer fetch on
	// miss; 1 copy per key; invalidation via HTTP fan-out + gossip.
	ClusterModeStrong ClusterMode = "strong"
	// ClusterModeEventual caches locally with no peer fetch; N independent
	// copies; invalidation via gossip only (eventual consistency).
	ClusterModeEventual ClusterMode = "eventual"
)

// maxHandoffQueueDepth is the upper bound for cluster.handoff_queue_depth.
// Each slot costs a pointer + message header in memberlist's per-peer
// linked list; 1<<20 × 50 peers ≈ 50 M entries worst case.
// Keep in sync with cluster.MaxHandoffQueueDepth.
const maxHandoffQueueDepth = 1 << 20 // 1,048,576

// Cluster controls peer membership and fan-out. The cluster is enabled
// when Listen.Cluster is non-empty; there is no separate enabled flag.
type Cluster struct {
	// PeerTCPFastOpen enables the client side of TCP Fast Open
	// (TCP_FASTOPEN_CONNECT) on peer-bound dials (peer fetch, peer put,
	// and invalidation broadcast): with a kernel-cached TFO cookie the
	// first RPC bytes ride in the SYN packet, saving one RTT on every
	// fresh peer connection. For bouine-to-bouine peer dials to use TFO
	// end-to-end, each peer's data-plane listeners must also enable
	// server-side TFO (listen.tcp_fast_open, also opt-in) and each
	// peer's kernel must allow server-side TFO (net.ipv4.tcp_fastopen
	// must include bit 2). Linux only (no-op elsewhere); nil defaults
	// to disabled — set true to opt in (requires a kernel that supports
	// the option, Linux 4.11+). Leads
	// the struct — a pure pointer before the string/slice fields — so
	// the GC scan prefix stays minimal (fieldalignment); YAML decode
	// order is unaffected.
	PeerTCPFastOpen *bool `yaml:"peer_tcp_fast_open,omitempty" json:"peer_tcp_fast_open,omitempty"`
	// TLS configures mTLS for peer-to-peer cluster communication.
	// When non-empty, peer-fetch and broadcast RPCs use TLS with client
	// certificates. Leave empty for plain HTTP (dev / single-node use).
	TLS ClusterTLS `yaml:"tls,omitempty" json:"tls,omitempty"`
	// NodeName overrides the hostname used for gossip membership. When
	// empty, defaults to os.Hostname(). Required when running multiple
	// nodes on the same host (e.g. integration tests).
	NodeName string `yaml:"node_name,omitempty" json:"node_name,omitempty"`
	// Mode determines the cluster consistency model. Accepted values:
	//   "strong"    — consistent hash ring, peer fetch on miss (default)
	//   "eventual"  — local cache, gossip invalidation, no peer fetch
	// Empty defaults to ClusterModeStrong for backward compatibility.
	Mode     ClusterMode `yaml:"mode,omitempty" json:"mode,omitempty"`
	Join     []string    `yaml:"join,omitempty" json:"join,omitempty"`
	HopLimit int         `yaml:"hop_limit,omitempty" json:"hop_limit,omitempty"`
	// JoinTimeout is the maximum time to wait for cluster join before
	// giving up. In strong mode, the pod stays not-ready if join fails
	// within this timeout. In eventual mode, the pod becomes ready and
	// continues retrying in the background. Default 120s. 0 means use
	// the default.
	JoinTimeout time.Duration `yaml:"join_timeout,omitempty" json:"join_timeout,omitempty"`
	// HandoffQueueDepth sets memberlist's HandoffQueueDepth — the
	// number of messages buffered per peer when the handler is busy.
	// The default (0) uses bouine's default of 4096, which is 4× the
	// memberlist upstream default of 1024. A burst of cache
	// invalidations can exceed the upstream default and cause message
	// drops; 4096 absorbs typical production bursts. Negative values
	// are rejected.
	HandoffQueueDepth int `yaml:"handoff_queue_depth,omitempty" json:"handoff_queue_depth,omitempty"`
	// PeerMaxConnsPerHost limits the number of HTTP/1.1 pipelined
	// connections per peer. With pipelining (PipelineClient), each
	// connection handles MaxPendingRequests concurrent in-flight
	// requests. Default 16, which with 16 pending requests gives 256
	// concurrent peer fetches per peer — doubling the old HTTP/2
	// capacity. Set to 1 to disable pipelining.
	PeerMaxConnsPerHost int `yaml:"peer_max_conns_per_host,omitempty" json:"peer_max_conns_per_host,omitempty"`
	// PeerMaxIdleConnDuration controls how long idle peer connections
	// are kept before closing. Default 120s. This MUST stay below the
	// peer's admin-server idle timeout (default 300s): the client must
	// close idle connections before the server reaps them, otherwise
	// the first request on a reaped connection fails with EOF or broken
	// pipe and the fetch falls back to origin. validatePeerFetchConfig
	// enforces the ordering against admin.idle_timeout.
	PeerMaxIdleConnDuration time.Duration `yaml:"peer_max_idle_conn_duration,omitempty" json:"peer_max_idle_conn_duration,omitempty"`
	// PeerFetchConcurrency bounds concurrent peer-fetch and peer-put
	// RPCs per node. The semaphore prevents memory blow-up during miss
	// fan-out (issue #133). Under strong-mode cluster traffic where most
	// hits are peer hits (non-owner pods fetch from the key owner), too
	// small a value queues requests behind in-flight fetches and adds
	// tail latency; the default of 64 keeps the semaphore off the
	// queueing knee (the 0.5.29 release-soak filing settled on 16,
	// later raised for less queueing of peer hits). Raise together with
	// peer_max_conns_per_host so the pipeline clients stay the binding
	// constraint. Zero applies the default (64); negative values and
	// values above 128 are rejected by validatePeerFetchConfig.
	PeerFetchConcurrency int `yaml:"peer_fetch_concurrency,omitempty" json:"peer_fetch_concurrency,omitempty"`
	// BanTTL is how long a lazy invalidation ban (purge, surrogate-key
	// or predicate ban) stays in the store's active ban list before the
	// reaper prunes it. RFC 9111 §4.4 invalidation only removes
	// responses that already existed when the invalidating request
	// arrives, so objects stored after the ban are naturally exempt and
	// the TTL only bounds how long PRE-ban copies
	// keep being rejected — and those are reclaimed by TTL expiry, the
	// reaper, and exempt refills anyway. The default (24h) is
	// conservative; external invalidation surrogate invalidations are safe at
	// minutes scale, which bounds the hit-ratio damage of an over-broad
	// ban (a typo currently poisons the hit ratio for the full window).
	// Zero applies the default; negative values and values below 1s are
	// rejected by validatePeerFetchConfig.
	BanTTL time.Duration `yaml:"ban_ttl,omitempty" json:"ban_ttl,omitempty"`
}

// ClusterTLS holds the mTLS configuration for cluster inter-node RPCs.
type ClusterTLS struct {
	// CABundle is the path to the CA certificate that signed all cluster
	// peer certificates. Required when TLS is enabled.
	CABundle string `yaml:"ca_bundle,omitempty" json:"ca_bundle,omitempty"`
	// CertFile is the path to this node's client certificate.
	CertFile string `yaml:"cert_file,omitempty" json:"cert_file,omitempty"`
	// KeyFile is the path to this node's private key.
	KeyFile string `yaml:"key_file,omitempty" json:"key_file,omitempty"`
}

// UpstreamPool is a named set of origin targets with a shared health
// policy and connect policy.
type UpstreamPool struct {
	Name    string   `yaml:"name,omitempty" json:"name,omitempty"`
	Targets []string `yaml:"targets,omitempty" json:"targets,omitempty"`
	// Connect leads Health so the pointer-bearing ConnectPolicy (its
	// TCPFastOpen) stays in the contiguous pointer block and the GC scan
	// prefix stays minimal (fieldalignment). YAML decode order is
	// unaffected.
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
	// EjectFor bounds how long a passively ejected target stays out
	// before the reaper restores it. Zero (default) applies a 30s
	// built-in default when consecutive_5xx is configured: without a
	// restore window, a transient error burst ejected single-target
	// pools for the process lifetime (no active probe, no restore
	// endpoint), turning one bad moment into a full miss outage until
	// restart. To disable automatic restore on a passive pool, set a
	// very long window — there is no eject-forever sentinel anymore.
	EjectFor time.Duration `yaml:"eject_for,omitempty" json:"eject_for,omitempty"`
}

// ConnectPolicy bounds dial behaviour and origin connection lifetimes.
type ConnectPolicy struct {
	// TCPFastOpen enables the client side of TCP Fast Open
	// (TCP_FASTOPEN_CONNECT) on origin-bound dials: with a kernel-cached
	// TFO cookie the first request bytes ride in the SYN packet, saving
	// one RTT on every fresh origin connection. Origins without
	// server-side TFO (net.ipv4.tcp_fastopen bit 2) never issue a
	// cookie, so the dial transparently falls back to the regular
	// handshake — there is no penalty for enabling it. Linux only
	// (no-op elsewhere); nil defaults to disabled — set true to opt
	// in (requires a kernel that supports the option, Linux 4.11+).
	// Leads the struct so the pointer fields
	// stay contiguous for the GC scan prefix (fieldalignment).
	TCPFastOpen *bool `yaml:"tcp_fast_open,omitempty" json:"tcp_fast_open,omitempty"`
	// Timeout bounds the TCP dial to an origin target. Zero applies a
	// 10s built-in default.
	Timeout time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	// KeepAlive is the TCP keep-alive probe interval on origin
	// connections. Zero applies a 30s built-in default.
	KeepAlive time.Duration `yaml:"keep_alive,omitempty" json:"keep_alive,omitempty"`
	// MaxConnections caps the number of concurrent connections per
	// upstream host (fasthttp.Client.MaxConnsPerHost). Zero applies a
	// 128 built-in default. This is per-host, not per-pool: a pool with
	// N targets gets N × MaxConnections. This is distinct from
	// Listen.MaxConnections, which caps total TCP connections to the
	// data plane.
	MaxConnections int `yaml:"max_connections,omitempty" json:"max_connections,omitempty"`
	// MaxIdleConnDuration is how long an idle pooled origin connection
	// is kept before closing (fasthttp.Client.MaxIdleConnDuration).
	// Zero applies a 90s built-in default. Keep this below any LB idle
	// timeout between bouine and the origin (e.g. AWS NLB 350s) so
	// bouine closes the connection first and never reuses one the LB
	// has already dropped.
	MaxIdleConnDuration time.Duration `yaml:"max_idle_conn_duration,omitempty" json:"max_idle_conn_duration,omitempty"`
	// ResponseHeaderTimeout bounds the time waiting for the origin's
	// response headers after the request is fully sent. Zero applies a
	// safe built-in default (30s). With the origin client no longer
	// carrying a client-level read cap, this knob doubles as the
	// per-route origin timeout default: every route on the pool that
	// does not set its own cache.fetch_timeout inherits this value as
	// its origin wait (header + body). It is the primary defence
	// against slow-origin resource exhaustion now that WriteTimeout is
	// 0 on the data plane. Must stay below the data plane's 5-minute
	// safety-net WriteTimeout (config.maxFetchTimeout).
	ResponseHeaderTimeout time.Duration `yaml:"response_header_timeout,omitempty" json:"response_header_timeout,omitempty"`
	// HedgeTimeout fires a duplicate request to the same pool when the
	// primary does not respond within this duration. Zero disables hedging.
	// Only applies to idempotent methods (GET, HEAD, OPTIONS).
	HedgeTimeout time.Duration `yaml:"hedge_timeout,omitempty" json:"hedge_timeout,omitempty"`
	// PreserveHost keeps the request's own Host header on the
	// origin-bound request instead of replacing it with the pool target.
	// The dial target is always the configured pool target — only the
	// wire-level Host header changes. Origins that derive behaviour
	// from the request Host (market/country selection, virtual-host
	// routing) need this; host-blind origins keep it off (default).
	// Host-agnostic cache keys (cache.key.include_host: false) remain
	// orthogonal: this changes the origin-bound header, not the key.
	PreserveHost bool `yaml:"preserve_host,omitempty" json:"preserve_host,omitempty"`
}

// Route declares a host/path match and its per-request behaviour.
// A route must specify exactly one of Pool or Static.Root — the former
// proxies to an upstream pool, the latter serves files from a local
// directory.
//
// config grouping (match, request, response, static, cache) rather
// than size order; the padding is irrelevant (routes swap hot under config reload, issue #951).
//
//nolint:govet // fieldalignment: fields follow the operator-facing
type Route struct {
	// Name is the human-readable route label used in Prometheus metrics and
	// the operator dashboard. Defaults to host:path_prefix when empty.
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
	// Root is the absolute path to the directory from which files are
	// served. Must be non-empty when the route has no Pool. Symlinks in
	// Root are resolved once at startup.
	Root string `yaml:"root,omitempty" json:"root,omitempty"`
	// Index files tried (in order) when the request path maps to a
	// directory. If none match, bouine returns 404. Entries must not
	// contain "/".
	Index []string `yaml:"index,omitempty" json:"index,omitempty"`
	// MaxFileSize is the per-file size cap. Files larger than this are
	// rejected with 413. Zero (default) applies a 10 MiB limit.
	MaxFileSize ByteSize `yaml:"max_file_size,omitempty" json:"max_file_size,omitempty"`
}

// RouteMatch is the predicate for selecting a route. Fields follow the
// operator-facing config-file order; the
// padding is irrelevant.
type RouteMatch struct {
	Host       string `yaml:"host,omitempty" json:"host,omitempty"`
	PathPrefix string `yaml:"path_prefix,omitempty" json:"path_prefix,omitempty"`
	// Path is an RE2 regular expression matched against the request
	// path (query excluded), e.g. `^/[a-z]{2}-[a-z]{2}/l/campaign-.*$`
	// (issue #772). Mutually exclusive with PathPrefix; must be
	// anchored (start `^`, end `$`); compiled once at startup so the
	// data plane never pays compile cost. Empty means no path
	// constraint. Validated by config.Validate.
	Path string `yaml:"path,omitempty" json:"path,omitempty"`
	// Methods restricts this route to the listed HTTP methods (e.g.
	// [GET, HEAD]). Empty means match all methods (default).
	// Methods are normalised to upper-case at parse time.
	Methods []string `yaml:"methods,omitempty" json:"methods,omitempty"`
}

// PathLabel returns the route's path predicate as a single display
// string: the RE2 pattern when Path is set, the path prefix otherwise.
// It feeds the auto-derived route name, the dashboard route tables, and
// the config insights, so every surface shows the predicate that
// actually selects the route.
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
	// per-user session state, ADR-0067) — are eligible for caching.
	//
	// Default (nil / false): either header in the response blocks caching
	// unconditionally, matching nginx's proxy_cache behaviour and
	// preventing session-state replay across users.
	//
	// When explicitly set to true: caching is permitted per RFC 9111
	// (explicit freshness), but both headers are stripped from the
	// stored object so subsequent cache HITs do not replay session
	// state intended for the first client.
	AllowSetCookie *bool `yaml:"allow_set_cookie,omitempty" json:"allow_set_cookie,omitempty"`
	// Enabled turns this route's cache off entirely (ADR-0074): every
	// safe-method request takes the BYPASS path decided once at boot (no
	// store lookup/write, no peer RPC, no in-flight sharing), with
	// X-Cache: BYPASS and the route's policies still applied. nil
	// (default) and true keep today's behavior on every route kind.
	// Validation rejects storage-side cache knobs as dead config on a
	// disabled route; there is no route_defaults form.
	Enabled *bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// BypassOnCookie, when true, routes any request carrying a
	// non-empty Cookie header entirely around the cache: no lookup,
	// no storage, no in-flight sharing (the Varnish `return (pass)`
	// equivalent for `req.http.Cookie`). Designed for personalized SSR
	// HTML behind a login session: the origin reads the request cookie
	// and renders per-user content, so such a response must never be
	// stored, never served to the requesting user, and never shared
	// in-flight with another concurrent request (ADR-0052 rationale
	// applied to cookies; ADR-0054 for the full contract).
	// Default (nil / false): cookied requests participate in the cache
	// normally per RFC 9111 — the cache-tests `other-cookie` optimal
	// case (serve a stored fresh response to a cookied request) keeps
	// passing.
	// The trigger is Cookie-header presence, not a name list: an
	// A/B or analytics cookie also bypasses; scope the flag per route
	// accordingly.
	BypassOnCookie *bool `yaml:"bypass_on_cookie,omitempty" json:"bypass_on_cookie,omitempty"`
	// BypassOnUserAgent lists User-Agent glob patterns that route the
	// request entirely around the cache (issue #771, ADR-0055): no
	// lookup, no storage, no in-flight sharing — the same contract as
	// bypass_on_cookie, triggered by the request's User-Agent instead.
	// Built for layered deployments (client → edge → bouine) where the
	// edge already bypasses its own cache for a verified crawler (e.g.
	// a shopping-feed bot that must see current product data); without
	// mirroring the rule here, bouine would serve its own stored copy
	// and silently defeat the edge rule's freshness intent.
	// Patterns are matched against the full User-Agent string,
	// case-insensitively; `*` is the only wildcard (matches any run of
	// bytes, including `/`); an exact pattern matches the whole string,
	// not a substring — use `*ShoppingFeedBot*` for substring
	// semantics. The User-Agent is client-controlled and spoofable: a
	// spoofed UA merely costs an origin fetch (same as a no-cache
	// request), never an invalidation (bypass ≠ purge; threat-model
	// T52). The check runs only on routes with patterns configured;
	// pattern-less routes pay a single nil check. Default (empty): no
	// UA-conditioned behavior, RFC 9111 semantics unchanged.
	BypassOnUserAgent []string `yaml:"bypass_on_user_agent,omitempty" json:"bypass_on_user_agent,omitempty"`
	// BypassOnCookieNames routes a request carrying any cookie whose
	// name is in this list entirely around the cache — the same
	// contract as bypass_on_cookie (no lookup, no storage, no
	// in-flight sharing), scoped to the listed names (issue #768).
	// Names are matched case-insensitively on the cookie-name token
	// only, never on values or substrings (RFC 6265 §4.1.1). Requests
	// carrying only unlisted cookies participate in the cache per
	// RFC 9111: the knob exists so ubiquitous analytics/consent
	// cookies do not force the blunt presence trigger.
	// Mutually exclusive with bypass_on_cookie (the presence trigger
	// is a strict superset — listing names under it is dead config).
	// Capped at 16 entries; empty entries and case-insensitive
	// duplicates are rejected.
	BypassOnCookieNames []string `yaml:"bypass_on_cookie_names,omitempty" json:"bypass_on_cookie_names,omitempty"`
	// Key controls cache key construction for this route.
	Key RouteKey `yaml:"key,omitempty" json:"key,omitempty"`
	// RefreshMinHits is the minimum number of cache hits an object must
	// accumulate during its TTL window to qualify for re-scheduling
	// after a background refresh. Zero (default) disables the gate —
	// every cached object is refreshed regardless of access frequency.
	// When set to N > 0, only objects hit at least N times are
	// re-scheduled; unpopular long-tail objects expire naturally,
	// reducing origin traffic on routes with many distinct paths.
	// The first TTL window always gets one refresh cycle; the gate
	// only applies on re-scheduling after a refresh completes.
	RefreshMinHits int `yaml:"refresh_min_hits,omitempty" json:"refresh_min_hits,omitempty"`
	// RefreshPersistCycles is the number of additional TTL cycles to
	// keep refreshing an object after the popularity gate
	// (refresh_min_hits) would block re-scheduling. Each background
	// refresh that finds Hits < minHits decrements the counter; any
	// popular refresh (Hits >= minHits) resets it to the configured
	// value. Zero (default) disables persistence — the gate kills
	// re-scheduling immediately. Requires refresh_min_hits > 0.
	RefreshPersistCycles int `yaml:"refresh_persist_cycles,omitempty" json:"refresh_persist_cycles,omitempty"`
	// JitterPercent adds a random ±N% to every TTL to prevent
	// synchronized expiry stampedes. Range 0–50; 0 disables.
	JitterPercent int `yaml:"jitter_percent,omitempty" json:"jitter_percent,omitempty"`
	// TTLDefault is the fallback cache lifetime applied when the origin
	// sends no freshness information (no max-age/s-maxage, no valid
	// Expires, no Last-Modified). When > 0 it also makes such a response
	// eligible for storage — without it, a bare 200 is treated as
	// uncacheable and every request is a MISS. Blocking directives
	// (no-store, private, no-cache, Set-Cookie without freshness,
	// Vary: *, Authorization) are always honoured. Mirrors nginx's
	// proxy_cache_valid. Zero disables the fallback.
	TTLDefault   time.Duration `yaml:"ttl_default,omitempty" json:"ttl_default,omitempty"`
	StaleIfError time.Duration `yaml:"stale_if_error,omitempty" json:"stale_if_error,omitempty"`
	// TTLOverride, when > 0, forces bouine's internal cache TTL to this
	// value regardless of the upstream's Cache-Control/Expires headers.
	// The upstream's response headers are forwarded to downstream clients
	// unaltered — TTLOverride only changes how long bouine keeps the
	// object before revalidating. This lets operators decouple bouine's
	// storage lifetime from the TTL that a downstream CDN (e.g.
	// Cloudflare) should observe.
	// RFC 9111 boolean directives (no-store, private, no-cache,
	// must-revalidate, proxy-revalidate) are always respected; TTLOverride
	// only replaces the numeric freshness lifetime.
	// Exempts error responses (status >= 400): those keep the
	// negative-caching TTL ladder — origin explicit freshness >
	// negative_ttl > heuristic (Last-Modified) > ttl_default — so an
	// operator override never pins errors fresh beyond what the origin
	// or the negative policy sanctioned (ADR-0059).
	// Zero (default) = honour the upstream's freshness headers.
	TTLOverride time.Duration `yaml:"ttl_override,omitempty" json:"ttl_override,omitempty"`
	// DownstreamFreshness controls whether bouine synthesizes
	// CDN-Cache-Control (RFC 9213) on client-facing serves so a
	// downstream CDN (e.g. Cloudflare) cannot trust content beyond
	// bouine's own clock (ADR-0063). "passthrough" (default): headers
	// forwarded byte-for-byte as today. "sync": fresh serves carry
	// public, max-age=<TTL-Age>; stale serves within a sanctioned SWR/SIE
	// window mirror public, max-age=0,
	// stale-while-revalidate=<window remaining> (Cloudflare serves
	// UPDATING, no visitor latency); grace and max-stale serves clamp to
	// strict public, max-age=0; fills carry min(origin effective
	// max-age, bouine final TTL) plus the origin's qualitative
	// revalidation directives. Cache-Control itself is never mutated
	// (ADR-0011). Caveats (runbook 58): Cloudflare zone Cache Rules with
	// Edge Cache TTL or set_cache_control override the synthesized
	// header; Always Online zones ignore stale-while-revalidate (mirror
	// degrades to strict, never unsafe).
	DownstreamFreshness DownstreamFreshness `yaml:"downstream_freshness,omitempty" json:"downstream_freshness,omitempty"`
	// MaxObjectSize, when > 0, skips caching for responses whose body
	// exceeds this size. The response is still proxied to the client —
	// only storage is skipped. Prevents large downloads from evicting
	// useful cache entries. Zero (default) = no limit.
	MaxObjectSize ByteSize `yaml:"max_object_size,omitempty" json:"max_object_size,omitempty"`
	// MaxResponseBytes is a hard limit on the amount of response body
	// data buffered in memory during an upstream fetch. When exceeded
	// the fetch is aborted and the client receives a 502. Unlike
	// MaxObjectSize (which only skips storage), this prevents the
	// allocation that causes OOM. Zero (default) applies a safe
	// built-in limit (4 MiB).
	MaxResponseBytes ByteSize `yaml:"max_response_bytes,omitempty" json:"max_response_bytes,omitempty"`
	// MaxFetchConcurrency bounds the number of concurrent foreground
	// origin fetches per route. When the limit is reached, additional
	// fetches wait up to fetch_wait_timeout for a slot and then shed.
	// Zero (default) applies the built-in limit (256). Size it from
	// Little's law for the worst case: slots >= miss-rate × origin
	// latency (10% misses at 25k RPS against a 50 ms origin needs 125
	// slots; the old 32-slot default shed 75% of those misses). Keep
	// slots × 2 × max_response_bytes within about two thirds of
	// GOMEMLIMIT for buffered misses.
	MaxFetchConcurrency int `yaml:"max_fetch_concurrency,omitempty" json:"max_fetch_concurrency,omitempty"`
	// MaxVariants caps the number of distinct Vary variants stored per
	// primary cache key on this route. When the cap is reached, further
	// variant storage is skipped (and vary_cap_hits_total increments) —
	// requests keep being proxied, only caching is affected. Guards
	// against Vary explosion (RFC 9110 §12.5.5). Zero (default) applies
	// the built-in default (2048). Negative values are rejected; there is
	// no upper bound, but the cap itself cannot be disabled.
	MaxVariants int `yaml:"max_variants,omitempty" json:"max_variants,omitempty"`
	// FetchTimeout bounds the total time for an origin fetch (header +
	// body). When exceeded, the fetch is aborted and the client receives
	// a 502 (or stale content if stayin-alive is enabled). It is the
	// per-route origin timeout: it overrides the pool-wide
	// connect.response_header_timeout for this route, and — since the
	// origin client no longer applies a client-level read cap — the
	// configured value is enforced verbatim, in either direction.
	// Zero (unset) makes the route inherit the pool's
	// connect.response_header_timeout (default 30s) instead of the
	// built-in 60s fetch default. This replaces the blanket
	// WriteTimeout on the data plane, which was the wrong tool for a
	// caching reverse proxy.
	//
	// Must be strictly less than the data plane's safety-net WriteTimeout
	// (internal/server.safetyNetWriteTimeout, currently 5 minutes, mirrored
	// by config.maxFetchTimeout). Otherwise the write deadline can fire
	// during the origin fetch, aborting the client connection before the
	// fetch completes.
	FetchTimeout time.Duration `yaml:"fetch_timeout,omitempty" json:"fetch_timeout,omitempty"`
	// FetchWaitTimeout bounds how long a foreground miss may wait for an
	// origin-fetch semaphore slot (max_fetch_concurrency) before shedding
	// (503 + Retry-After when no stale object exists, stale content when
	// one does). Zero (default) applies a safe built-in default (100ms).
	// Negative values are rejected by validation. Independent of
	// fetch_timeout, which bounds the fetch itself and starts only after
	// the slot is acquired.
	FetchWaitTimeout time.Duration `yaml:"fetch_wait_timeout,omitempty" json:"fetch_wait_timeout,omitempty"`
	// MaxStreamingBufferBytes caps the total bytes held in live streaming
	// tee buffers across all concurrent miss-fetches on this route. When
	// exceeded, new cacheable misses fall back to synchronous buffering
	// (streamMissBuffered) instead of streaming, preventing the
	// SetBodyStreamWriter callback from pinning unbounded memory during
	// slow-origin events. Zero (default) derives from GOMEMLIMIT at startup
	// (7% of the runtime soft memory limit); if GOMEMLIMIT is also unset,
	// a safe built-in default (64 MiB) is used.
	MaxStreamingBufferBytes ByteSize `yaml:"max_streaming_buffer_bytes,omitempty" json:"max_streaming_buffer_bytes,omitempty"`
	// RefreshMaxRPS caps the number of background refresh fetches per
	// second per route. When the cap is reached, pending refreshes are
	// deferred with jittered backoff rather than dropped. Zero (default)
	// means no rate limit. Requires refresh_before_expiry. Range 0 or
	// 1–10000.
	RefreshMaxRPS int `yaml:"refresh_max_rps,omitempty" json:"refresh_max_rps,omitempty"`
	// RefreshMarginPercent controls when the background refresh fires,
	// as a percentage of TTL. Default 10 (fire at 90% of TTL). Range 1-50.
	RefreshMarginPercent int `yaml:"refresh_margin_percent,omitempty" json:"refresh_margin_percent,omitempty"`
	// RefreshConcurrency bounds concurrent background refresh fetches
	// per route. Default 8. Zero means use the default. Range 1-64.
	RefreshConcurrency int `yaml:"refresh_concurrency,omitempty" json:"refresh_concurrency,omitempty"`
	// RefreshTimeout is the maximum duration for a single background
	// refresh fetch. Default 10s. Range 5s-120s.
	RefreshTimeout       time.Duration `yaml:"refresh_timeout,omitempty" json:"refresh_timeout,omitempty"`
	StaleWhileRevalidate time.Duration `yaml:"stale_while_revalidate,omitempty" json:"stale_while_revalidate,omitempty"`
	// SWROverride, when > 0, forces the stale-while-revalidate window
	// stamped onto stored objects to this value regardless of what the
	// upstream sends — the SWR sibling of TTLOverride (ADR-0011, and
	// its own ADR-0072). StaleWhileRevalidate above is only a default:
	// it applies when the origin sends no stale-while-revalidate, so an
	// origin directive (e.g. swr=90000 on pages tuned for a downstream
	// CDN) always wins over it. SWROverride exists for exactly that
	// case: bounding bouine's own stale window on price-bearing pages
	// without touching the origin. Like TTLOverride it governs content
	// responses only (status < 400) — error objects keep the origin's
	// directives and the negative-caching ladder (ADR-0059) — and it
	// is not jittered: the value is an operator bound, and jittering it
	// could serve past the configured window. Takes precedence over both
	// the origin directive and stale_while_revalidate. Zero (default) =
	// today's semantics: origin swr wins when present, the default
	// applies when absent.
	SWROverride time.Duration `yaml:"swr_override,omitempty" json:"swr_override,omitempty"`
	// NegativeTTL is the route's negative-caching policy, written as
	// one key with two forms:
	//
	//	negative_ttl: 30s                        # default-set shorthand
	//	negative_ttl: {404: 1m, 5xx: 10s, 410: 0} # per-status map
	//
	// Both forms are the same policy internally: the scalar expands to
	// the default error set (404/405/410/501); the map is a complete
	// per-status policy mirroring Cloudflare's "Cache TTL by status
	// code" — keys are a single error status ("404") or a class
	// ("4xx", "5xx"), with exact codes in 400-599 only (2xx/3xx
	// entries are rejected: they would look like normal cache fills
	// but skip proactive refresh). An exact code shadows its class,
	// giving the "blanket + exception" idiom (5xx: 10s, 503: 30s).
	// Values are durations; zero explicitly disables caching for
	// that status. The policy only applies when the origin sends no
	// explicit freshness, and outranks ttl_default and heuristic
	// freshness for the statuses it covers; RFC 9111 blocking
	// directives (no-store, private, Set-Cookie, ...) still win.
	NegativeTTL NegativeTTLConfig `yaml:"negative_ttl,omitempty" json:"negative_ttl,omitempty"`
	// RefreshMinScore is the minimum refresh priority score required for
	// re-scheduling after a background refresh. The score is computed as
	// staleHits × obj.BodySize, where staleHits is the per-window hit count
	// from the previous TTL window. This weights the refresh decision by
	// object size: a 4 MB object with 1 hit outranks a 512 B object with
	// 100 hits. Zero (default) disables the score gate. When both
	// refresh_min_hits and refresh_min_score are set, both gates must pass.
	// Requires refresh_before_expiry and refresh_min_hits > 0.
	RefreshMinScore int64 `yaml:"refresh_min_score,omitempty" json:"refresh_min_score,omitempty"`
	// RefreshBeforeExpiry enables proactive background conditional
	// revalidation. A background timer fires at TTL - margin, performing
	// a conditional fetch (If-None-Match / If-Modified-Since). On 304,
	// the TTL is refreshed in place — the object never expires and
	// clients always see cache hits. On 200, the object is replaced.
	//
	// Requires caching to be enabled. Objects with TTL < 5s are not
	// scheduled. Objects with an error status covered by the
	// negative_ttl policy (default set, exact code, or class) are
	// never refreshed — regardless of how the object was cached —
	// because proactively re-fetching an origin that is already
	// returning errors would amplify the outage.
	RefreshBeforeExpiry bool `yaml:"refresh_before_expiry,omitempty" json:"refresh_before_expiry,omitempty"`
	// RefreshReactiveFirst changes the refresh strategy from proactive to
	// reactive for the initial TTL window. New objects are not scheduled
	// for proactive refresh. Instead, they rely on stale-while-revalidate
	// (SWR): if accessed while stale, a background revalidation refreshes
	// the object, and the popularity gate decides whether to promote it
	// to proactive refresh for subsequent windows. Requires
	// refresh_before_expiry, stale_while_revalidate > 0, and
	// refresh_min_hits > 0.
	RefreshReactiveFirst bool `yaml:"refresh_reactive_first,omitempty" json:"refresh_reactive_first,omitempty"`
	// StayinAlive enables emergency stale mode: when the upstream is
	// unreachable or returns 5xx, serve the cached object regardless
	// of how long ago it expired. Keeps the route alive until the
	// upstream recovers. The TTL reaper also withholds this route's
	// expired entries while the route's origin pool has no healthy
	// target, so the promise survives outages longer than
	// TTL + SWR + SIE (ADR-0051). Full protection requires the pool
	// to have passive (health.passive.consecutive_5xx) or active
	// health checks configured — without a health signal the reaper
	// keeps its normal schedule (a load-time warning is emitted in
	// that case). Inheritable from route_defaults.cache.stayin_alive
	// (issue #934): routes that set the field themselves keep their
	// value (see stayinAliveSet).
	StayinAlive bool `yaml:"stayin_alive,omitempty" json:"stayin_alive,omitempty"`
	// stayinAliveSet records that StayinAlive was explicitly set on
	// this route (YAML key present), so the route_defaults merge can
	// distinguish "unset" from "explicitly false" (issue #934). Not
	// serialized; set by RouteCache's UnmarshalYAML.
	stayinAliveSet bool `yaml:"-" json:"-"`
	// Compression is the per-route edge-compression policy: on a
	// cacheable fill whose origin response is identity-encoded and
	// eligible, bouine compresses the body to the negotiated
	// Accept-Encoding bucket coding before storing it. Disabled by
	// default (zero value); the cache-hit path is never touched.
	// See docs/plans/edge-compression.md.
	Compression CompressionConfig `yaml:"compression,omitempty" json:"compression,omitempty"`
}

// CompressionConfig is the routes.*.cache.compression block: opt-in
// fill-path compression of identity-encoded origin responses into the
// negotiated Accept-Encoding bucket (br | zstd | gzip). The stored
// variant keeps the existing variant key (the bucket is already in it);
// hits are served verbatim.
//
//nolint:govet // fieldalignment: fields follow the config-file order
type CompressionConfig struct {
	// Enabled turns fill-path compression on for this route. Default
	// false (zero value): passthrough, store as the origin produced.
	Enabled bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// Encodings restricts which bucket codings may be produced, e.g.
	// [zstd, gzip] when no brotli encoder is deployed. Empty means
	// every coding the build supports. Validated against
	// {br, zstd, gzip}.
	Encodings []string `yaml:"encodings,omitempty" json:"encodings,omitempty"`
	// ContentTypes is the media-type allow-list matched against the
	// essence (type/subtype, parameters stripped) of the origin
	// Content-Type, case-insensitively; a trailing "/*" is a wildcard.
	// Required when Enabled is true.
	ContentTypes []string `yaml:"content_types,omitempty" json:"content_types,omitempty"`
	// MinSize is the minimum identity body size in bytes worth
	// compressing; smaller bodies are proxied as-is and never stored
	// compressed. Default 1024.
	MinSize ByteSize `yaml:"min_size,omitempty" json:"min_size,omitempty"`
	// MaxSize caps the identity body size eligible for compression and
	// storage: larger bodies are still streamed (compressed when
	// eligible) to the filling client but are never stored. Default
	// 1 MiB; hard-capped at 1 MiB by validation so one fill cannot pin
	// unbounded memory.
	MaxSize ByteSize `yaml:"max_size,omitempty" json:"max_size,omitempty"`
}

// Disabled reports whether the route's cache is explicitly off: only
// enabled: false disables it — nil and true keep the cache.
func (rc RouteCache) Disabled() bool {
	return rc.Enabled != nil && !*rc.Enabled
}

// RouteKey configures cache key construction for a route.
type RouteKey struct {
	// IncludeHost controls whether the request Host participates in
	// the primary cache key. nil (absent) and true keep today's key
	// form scheme|host|path|query|method; explicitly false omits the
	// host segment so the same URL+query resolves to one entry no
	// matter which Host the request arrives with. Requests are still
	// forwarded upstream with their original Host; only key
	// computation changes. A pointer (like allow_set_cookie) because
	// the default is true: a plain bool would flip the key form of
	// every existing config that does not set the field.
	//
	// Use it only on routes whose origin is provably host-blind (no
	// redirects, no absolute Location/links, no host-keyed feature
	// flags): collapsing two hosts the origin serves differently is a
	// wrong-body bug, not a miss. The flag must be identical across
	// all cluster nodes serving the route — a node with a different
	// setting stores and resolves the same logical URL under different
	// keys, and the consistent-hash ring then splits ownership of
	// those keys (same hazard class as exclude_headers /
	// include_headers). Validation rejects combining it with
	// match.host: a route that selects on host and then ignores host
	// in the key is almost certainly a config error.
	IncludeHost *bool `yaml:"include_host,omitempty" json:"include_host,omitempty"`
	// StripQueryParams removes the listed query parameter names from
	// the cache key. The parameters are still forwarded to the upstream.
	// This prevents tracking/analytics params (utm_source, fbclid, etc.)
	// from fragmenting the cache.
	//
	// Cluster hazard (issue #951 decision 7): this field alters the
	// PRIMARY key, which drives consistent-hash ring ownership — a
	// worse hazard class than the variant-key fields. The value must be
	// identical across all cluster nodes serving the route: a node with
	// a different set stores and resolves the same logical URL under
	// different keys, and the ring then splits ownership (silent miss
	// storms, no wrong body). The config-reload key-form gate refuses
	// to apply a change unless every live peer acks.
	StripQueryParams []string `yaml:"strip_query_params,omitempty" json:"strip_query_params,omitempty"`
	// ExcludeHeaders removes the listed request header names from the
	// Vary-based variant key. The headers are still forwarded to the
	// upstream and the origin's Vary response header is left intact —
	// only the key computation skips them. Use this to prevent
	// per-request headers (X-Request-ID, X-Trace-ID) from fragmenting
	// the cache when the origin includes them in Vary.
	//
	// Cluster hazard (issue #951 decision 7): like include_headers,
	// this alters the key form, and the value must be identical across
	// all cluster nodes serving the route (ring ownership / variant
	// resolution diverge otherwise; peer gates fail safe — miss, never
	// a wrong body). The config-reload key-form gate refuses to apply
	// a change unless every live peer acks.
	ExcludeHeaders []string `yaml:"exclude_headers,omitempty" json:"exclude_headers,omitempty"`
	// IncludeHeaders adds the listed request header names to the
	// Vary-based variant key, exactly as if the origin had listed
	// them in Vary: the effective Vary is the union of the response's
	// Vary field names and this list, never a replacement. Use this
	// when the origin varies by a header but does not — or cannot —
	// send Vary. A request header absent from the request hashes as
	// an empty value (one variant), matching RFC 9111 Vary
	// semantics. Each entry must be a single RFC 9110 §5.1 header
	// name (one comma-free token; comparisons run on the trimmed
	// entry). Validation rejects "*" (padded or not), whitespace-only
	// or non-token entries, case-insensitive duplicates, entries
	// also listed in exclude_headers (an excluded header
	// force-included into the key would collapse variants), and more
	// than 16 entries. The
	// list must be identical across all cluster nodes serving the
	// route: a node with a different include list stores and
	// resolves variants under different keys (same hazard class as
	// exclude_headers).
	IncludeHeaders []string `yaml:"include_headers,omitempty" json:"include_headers,omitempty"`
	// CookiePresence lists cookie names whose PRESENCE participates in
	// the variant key (cache.key.cookie_presence, issue #768): each
	// listed name contributes one bit — present or absent, never the
	// cookie's value (values are PII and would explode the variant
	// space; the CDN equivalent is check_presence). Use when the origin
	// renders different content depending on whether a consent,
	// analytics, or A/B cookie exists, while all value-spellings share
	// one variant.
	//
	// The bits multiply the stored variant count (N names = up to 2^N
	// presence combinations per primary key); cap the list (16, same as
	// include_headers) and prefer listing only cookies the origin
	// actually reads. max_variants bounds the total; a Put over the
	// cap is refused, never a wrong variant served.
	//
	// Cookie names must be valid RFC 6265 §4.1.1 tokens, unique
	// case-insensitively. Mutually exclusive with
	// bypass_on_cookie_names and bypass_on_cookie on the same route:
	// a bypassed request never reaches the cache, so keying it is
	// dead config; validation rejects the combination so operators do
	// not discover the conflict after a warm cache.
	//
	// Like include_headers: identical across all cluster nodes serving
	// the route or nodes store/resolve variants under different keys
	// (peer gates fail safe — miss, never a wrong body).
	CookiePresence []string `yaml:"cookie_presence,omitempty" json:"cookie_presence,omitempty"`
	// CookieValues lists cookie names whose VALUE participates in the
	// variant key (cache.key.cookie_values, issue #870): each listed
	// name contributes its trimmed value (RFC 6265 §5.2), hashed into
	// the synthetic x-bouine-cookie-values Vary field — the Cloudflare
	// cache rule `cache_key.custom_key.cookie.include` equivalent
	// (cookie_presence is `check_presence`). Use when the origin renders
	// per-value content (locale, currency, experiment variant) and the
	// value space is small and operator-known; a session-ID-valued
	// cookie here is a hit-ratio killer (one variant per value).
	//
	// Cardinality: unlike presence bits (bounded 2^N), distinct values
	// are unbounded — the list is capped at 4 names, and max_variants
	// still bounds stored variants per primary key (a Put over the cap
	// is refused, never a wrong variant served). The VaryDrift metric
	// and dashboard insight surface sustained cap refusals.
	//
	// Cookie values are PII: they exist only inside the transient
	// variant-key hash input — never stored (the stored VaryValue
	// carries only the synthetic field name), never logged, never in
	// metrics labels, never in admin output (threat-model T06).
	//
	// Canonicalization is pinned for cluster agreement (ADR-0072):
	// case-insensitive name match over every Cookie line (the §4.2
	// "; "-joined value), value trimmed of OWS and kept case-sensitive,
	// the LAST occurrence of a duplicate listed name wins (RFC 6265
	// §5.4 ordering — browsers send longer-path cookies first), an
	// absent or empty-valued cookie hashes as the empty value (one
	// variant, RFC 9111 Vary semantics).
	//
	// A name must not appear in both cookie_values and
	// cookie_presence (ambiguous keying — rejected), and neither list
	// may be combined with bypass_on_cookie / bypass_on_cookie_names
	// (a bypassed request never reaches the cache, so keying it is
	// dead config). Listing "cookie" in include_headers alongside
	// either list is rejected too — the lists are the sanctioned
	// single-keying path (threat-model T06).
	//
	// Like include_headers: identical across all cluster nodes serving
	// the route or nodes store/resolve variants under different keys
	// (peer gates fail safe — miss, never a wrong body).
	CookieValues []string `yaml:"cookie_values,omitempty" json:"cookie_values,omitempty"`
	// KeepQueryParams, when non-empty, restricts the cache key to only
	// these query parameters; all others are excluded. Mutually
	// exclusive with strip_query_params and strip_query_prefix.
	// Equivalent to Varnish qs.keep().
	// Cluster hazard: primary-key field, same warning as
	// strip_query_params (issue #951 decision 7).
	KeepQueryParams []string `yaml:"keep_query_params,omitempty" json:"keep_query_params,omitempty"`
	// StripQueryPrefix strips query params whose names start with any of
	// these prefixes. Covers "strip all utm_* / fb_* / _ga" without
	// enumerating every variant. Capped at 16 entries in validation.
	// Cluster hazard: primary-key field, same warning as
	// strip_query_params (issue #951 decision 7).
	StripQueryPrefix []string `yaml:"strip_query_prefix,omitempty" json:"strip_query_prefix,omitempty"`
	// StripEmptyParams removes query params with empty values
	// (?foo=&bar=1 -> ?bar=1). Does NOT apply to params in
	// keep_query_params (allowlisted params are always kept, even
	// with empty values). Cluster hazard: primary-key field, same
	// warning as strip_query_params (issue #951 decision 7).
	StripEmptyParams bool `yaml:"strip_empty_params,omitempty" json:"strip_empty_params,omitempty"`
	// DedupQueryParams keeps only the first value for duplicate query
	// params (?a=2&a=1 -> ?a=2). "First" is first in request order
	// (matches Varnish qs.unique()). Values are NOT sorted when dedup
	// is enabled. Cluster hazard: primary-key field, same warning as
	// strip_query_params (issue #951 decision 7).
	DedupQueryParams bool `yaml:"dedup_query_params,omitempty" json:"dedup_query_params,omitempty"`
	// VerbatimEncoding selects how the Accept-Encoding request header
	// participates in the cache key (docs/architecture.md §3.3).
	// false (default, bucket) — the header value is reduced to the
	// negotiated coding (zstd > br > gzip by q-value; absent or no
	// acceptable coding -> identity) and origin-bound requests carry
	// the canonical token, so all clients that accept the same best
	// coding share one stored variant. true (verbatim) — the raw
	// value is lowercased+sorted (pre-bucketing behavior) and
	// forwarded to the upstream unchanged; use only when the origin
	// varies response bodies by the full AE string — it re-fragments
	// the variant space. Like include_headers, this must be identical
	// across all cluster nodes serving the route: a node with a
	// different policy stores and resolves variants under different
	// keys. Peer gates fail safe (miss, never a wrong body).
	VerbatimEncoding bool `yaml:"verbatim_encoding,omitempty" json:"verbatim_encoding,omitempty"`
}

// RouteRequest is the per-route request-side rewrite block.
type RouteRequest struct {
	HeaderSet map[string]string `yaml:"header_set,omitempty" json:"header_set,omitempty"`
	// StripPrefix removes this path prefix from the request URL before
	// forwarding to the upstream. The cache key uses the original path
	// so different routes with the same stripped path don't collide.
	// Must start with "/" when non-empty. Mutually exclusive with
	// path_rewrite.
	StripPrefix string `yaml:"strip_prefix,omitempty" json:"strip_prefix,omitempty"`
	// PathRewrite is a regex path rewrite applied to the origin-bound
	// request URI (nginx `rewrite ... break` / Varnish regsub equivalent).
	// Mutually exclusive with strip_prefix. See PathRewriteConfig.
	PathRewrite PathRewriteConfig `yaml:"path_rewrite,omitempty" json:"path_rewrite,omitempty"`
	// HeaderRemove removes the listed request headers from the
	// origin-bound fetch (config.RouteRequest.HeaderRemove contract).
	HeaderRemove []string `yaml:"header_remove,omitempty" json:"header_remove,omitempty"`
	// Forwarded injects client-identity headers on the origin-bound
	// fetch (config.ForwardedConfig contract, issue #769). Off by
	// default; requires a pool.
	Forwarded ForwardedConfig `yaml:"forwarded,omitempty" json:"forwarded,omitempty"`
}

// ForwardedConfig is the per-route client-identity forwarding block
// (request.forwarded, issue #769). Injection happens at origin-bound
// request construction only — miss, invalidating proxy (POST/PUT/DELETE),
// bypass, revalidate, background revalidate/refresh, shed refill, and
// streaming/SSE fetches. Never on the cache-hit path, never into the
// cache key, and never into the stored RequestInfo headers (threat-model
// T06: headers participate in keying ONLY via Vary or the explicit
// cache.key.include_headers).
//
// Spoofing model (threat-model T04): a client-supplied X-Forwarded-For is
// untrusted input. bouine appends the address of its immediate peer
// (the edge's connection address) and never parses or acts on existing
// entries. X-Forwarded-Proto and X-Forwarded-Host are SET (replacing any
// client-supplied value) because bouine is authoritative about what it
// itself received. Unstable.
//
// The YAML value accepts four shapes, mirroring the negative_ttl
// dual-form precedent (loader.go "negative_ttl YAML unmarshalling"):
//
//	forwarded: standard            # preset: all four headers
//	forwarded: [client_ip, proto]  # token list: exactly these headers
//	forwarded: false               # opt-out (kills a route_default)
//	forwarded: {client_ip: true, max_append: 10}  # full mapping
//
// All shapes decode to this one struct, so downstream (merge,
// validation, builder) never sees a second representation. Unstable.
type ForwardedConfig struct {
	// ClientIP appends the address of bouine's immediate peer to any
	// existing X-Forwarded-For chain (append-only, never rewritten).
	ClientIP bool `yaml:"client_ip,omitempty" json:"client_ip,omitempty"`
	// Proto sets X-Forwarded-Proto to the scheme bouine received the
	// request on ("https" on a TLS listener, "http" otherwise) — not
	// the scheme used towards the origin.
	Proto bool `yaml:"proto,omitempty" json:"proto,omitempty"`
	// Host sets X-Forwarded-Host to the Host header bouine received,
	// replacing any client-supplied value. On the cache-handler paths
	// the forwarded Host is identical (bouine preserves it); the header
	// still tells multi-host origins which hostname was requested, and
	// matters wherever the outbound Host is rewritten to a pool target.
	Host bool `yaml:"host,omitempty" json:"host,omitempty"`
	// Via appends "1.1 bouine" to any existing Via chain (RFC 9110
	// §7.6.3) for loop detection, complementing the internal Bouine-Hop
	// hop limit.
	Via bool `yaml:"via,omitempty" json:"via,omitempty"`

	// form records which YAML shape the block was written in, so the
	// route_defaults merge knows whether this value replaces, combines
	// with, or opts out of the inherited default (see mergeRouteDefaults).
	// Unexported: it never leaves the config layer. Zero (unset) on
	// programmatically built configs. Grouped with the flags so the
	// struct stays one machine word of bools + one int (fieldalignment).
	form forwardedForm
	// inherited marks a value wholly supplied by route_defaults, so
	// validation can distinguish "the operator asked for forwarded
	// headers on a static route" (error) from "a default landed on a
	// static route" (silently ignored, see mergeRouteDefaults).
	inherited bool

	// MaxAppend caps the number of entries kept in the X-Forwarded-For
	// and Via chains after bouine's append: the rightmost (nearest,
	// most recent) entries are kept, older entries are dropped. The
	// chain also stays under the 8 KiB per-header cap (threat-model
	// T37) by dropping the oldest entries. 0 means
	// DefaultForwardedMaxAppend (5); allowed range 1..64.
	MaxAppend int `yaml:"max_append,omitempty" json:"max_append,omitempty"`
}

// forwardedForm is the YAML shape a ForwardedConfig was decoded from.
// It drives the route_defaults merge semantics.
type forwardedForm uint8

const (
	// forwardedFormUnset: the block was absent (or programmatically
	// built). Inherits route_defaults wholesale when all fields are
	// zero; a non-zero value is treated as forwardedFormExact so the
	// merge never clobbers programmatic values.
	forwardedFormUnset forwardedForm = iota
	// forwardedFormOff: written as `forwarded: false` or `none`. The
	// explicit opt-out: nothing is inherited, nothing is injected.
	forwardedFormOff
	// forwardedFormExact: a preset or token list. The flags are the
	// complete set; only max_append can still be inherited.
	forwardedFormExact
	// forwardedFormMerge: the mapping form. Flags combine (OR) with the
	// route_defaults flags, so a false field means "not set here";
	// dropping a single default flag requires the token-list form.
	forwardedFormMerge
)

// Forwarded token names for the list form, and preset names for the
// scalar form. Tokens map 1:1 to the struct's header flags.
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

// ForwardedStandard returns the "standard" preset programmatically
// (tests, SDK): every header on, max_append left to validation's
// defaulting. The single construction path for the preset — the YAML
// scalar form decodes through it too, so the two can never disagree.
func ForwardedStandard() ForwardedConfig {
	return ForwardedConfig{
		ClientIP: true,
		Proto:    true,
		Host:     true,
		Via:      true,
		form:     forwardedFormExact,
	}
}

// RouteDefaults holds defaults merged into every route before
// validation, so blocks that would otherwise repeat on every route are
// declared once. The merge is field-scoped and form-aware (see
// mergeRouteDefaults in loader.go). Unstable.
type RouteDefaults struct {
	// Cache holds cache-side defaults. Mergeable today:
	// bypass_on_user_agent, downstream_freshness, key.cookie_values,
	// and stayin_alive; other RouteCache fields are rejected here at
	// decode time (strict mode), same rationale as Request. Declared
	// before Request (fieldalignment: it carries the block's only
	// slice).
	Cache RouteDefaultsCache `yaml:"cache,omitempty" json:"cache,omitempty"`
	// Request holds request-side defaults. Only forwarded is
	// mergeable; other RouteRequest fields are rejected here at decode
	// time (strict mode) so their merge semantics are designed when
	// they are needed, not inherited by accident.
	Request RouteDefaultsRequest `yaml:"request,omitempty" json:"request,omitempty"`
}

// RouteDefaultsRequest is the request half of route_defaults. It is a
// distinct type from RouteRequest on purpose: sharing the type would
// silently accept every route field under route_defaults, including
// ones with no defined merge semantics (lists, regexes, static roots).
type RouteDefaultsRequest struct {
	// Forwarded is the request.forwarded default inherited by every
	// route that does not opt out. See ForwardedConfig for the shapes
	// and mergeRouteDefaults for the precedence rules.
	Forwarded ForwardedConfig `yaml:"forwarded,omitempty" json:"forwarded,omitempty"`
}

// RouteDefaultsCache is the cache half of route_defaults — a distinct
// type from RouteCache for the same reason as RouteDefaultsRequest:
// sharing the type would silently accept every cache field under
// route_defaults before its merge semantics are designed.
type RouteDefaultsCache struct {
	// Key holds cache-side key defaults (issue #870). Only
	// cookie_values is mergeable today; other RouteKey fields are
	// rejected here at decode time (strict mode), same rationale as the
	// rest of RouteDefaultsCache — their merge semantics are designed
	// when they are needed, not inherited by accident. Declared first
	// (fieldalignment: the block's only nested struct with a slice).
	Key RouteDefaultsKey `yaml:"key,omitempty" json:"key,omitempty"`
	// DownstreamFreshness is the cache.downstream_freshness default
	// (ADR-0063), so a CDN-fronted deployment declares the mode once
	// instead of repeating it on every route. Every route without its
	// own value inherits it; a route's own value replaces it —
	// `downstream_freshness: passthrough` is the explicit opt-out
	// (unlike the list knobs there is no empty-form escape hatch). Both
	// pool and static routes inherit: the knob is consumed by every
	// cache handler and validateRouteCache accepts the field on every
	// route kind. The enum is validated at route_defaults' own path
	// before the merge (validateRouteDefaults). Declared before
	// BypassOnUserAgent (fieldalignment: slice goes after string).
	DownstreamFreshness DownstreamFreshness `yaml:"downstream_freshness,omitempty" json:"downstream_freshness,omitempty"`
	// BypassOnUserAgent is the cache.bypass_on_user_agent default
	// (issue #771, ADR-0055), so a layered deployment declares its
	// verified-bot bypass patterns once instead of repeating them on
	// every route. Every pool route without its own list inherits it
	// wholesale; a route's own list replaces it (never a union); an
	// explicit empty list (`bypass_on_user_agent: []`) opts out.
	// Static routes inherit nothing — the knob is wired on pool routes
	// only. Patterns are validated at route_defaults' own path before
	// the merge (validateRouteDefaults).
	BypassOnUserAgent []string `yaml:"bypass_on_user_agent,omitempty" json:"bypass_on_user_agent,omitempty"`
	// StayinAlive is the cache.stayin_alive default (issue #934,
	// ADR-0011 / ADR-0051). When true, every route that did not set the
	// field itself inherits emergency stale mode; a route that sets
	// stayin_alive explicitly (true or false) keeps its own value. The
	// unset-vs-false distinction is tracked by stayinAliveSet (a private
	// bit set during YAML decode), so `route_defaults: true` plus a
	// route-level `stayin_alive: false` is a real opt-out. Static routes
	// inherit too: the knob is consumed by every cache handler.
	// Declared after the slice field (fieldalignment).
	StayinAlive bool `yaml:"stayin_alive,omitempty" json:"stayin_alive,omitempty"`
}

// RouteDefaultsKey is the key half of route_defaults.cache — a
// distinct type from RouteKey for the same reason as
// RouteDefaultsCache: sharing the type would silently accept every
// key field under route_defaults before its merge semantics are
// designed.
type RouteDefaultsKey struct {
	// CookieValues is the cache.key.cookie_values default (issue
	// #870), so a deployment keys every route on the same locale/
	// currency/experiment cookies instead of repeating the list on
	// each route. Every route without its own cookie_values inherits
	// the default wholesale; a route's own list replaces it (never a
	// union); an explicit empty list (`cookie_values: []`) opts out.
	// Names are validated at route_defaults' own path before the merge
	// (validateRouteDefaults); conflicts that only exist post-merge
	// (a route's cookie_presence overlapping the default's names, a
	// route's bypass knobs) are reported at the route's path by
	// per-route validation.
	CookieValues []string `yaml:"cookie_values,omitempty" json:"cookie_values,omitempty"`
}

// DefaultForwardedMaxAppend is the X-Forwarded-For / Via chain cap applied
// when request.forwarded.max_append is unset. Five entries cover the
// realistic hop count (client → edge → bouine → origin) while keeping the
// forwarded chain well inside the per-header 8 KiB budget even with
// IPv6-with-port entries.
const DefaultForwardedMaxAppend = 5

// MaxForwardedAppend is the upper bound for request.forwarded.max_append.
// A larger cap only serves to bloat every origin-bound request header;
// the per-header 8 KiB budget would clamp it anyway.
const MaxForwardedAppend = 64

// PathRewriteConfig is the per-route regex path rewrite. The pattern is
// compiled once at startup (Go RE2 — linear time, no backtracking) and
// applied to every origin-bound request URI for this route: miss, bypass
// (POST and other non-cacheable methods), revalidation, background
// refresh, and streaming fetches. The cache key, ban matching, purges,
// and every client-facing surface keep the original (public) path, the
// same contract as strip_prefix. Only the first match is replaced
// (nginx semantics), and the query string is never matched or modified.
// Unstable.
type PathRewriteConfig struct {
	// Match is the RE2 pattern applied to the path part of the request
	// URI. Use capture groups (`(.*)`) and reference them from Replace
	// (`$1`). Anchors (`^`, `$`) are the operator's choice, exactly like
	// nginx rewrite. Capped at MaxPathRewritePatternBytes. Raw control
	// bytes (CR, LF, NUL, ...) are rejected at validation: request paths
	// cannot carry them, so they could only produce a corrupted origin
	// request. Escaped forms in the pattern (`\x0d`) remain legal
	// syntax — they simply never match a path. Required.
	Match string `yaml:"match,omitempty" json:"match,omitempty"`
	// Replace is the replacement template substituted for the first
	// match. `$1`, `$2`, ... reference capture groups (`$0` is the whole
	// match); `(?P<name>...)` groups are referenced as `$name`.
	// `$name` grabs the longest word-run that follows, so write
	// `${1}x` for "group 1 plus literal x" — `$1x` references a group
	// named "1x". Every reference must resolve against the pattern's
	// groups: an out-of-range index, a leading-zero index (`$01`), or an
	// unknown name is rejected at validation, because Go's Expand
	// would otherwise silently expand it to the empty string. Raw bytes
	// that cannot appear in a request-target (control bytes, space,
	// '?', '#') are also rejected: the query string is never modified
	// by the template, and those bytes could only corrupt the origin
	// request. Note for config files: the loader's ${VAR} interpolation
	// only applies to env-var-shaped names, so `${1}x` loads as
	// written; a braced named reference (`${name}`) collides with env
	// interpolation when an env var of that name is set — escape the
	// dollar as `$${name}`. A literal dollar in the template is `$$`,
	// written `$$$$` in a config file (the loader's `$$` escape
	// consumes one level). Capped at MaxPathRewritePatternBytes.
	// Required. The rewritten path must start with "/" — a replacement
	// producing a relative path would corrupt the origin request line,
	// so the rewrite is skipped at runtime instead (the origin sees the
	// original path).
	Replace string `yaml:"replace,omitempty" json:"replace,omitempty"`
}

// MaxPathRewritePatternBytes bounds the match pattern and replacement
// template. Rewrites are route configuration, not user input: 512 B
// leaves room for a dozen labeled groups while keeping the compiled
// program and per-route config small enough to audit by eye.
const MaxPathRewritePatternBytes = 512

// MaxRoutePathPatternBytes bounds the match.path RE2 pattern. Same
// rationale as MaxPathRewritePatternBytes: route configuration, not
// user input — the cap keeps the compiled program and the per-request
// match work auditable (issue #772).
const MaxRoutePathPatternBytes = 512

// RouteResponse is the per-route response-side header rewrite block.
type RouteResponse struct {
	HeaderSet    map[string]string `yaml:"header_set,omitempty" json:"header_set,omitempty"`
	HeaderRemove []string          `yaml:"header_remove,omitempty" json:"header_remove,omitempty"`
}

// CloudflareConfig configures Cloudflare Cache API invalidation propagation.
type CloudflareConfig struct {
	// Async controls whether CF propagation blocks the admin response.
	// Defaults to true when omitted: the /v1/purge|ban|refresh response
	// returns immediately and CF invalidation fires in a background goroutine.
	// Set async: false to wait for CF confirmation (~50–300 ms extra latency).
	Async *bool `yaml:"async,omitempty" json:"async,omitempty"`
	// ZoneID is the Cloudflare zone identifier (non-secret; visible in the
	// Cloudflare dashboard URL). Required when propagation is enabled.
	ZoneID string `yaml:"zone_id,omitempty" json:"zone_id,omitempty"`
	// APIToken must have the "Cache Purge" permission for this zone.
	// Inject via the CF_API_TOKEN environment variable; never hardcode.
	APIToken string `yaml:"api_token,omitempty" json:"api_token,omitempty"`
	// APITokens is an optional list of additional API tokens for rate limit
	// spreading. When non-empty, the client rotates across all tokens
	// (including APIToken) to multiply the effective rate limit budget.
	// Inject via CF_API_TOKENS (comma-separated) environment variable.
	APITokens []string `yaml:"api_tokens,omitempty" json:"api_tokens,omitempty"`
	// Retry configures the dead-letter queue for failed CF purges. When
	// enabled, failed purge items are enqueued and retried with exponential
	// backoff. This survives transient CF outages without losing
	// invalidations, without increasing CF API request volume (items are
	// deduplicated and go through the same batching pipeline on retry).
	Retry CloudflareRetryConfig `yaml:"retry,omitempty" json:"retry,omitempty"`
	// Circuit configures the circuit breaker that protects against
	// cascading failures during CF API outages. When enabled, the circuit
	// opens after N consecutive failures, failing fast to avoid wasting
	// resources on a known-down API.
	Circuit CloudflareCircuitConfig `yaml:"circuit,omitempty" json:"circuit,omitempty"`
	// Batch configures purge batching and deduplication to reduce CF API
	// call volume. When MaxBatchSize > 0, individual purge requests are
	// coalesced into batched, deduplicated API calls. When 0 (default),
	// every purge fires an immediate individual API call (passthrough).
	Batch CloudflareBatchConfig `yaml:"batch,omitempty" json:"batch,omitempty"`
	// Timeout for individual CF API calls (default 10s).
	Timeout time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	// Propagate controls which bouine operations forward to Cloudflare.
	Propagate CloudflarePropagation `yaml:"propagate,omitempty" json:"propagate,omitempty"`
}

// CloudflareBatchConfig configures CF purge batching.
type CloudflareBatchConfig struct {
	// MaxBatchSize is the maximum number of items (URLs, tags, prefixes,
	// or hosts) coalesced into a single CF API call. When reached the
	// batch flushes immediately. 0 disables batching (passthrough mode).
	MaxBatchSize int `yaml:"max_batch_size,omitempty" json:"max_batch_size,omitempty"`
	// MaxWait is the maximum time an item waits before a flush is
	// triggered. Default 500ms when 0 and batching is enabled.
	MaxWait time.Duration `yaml:"max_wait,omitempty" json:"max_wait,omitempty"`
}

// CloudflareCircuitConfig configures the CF circuit breaker.
type CloudflareCircuitConfig struct {
	// Enabled controls whether the circuit breaker is active.
	Enabled bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// FailureThreshold is the number of consecutive failures before the
	// circuit opens. Default 5 when 0.
	FailureThreshold int `yaml:"failure_threshold,omitempty" json:"failure_threshold,omitempty"`
	// OpenTimeout is how long the circuit stays open before probing.
	// Default 30s when 0.
	OpenTimeout time.Duration `yaml:"open_timeout,omitempty" json:"open_timeout,omitempty"`
	// HalfOpenMaxCalls is the number of probe calls in half-open state.
	// Default 1 when 0.
	HalfOpenMaxCalls int `yaml:"half_open_max_calls,omitempty" json:"half_open_max_calls,omitempty"`
}

// CloudflareRetryConfig configures the CF purge retry queue (DLQ).
type CloudflareRetryConfig struct {
	// Enabled controls whether the retry queue is active.
	Enabled bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// MaxQueueSize is the maximum number of items the queue can hold.
	// When full, new failed items are dropped. Default 1000 when 0.
	MaxQueueSize int `yaml:"max_queue_size,omitempty" json:"max_queue_size,omitempty"`
	// MaxRetries is the maximum number of retry attempts per item.
	// Default 3 when 0.
	MaxRetries int `yaml:"max_retries,omitempty" json:"max_retries,omitempty"`
	// BaseDelay is the initial retry delay. Delays grow exponentially.
	// Default 1s when 0.
	BaseDelay time.Duration `yaml:"base_delay,omitempty" json:"base_delay,omitempty"`
	// MaxDelay caps the exponential backoff. Default 30s when 0.
	MaxDelay time.Duration `yaml:"max_delay,omitempty" json:"max_delay,omitempty"`
}

// IsAsync reports whether CF propagation should run asynchronously.
// Nil (field omitted in YAML) and explicit true both return true.
func (c CloudflareConfig) IsAsync() bool {
	if c.Async == nil {
		return true
	}
	return *c.Async
}

// CloudflarePropagation selects which bouine invalidation operations are
// forwarded to the Cloudflare edge. The string field leads: pointer
// data first keeps the GC scan window minimal (fieldalignment).
type CloudflarePropagation struct {
	// URLScheme pins the scheme of the URLs bouine synthesizes for CDN
	// propagation (the write path builds them from the incoming
	// connection). Cloudflare's default cache key uses the scheme of
	// its own connection to the origin, so when a TLS-terminating proxy
	// sits between Cloudflare and bouine the derived scheme no longer
	// matches and every purge silently addresses a cache entry that
	// does not exist. One of "" / "auto" (derive from the connection),
	// "http", "https".
	URLScheme string `yaml:"url_scheme,omitempty" json:"url_scheme,omitempty"`
	// Purge forwards POST /v1/purge to CF PurgeSingleFile.
	Purge bool `yaml:"purge,omitempty" json:"purge,omitempty"`
	// Ban forwards POST /v1/ban to CF PurgeByTags/PurgeByPrefixes/PurgeByHostnames.
	Ban bool `yaml:"ban,omitempty" json:"ban,omitempty"`
	// Refresh forwards POST /v1/refresh to CF PurgeSingleFile.
	Refresh bool `yaml:"refresh,omitempty" json:"refresh,omitempty"`
	// Writes forwards data-plane invalidations (POST/PUT/DELETE, RFC 9111
	// §4.4) to CF PurgeSingleFile. Off by default: every authenticated
	// write to the origin triggers one purge, so enable batching
	// (cloudflare.batch) alongside it under write-heavy traffic.
	Writes bool `yaml:"writes,omitempty" json:"writes,omitempty"`
}

// TracingConfig configures OTel trace export.
type TracingConfig struct {
	// Endpoint is the OTLP/HTTP collector, e.g. "http://otel-collector:4318".
	// Empty disables tracing (no-op).
	Endpoint     string  `yaml:"endpoint,omitempty" json:"endpoint,omitempty"`
	ServiceName  string  `yaml:"service_name,omitempty" json:"service_name,omitempty"`
	SamplingRate float64 `yaml:"sampling_rate,omitempty" json:"sampling_rate,omitempty"`
}

// AdminConfig controls admin API security.
type AdminConfig struct {
	// Token is the bearer token required on all admin write endpoints.
	// If empty, a random token is generated at startup and logged as
	// a WARN so operators are forced to notice it.
	Token string `yaml:"token,omitempty" json:"token,omitempty"`
	// ProxyPeerCIDRs lists peer IPs/CIDRs allowed to authenticate with
	// the X-Forwarded-Authorization header (requests arriving through
	// the Kubernetes API-server services/proxy subresource, whose
	// Authorization header the API server owns and strips). Empty
	// (default) disables forwarded-credential auth entirely.
	ProxyPeerCIDRs []string `yaml:"proxy_peer_cidrs,omitempty" json:"proxy_peer_cidrs,omitempty"`
	// MaxBatchSize caps the number of URLs accepted in a single
	// POST /v1/purge/batch request. Zero (default) applies a safe
	// built-in limit (1000).
	MaxBatchSize int `yaml:"max_batch_size,omitempty" json:"max_batch_size,omitempty"`
	// MaxBodyBytes caps the request body for admin write endpoints
	// (POST). Zero (default) applies a 1 MiB limit. The write-to-owner
	// peer RPC (/v1/peer/put) is exempt — bounded by the cluster wire
	// limit (api.MaxPeerObjectBytes) instead; the invalidation
	// handlers keep their own limits (internal/cluster/handlers.go).
	MaxBodyBytes int `yaml:"max_body_bytes,omitempty" json:"max_body_bytes,omitempty"`
	// RateLimitPerSecond caps the number of write requests per second
	// on the admin API. Zero (default) disables rate limiting.
	RateLimitPerSecond int `yaml:"rate_limit_per_second,omitempty" json:"rate_limit_per_second,omitempty"`
	// PprofEnabled enables net/http/pprof handlers under /debug/pprof/* on the
	// admin port. The routes are auth-exempt; the admin port is expected
	// to be network-isolated in production. Default is false.
	PprofEnabled bool `yaml:"pprof_enabled,omitempty" json:"pprof_enabled,omitempty"`
	// DrainDuration is how long the /drain endpoint blocks before
	// returning. Used by the K8s preStop httpGet hook to keep the pod
	// alive while kube-proxy deregisters it. Zero defaults to 10s.
	DrainDuration time.Duration `yaml:"drain_duration,omitempty" json:"drain_duration,omitempty"`
	// IdleTimeout is the keep-alive idle timeout for admin-server
	// connections, including cluster peer RPCs (/v1/peer/*). Zero
	// defaults to 300s so idle peer connections survive quiet periods.
	// Peer clients MUST configure
	// cluster.peer_max_idle_conn_duration below this value so they
	// close idle connections first; otherwise the first peer RPC on a
	// server-reaped connection fails with EOF or broken pipe.
	// validatePeerFetchConfig enforces the ordering.
	IdleTimeout time.Duration `yaml:"idle_timeout,omitempty" json:"idle_timeout,omitempty"`
}

// ByteSize is a typed size in bytes, parsed from strings like "2Go"
// or "512Mo". It is implemented as int64 so it composes with stdlib
// arithmetic.
//
// Stable surface — the YAML representation is what matters.
type ByteSize int64

// Package cache (handler.go) provides the HTTP handler wiring the cache engine between the
// router and the origin pool: key → lookup → serve/revalidate/fetch/pass per the Evaluate
// Decision. POST/PUT/DELETE invalidate matching keys and pass through.
//
//	client → listener → accesslog → metrics → router → CacheHandler → origin
package cache

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"bytes"

	"golang.org/x/sync/singleflight"

	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// ErrAbortHandler is fasthttp's net/http.ErrAbortHandler: doFetch/doFetchBg recover it and
// convert it to a fetchResult error instead of letting the panic cross singleflight.
var ErrAbortHandler = errors.New("abort handler")

// ErrFetchShed is returned when a foreground fetch gave up waiting for a semaphore slot after
// fetchWaitTimeout: stale-on-shed when a stale object is in scope, else 503 + Retry-After —
// distinct from the 502/504 origin-failure mapping. The wait bound fixes the goroutine-pileup
// livelock (#562): the old paths parked on the semaphore with a dead cancellation arm.
var ErrFetchShed = errors.New("origin fetch queue wait timeout")

// ErrStreamUnshareable is published to followers when the leader's response was delivered
// unbuffered (non-hinted SSE, variant overflow): nothing is buffered, so followers fetch their
// own — an unbuffered stream is per-connection by design (ADR-0042).
var ErrStreamUnshareable = errors.New("streaming response not shareable")

// ErrNoFastClient is returned when neither a FastClient nor an Upstream handler is configured.
// Sentinel instead of fmt.Errorf: avoids the allocation on this (cold) misconfiguration path.
var ErrNoFastClient = errors.New("no fast client configured")

// StripRequestURI removes prefix from uri on a path boundary (mid-segment matches pass
// through unchanged; nil/empty prefix returns uri). The single strip-prefix definition for the
// whole binary: origin-bound URIs only — keys, bans, purges, and client surfaces keep the
// original path (RouteRequest.StripPrefix). Stable. Allocation-free in the common cases.
func StripRequestURI(prefix, uri []byte) []byte {
	if len(prefix) == 0 || !bytes.HasPrefix(uri, prefix) {
		return uri
	}
	trimmed := uri[len(prefix):]
	switch {
	case len(trimmed) == 0:
		return []byte("/")
	case trimmed[0] == '/':
		return trimmed
	case trimmed[0] == '?':
		return append([]byte("/"), trimmed...)
	default:
		return uri
	}
}

// defaultFetchWaitTimeout bounds the foreground miss's semaphore wait before shedding —
// deliberately independent of fetch_timeout, which starts only after the slot is acquired
// (TestDoFetchTimeoutStartsAfterSemaphore): the bound prevents goroutine pileups when origin
// latency inflates demand past the semaphore size (#562). 100ms sheds excess, absorbs bursts.
const defaultFetchWaitTimeout = 100 * time.Millisecond

// copyOutboundHeaders copies inbound request headers onto the origin request, skipping
// hop-by-hop headers (RFC 9110 §7.6.1). The three hot miss-path callers funnel through here so
// the skip list lives in one place.
func copyOutboundHeaders(dst *fasthttp.RequestHeader, src *fasthttp.RequestHeader) {
	for k, v := range src.All() {
		switch string(k) {
		case header.Connection, header.KeepAlive, header.TransferEncoding,
			header.TE, header.Trailer, header.Upgrade, header.ProxyConnection:
			continue
		}
		dst.AddBytesKV(k, v)
	}
}

// headerFromCtx extracts request headers as header.Map from a fasthttp RequestCtx.
func headerFromCtx(ctx *fasthttp.RequestCtx) header.Map {
	hm := header.NewMap(ctx.Request.Header.Len())
	for k, v := range ctx.Request.Header.All() {
		// BytesToString aliases fasthttp's buffer without allocating;
		// AppendEntryCanonical interns (unique.Make copies new values), so
		// the Map never retains the alias — safe and zero-alloc when warm.
		hm.AppendEntryCanonical(header.BytesToString(k), header.BytesToString(v))
	}
	hm.SortEntries()
	return hm
}

// requestInfoFromCtx builds a RequestInfo from a fasthttp RequestCtx (allocates the header.Map
// — miss/revalidate paths only). RemoteAddr stays empty: never read here, and its String()
// allocates per call.
func requestInfoFromCtx(ctx *fasthttp.RequestCtx) RequestInfo {
	return RequestInfo{
		TLS:         ctx.IsTLS(),
		Header:      headerFromCtx(ctx),
		methodBytes: ctx.Method(),
		uriBytes:    ctx.RequestURI(),
		hostBytes:   ctx.Host(),
		pathBytes:   ctx.Path(),
	}
}

// ctxResponseWriter adapts *fasthttp.RequestCtx to the rangeWriter interface.
type ctxResponseWriter struct {
	ctx *fasthttp.RequestCtx
}

func (ctx *ctxResponseWriter) SetHeader(key, value string) {
	ctx.ctx.Response.Header.Set(key, value)
}

func (ctx *ctxResponseWriter) WriteHeader(code int) {
	ctx.ctx.SetStatusCode(code)
}

func (ctx *ctxResponseWriter) Write(b []byte) (int, error) {
	return ctx.ctx.Write(b)
}

// defaultRefreshConcurrency bounds background refresh fetches per route (distinct from revalSem
// 256 and fetchSem 32). Refresh fetches are typically 304s — minimal memory pressure.
const defaultRefreshConcurrency = 8

// defaultRefreshTimeout bounds a single background refresh fetch: with no client context to
// inherit, this is the only protection against a hung origin.
const defaultRefreshTimeout = 10 * time.Second

// minRefreshTTL is the minimum TTL for proactive refresh scheduling — shorter TTLs leave a
// window too tight for a network round-trip.
const minRefreshTTL = 5 * time.Second

// refreshGetTimeout bounds triggerBgRefresh's store.Get: a slow warm tier skips the refresh
// (the object expires; the client path handles it).
const refreshGetTimeout = 5 * time.Second

// defaultMaxResponseBytes caps response body buffering without operator config: 4 MiB covers
// the vast majority of cacheable web objects; a single oversized response cannot exhaust
// memory before the post-fetch MaxObjectSize check. Larger caches should configure explicitly.
const defaultMaxResponseBytes int64 = 4 << 20 // 4 MiB

// defaultFetchConcurrency is the fallback fetch-semaphore size when the
// handler is constructed without a shared pool semaphore (HandlerConfig.FetchSem
// nil) — tests and non-pool FastClient implementations. Production pool routes
// use the pool-level semaphore sized by connect.max_concurrent_fetches
// (default 256, see origin.defaultMaxConcurrentFetches). Sized from Little's
// law: slots >= miss-rate x origin latency; at 25k RPS with 10% misses against
// a 50ms origin, 125 slots suffice, 256 gives 2x headroom.
const defaultFetchConcurrency = 256

// defaultMaxStreamingBufferBytes is the fallback cap on live tee-buffer bytes (64 MiB) when
// neither max_streaming_buffer_bytes nor GOMEMLIMIT is set (7% of GOMEMLIMIT otherwise; each
// buffer also capped at maxResponseBytes). Well below the 1 GiB worst case, so the global cap
// triggers long before slots fill and cacheable misses fall back to buffering.
const defaultMaxStreamingBufferBytes int64 = 64 << 20 // 64 MiB

// defaultFetchTimeout bounds total origin fetch time (header + body) without config: the
// blanket data-plane WriteTimeout was the wrong tool — too short for slow origins, irrelevant
// for hits.
const defaultFetchTimeout = 60 * time.Second

// defaultRevalConcurrency bounds background SWR goroutines per Handler; when full, excess
// attempts drop silently — the next client re-triggers.
const defaultRevalConcurrency = 256

// defaultRewarmConcurrency bounds shed-refill goroutines — the post-purge recovery allowance,
// deliberately much smaller than revalSem: a bounded side pool refilling the store while
// foreground misses shed, adding a little extra origin load exactly under saturation.
const defaultRewarmConcurrency = 32

// ageHeader returns the Age header value string for a duration.
func ageHeader(d time.Duration) string {
	return strconv.Itoa(int(d.Seconds()))
}

// fetchResult is the outcome of an origin fetch shared across collapsed requests; it must own
// its data — a live pointer into a pooled *fasthttp.Response would race with pool reuse.
type fetchResult struct {
	Err        error
	Header     headerLookup
	Body       []byte
	StatusCode int
	// Delay: request-send → response-headers (RFC 9111 §4.2.3 response_delay), feeding the
	// corrected initial age. Zero on the upstream-fallback path.
	Delay time.Duration
	// bodyOwned marks Body as an exact-size, cache-owned allocation the store may alias
	// (ownedBodyStore) instead of cloning; false when Body aliases a caller-reusable buffer
	// (takeResponseBody's stolen buffer) or shares bytes with a stored object (revalidation).
	bodyOwned bool
}

// Handler is the caching HTTP handler: wraps an upstream fasthttp.RequestHandler (the origin
// pool) and a storage.Store. maxRecorderCap bounds the recorder pool's retained backing array —
// recorders that grew past it are discarded so the pool never pins oversized buffers.
//
//nolint:govet // fieldalignment: fields follow the config-file order
type Handler struct {
	refreshMetrics observability.RefreshMetricsForRoute
	// StreamingFallbackInc: incremented when a cacheable miss falls back to buffering because
	// the streaming memory cap was exceeded; nil-safe.
	StreamingFallbackInc interface{ Inc() }
	// FetchShedInc is incremented when a foreground origin fetch sheds
	// after waiting fetchWaitTimeout for a fetch-semaphore slot; nil-safe.
	FetchShedInc interface{ Inc() }
	// RewarmFillInc: incremented when a shed miss schedules a bounded background refill;
	// nil-safe. Paired with FetchShedInc — sheds are no longer lost refills.
	RewarmFillInc interface{ Inc() }
	// FillBypassInc: incremented when an anonymous cold include-free miss skips the fill flight
	// because the key's last fill settled no-store/private within the memo window (ADR-0066 #2);
	// nil-safe. Sustained non-zero = sequential, not wave-shaped, miss latency on the route.
	FillBypassInc interface{ Inc() }
	// VaryDriftInc counts detected Vary-declaration drifts (ADR-0058),
	// where the stale resolver and its variants were purged; nil-safe.
	VaryDriftInc varyDriftInc
	store        storage.Store
	flight       singleflight.Group
	logger       observability.Logger
	fastClient   FastClient
	directFetch  api.DirectFetcher
	// rewarmSem bounds shed-refill goroutines — deliberately not the foreground fetchSem: sharing
	// it would starve the re-warm by the very demand it recovers from. Tracked by revalWg.
	rewarmSem chan struct{}
	// StreamingBufferBytesSet updates the streaming buffer bytes gauge;
	// nil-safe. Polled by the engine's background metrics loop.
	StreamingBufferBytesSet interface{ Set(float64) }
	// VaryCapHits is incremented when a variant is rejected; nil-safe.
	VaryCapHits interface{ Inc() }
	upstream    fasthttp.RequestHandler
	done        chan struct{}
	revalSem    chan struct{} // bounds concurrent SWR background goroutines
	// peerFetch asks a peer for a cached object. Returns nil, nil on
	// peer miss; errors fall through to origin. Nil in single-node mode.
	peerFetch func(ctx context.Context, peer api.PeerInfo, key api.Key, varyKey string) (*api.Object, error)
	// purgeBroadcast fans a data-plane invalidation out to peers; one
	// call per purged key. Nil in single-node mode.
	purgeBroadcast func(key api.Key)
	// onInvalidated reports each data-plane-invalidated URL to the engine for CDN propagation;
	// nil when disabled.
	onInvalidated func(url string)
	// onPeerVariantMismatch is called when servePeerHit rejects a
	// foreign-variant object. Nil in single-node mode.
	onPeerVariantMismatch func()
	// onResolverTwoStep: called when the ADR-0068 two-step resolution serves the variant; nil in
	// single-node mode.
	onResolverTwoStep func()
	// onResolverDerivedFallback: called when the ADR-0071 derivation proves wrong and the route
	// falls back to the two-step (+1 RPC per Vary cold miss); nil in single-node mode.
	onResolverDerivedFallback func()
	// peerPut forwards a freshly fetched object to the owner node (best-effort); nil in
	// single-node/eventual modes.
	peerPut func(ctx context.Context, owner api.PeerInfo, obj *api.Object)
	// variantSets tracks live variant keys per primary key to enforce MaxVariants; entries removed
	// on observed eviction, Delete, or when the primary is SIEVE-evicted. Protected by variantMu.
	variantSets     map[api.Key]map[api.Key]struct{}
	refreshSem      chan struct{}
	refreshRegistry *refreshRegistry
	fetchSem        chan struct{} // bounds concurrent foreground origin fetches; shared pool-level when wired via HandlerConfig.FetchSem
	// fetchWaitTimerPool reuses the fetchWaitTimeout timer across contended waits: a NewTimer per
	// contended miss was ~377 B / 7 allocs, dominating the shed path under saturation.
	fetchWaitTimerPool sync.Pool
	scheduler          *RefreshScheduler
	policy             *KeyPolicy // pre-compiled key policy (query + Vary); nil = none
	refreshLimiter     *refreshRateLimiter
	// ownerFn returns the peer that owns a cache key and whether the key
	// is local to this node. Nil in single-node mode.
	ownerFn func(key api.Key) (owner api.PeerInfo, isLocal bool)
	// stripPrefix is removed from the origin-bound URI (path+query) on every fetch; keys and
	// client surfaces keep the original path. Nil = no stripping (zero cost).
	stripPrefix []byte
	// pathRewrite applies request.path_rewrite to every origin-bound URI after strip_prefix; nil
	// on routes without it (zero cost). See PathRewrite for the hardening rules.
	pathRewrite *PathRewrite
	// uaBypass holds the compiled bypass_on_user_agent patterns (#771, ADR-0055); nil on
	// pattern-less routes, making both request-path gates a single nil check.
	uaBypass *uaBypass
	// reqHeaderSet sets (overrides) request headers on every origin-bound
	// fetch (request.header_set). nil = no-op.
	reqHeaderSet map[string]string
	// reqHeaderRemove skips the listed (lower-cased) request headers on
	// every origin-bound fetch (request.header_remove). nil = no-op.
	reqHeaderRemove map[string]bool
	// respHeaderSet sets response headers on every client-facing response, after the stored
	// headers (response.header_set). nil = no-op.
	respHeaderSet map[string]string
	// respHeaderRemove deletes the listed response headers from every
	// client-facing response (response.header_remove). nil = no-op.
	respHeaderRemove map[string]bool // canonical name set for Del
	routeName        string
	poolName         string
	// inflightStreams tracks in-progress streaming fetches for singleflight: the leader streams
	// while buffering; followers wait on done. Sharded by key hash — sync.Map allocates an entry
	// per miss and funnels through internal locks; sharded maps insert directly (0 allocs).
	// bypassCookieNames routes requests carrying a listed cookie name around the cache (#768),
	// same contract as bypassOnCookie; unlisted-only cookies participate normally. Empty scanner
	// = one bool read.
	inflightStreams   inflightTable
	bypassCookieNames cookieNameScanner
	// unstorableMemo suppresses fill flights for keys whose last fill settled no-store/private
	// within the window (ADR-0066 #2): re-parking could only cost the wait plus stagger before
	// the same own-fetch. Zero value usable.
	unstorableMemo unstorableMemo
	// nearCache is the deployment's experimental peer near-cache
	// (ADR-0088), shared by every route Handler of the engine and
	// inherited by route-constructed FastPathHandlers. Nil (the
	// default, experimental.near_cache unset) disables the near branch
	// everywhere: every *NearCache method is nil-safe.
	nearCache *NearCache
	// fp carries the route's freshness policy (fillPolicy) shared by buildObject, the sync-mode
	// fill cap, and the 304-refresh override. A value, so zero-value test Handlers get the zero
	// policy.
	fp                      fillPolicy
	refreshWg               sync.WaitGroup
	revalWg                 sync.WaitGroup // tracks in-flight SWR goroutines for shutdown
	maxObjectSize           int64          // skip storage past this size; 0 = no limit
	maxVariants             int            // variants per primary key; 0 = DefaultMaxVariants
	maxStreamingBufferBytes int64
	// maxStreamingBufferBytes caps total streaming buffer memory. 0 means
	// defaultMaxStreamingBufferBytes.
	streamingBufferBytes atomic.Int64
	// streamingBufferBytes tracks total bytes in live tee buffers; past maxStreamingBufferBytes,
	// new misses fall back to synchronous buffering (OOMKill prevention,
	// status-0-investigation.md).
	refreshPersistCycles int
	refreshMinScore      int64
	refreshTimeout       time.Duration
	refreshMargin        time.Duration
	maxResponseBytes     int64 // hard cap on body buffering; 0 = defaultMaxResponseBytes
	refreshMinHits       int
	fetchTimeout         time.Duration // bounds total origin fetch time; 0 = defaultFetchTimeout
	fetchWaitTimeout     time.Duration // semaphore wait bound; 0 = defaultFetchWaitTimeout
	closeOnce            sync.Once
	variantMu            sync.Mutex
	stayinAlive          bool
	// stayinLog samples the Info-level "stayin-alive: serving stale"
	// logs (issue #935): one atomic counter, first event plus 1-in-N.
	stayinLog stayinLogSampler
	// syncCDC mirrors downstream_freshness (ADR-0063): when true, serves carry a synthesized
	// CDN-Cache-Control (RFC 9213) capping downstream freshness at bouine's clock, and the
	// origin's CDC-family lines are removed. Set once at NewHandler.
	syncCDC bool
	// logCacheKeys gates SetUserValue("cacheKey") — the value is only
	// read by the access-log sampler (DataPlaneMetrics.shouldLogAccess).
	logCacheKeys   bool
	allowSetCookie bool // false (default): client-state headers (Set-Cookie, Set-Login) block
	// bypassOnCookie routes cookied requests entirely around the cache (ADR-0054): no lookup, no
	// storage, no in-flight sharing. False (default) keeps RFC 9111 semantics.
	bypassOnCookie bool
	// disabled holds the boot-resolved routes.*.cache.enabled: false
	// (ADR-0074); see HandlerConfig.Disabled.
	disabled bool
	// Refresh-before-expiry: when true, a background scheduler fires conditional revalidation at
	// TTL - margin, keeping objects perpetually fresh.
	refreshBeforeExpiry  bool
	refreshReactiveFirst bool
	// forwarded is the compiled request.forwarded policy (#769): client-identity injection on
	// origin-bound fetches only. Zero value = disabled.
	forwarded ForwardedPolicy
	// compression is the compiled routes.*.cache.compression policy (edge-compression.md); nil
	// = disabled (one nil check per fill). Never consulted on the hit path.
	compression *compressionPolicy
}

// HandlerConfig configures a cache Handler.
// HandlerConfig is the per-route cache handler configuration.
//
//nolint:govet // fieldalignment: fields follow the config-file order
type HandlerConfig struct {
	// StreamingFallback: incremented when a cacheable miss falls back to buffering because the
	// streaming memory cap was exceeded.
	StreamingFallback interface{ Inc() }
	// FetchShed, if non-nil, is incremented when a foreground origin fetch
	// sheds after waiting fetch_wait_timeout for a fetch-semaphore slot.
	FetchShed interface{ Inc() }
	// RewarmFill, if non-nil, is incremented when a shed miss schedules a
	// bounded background store refill (the post-ban re-warm allowance).
	RewarmFill interface{ Inc() }
	// FillBypass: incremented when an anonymous cold include-free miss skips the fill flight —
	// the key's last fill settled no-store/private within the memo window (ADR-0066 #2).
	FillBypass interface{ Inc() }
	// NearCache, when non-nil, enables the experimental peer
	// near-cache (ADR-0088) for this route: peer-fetched objects on
	// non-owned keys are admitted into a bounded local store and
	// served fresh from it instead of re-asking the owner. The engine
	// constructs ONE instance and shares it across route Handlers, so
	// invalidation (purge/refresh/ban) applied through any Handler
	// reaches the same near entries. Nil disables.
	NearCache *NearCache
	Store     storage.Store
	Logger    observability.Logger
	// Negative resolves per-status negative-caching TTLs (both config forms normalized); nil
	// disables negative caching.
	Negative *StatusTTL
	// FastClient performs origin fetches via fasthttp into a pooled *fasthttp.Response — no
	// intermediate header.Map or body allocations.
	FastClient FastClient
	// DirectFetch, when non-nil, serves the direct bypass path's fetches raw
	// (api.DirectFetcher); nil keeps the fasthttp flow.
	DirectFetch api.DirectFetcher
	// StripPrefix is removed from the request URI before fetching; the cache key and every
	// client-facing surface keep the original path (RouteRequest.StripPrefix). Empty = none.
	StripPrefix string
	// PathRewrite applies request.path_rewrite to every origin-bound URI after StripPrefix; nil
	// = none. Mutually exclusive with StripPrefix at the config layer.
	PathRewrite *PathRewrite
	// BypassOnUserAgent routes matching-User-Agent requests entirely around the cache (#771,
	// ADR-0055): the same contract as BypassOnCookie, triggered by UA match. Patterns validated
	// (capped count/length, `*` only wildcard, no lone `*`, no duplicates), compiled once. Default
	// nil: RFC 9111 semantics unchanged.
	BypassOnUserAgent []string
	// VaryCapHits, if non-nil, is incremented when a variant is rejected
	// because the variant cap is exceeded.
	VaryCapHits interface{ Inc() }
	// VaryDrift, if non-nil, counts detected Vary-declaration drifts
	// (ADR-0058); wired to bouine_vary_drift_total.
	VaryDrift varyDriftInc
	// StreamingBufferBytes, if non-nil, is set to the live tee-buffer total; polled by the
	// engine's metrics loop.
	StreamingBufferBytes interface{ Set(float64) }
	// PeerPut forwards a freshly fetched object to the key's owner via write-to-owner RPC (strong
	// cluster mode), so a non-owner miss still delivers the object to the owner. Best-effort; nil
	// in single-node/eventual modes.
	PeerPut func(ctx context.Context, owner api.PeerInfo, obj *api.Object)
	// PeerFetch is called on a miss when OwnerFn reports a remote owner: RequestKey carries the
	// key, varyKey the computed Vary assertion — a peer MUST NOT return an object whose Vary
	// dimension set differs (RFC 9111 §4.1); the handler re-verifies and treats mismatch as a
	// miss. nil,nil = peer miss; errors = misses (origin fallback, debug-logged).
	PeerFetch func(ctx context.Context, peer api.PeerInfo, key api.Key, varyKey string) (*api.Object, error)
	// PurgeBroadcast fans a data-plane purge out to peers, once per key invalidated by an unsafe
	// method (RFC 9111 §4.4), including Location/Content-Location keys, regardless of the local
	// owned result — in strong mode the invalidating request may land on a non-owner. Nil in
	// single-node mode. Implementations coalesce bursts (10 ms flush window).
	PurgeBroadcast func(key api.Key)
	// OnInvalidated receives each absolute URL invalidated by an unsafe method (RFC 9111 §4.4),
	// after the local purge and broadcast, for downstream CDN propagation — the request's own URL
	// plus same-host Location targets (cross-host targets purge locally only: a foreign-host CDN
	// purge targets another zone). Must not block: called on the proxied response path.
	OnInvalidated func(url string)
	// OnPeerVariantMismatch: called when a peer-fetched object is rejected because its stored
	// variant does not select this request (RFC 9111 §4.1 re-verified); wired to the consumer-side
	// mismatch metric. Nil in single-node mode.
	OnPeerVariantMismatch func()
	// OnResolverTwoStep: called when the ADR-0068 two-step resolution completes (resolver
	// fetched from the owner, variant derived, served); wired to the resolver-answers metric.
	OnResolverTwoStep func()
	// OnResolverDerivedFallback: called when the ADR-0071 derived ask falls back to the ADR-0068
	// two-step because the metadata carried a Vary list beyond the policy-derived one — every Vary
	// cold miss costs one extra RPC until the origin stops; wired to the fallback metric.
	OnResolverDerivedFallback func()
	Upstream                  fasthttp.RequestHandler
	// OwnerFn, if non-nil, enables cluster routing: the key's owner and whether it is local.
	// nil = single-node mode, every miss goes to origin.
	OwnerFn func(key api.Key) (owner api.PeerInfo, isLocal bool)
	// Policy encodes this route's key construction rules (query stripping/keeping/prefix/empty/
	// dedup, Vary exclusion); nil means no policy.
	Policy *KeyPolicy
	// RefreshMetrics records background refresh activity. Nil when the
	// feature is disabled or metrics are not configured.
	RefreshMetrics *observability.RefreshMetrics
	// RouteName labels refresh metrics. Set from the route's config name.
	RouteName string
	// PoolName is stamped onto fast-path hits for the metrics upstream_pool label; empty for
	// pool-less routes.
	PoolName string

	// RequestHeaderSet sets the listed headers on every origin-bound fetch, overriding client
	// values — applied before fetch/bypass/revalidation and the Vary computation, so every
	// downstream surface sees the rewritten value (RouteRequest.HeaderSet).
	RequestHeaderSet map[string]string
	// RequestHeaderRemove removes the listed headers from the origin-bound fetch
	// (HeaderRemove contract); names lower-cased at construction for O(1) skips.
	RequestHeaderRemove []string
	// BypassOnCookieNames routes requests carrying any listed cookie name around the cache —
	// BypassOnCookie's contract scoped to names (#768): case-insensitive name-token matches,
	// never values or substrings; unlisted-only cookies participate per RFC 9111. In-flight
	// sharing is refused for EVERY cookied request by collapseDenied (ADR-0054) regardless of
	// this list. (Disabled resolves cache.enabled: false, ADR-0074 — the bypass gate held open
	// permanently at boot; unsafe methods keep RFC 9111 §4.4 invalidation; no fast path, no
	// refresh/cluster/purge wiring.)
	BypassOnCookieNames []string
	// ResponseHeaderSet sets the listed headers on every emitted response — hit, stale,
	// revalidated, miss, bypass — after the stored headers (RouteResponse.HeaderSet). Set
	// replaces any origin value.
	ResponseHeaderSet map[string]string
	// ResponseHeaderRemove removes the listed headers from every emitted response, after the
	// stored headers are written (RouteResponse.HeaderRemove).
	ResponseHeaderRemove []string
	// DefaultSWR is applied to every stored object when the origin does not
	// send stale-while-revalidate. Zero leaves the object at origin semantics.
	DefaultSWR time.Duration
	// RefreshMinScore is the minimum refresh priority score (staleHits ×
	// BodySize) required for re-scheduling. Zero disables the score gate.
	RefreshMinScore int64
	// MaxStreamingBufferBytes caps total live tee-buffer bytes across this route's miss-fetches;
	// exceeded → new cacheable misses fall back to synchronous buffering. Zero = 64 MiB.
	MaxStreamingBufferBytes int64
	// FetchSem is the shared fetch-semaphore channel provided by the origin
	// pool (Pool.FetchSem). When set, all handlers wired to the same pool
	// share this one semaphore — concurrent origin fetches across every route
	// are bounded by a single queue, and the fasthttp.Client's MaxConnsPerHost
	// is 0 (unlimited) so a slot holder never waits a second time inside the
	// client. When nil, NewHandler creates a private semaphore sized by
	// defaultFetchConcurrency (used by tests and non-pool clients).
	FetchSem chan struct{}
	// MaxVariants caps stored variants per primary key. RFC 9110 §12.5.5 — unbounded variants
	// are a DoS vector. Zero = DefaultMaxVariants.
	MaxVariants int
	// MaxResponseBytes hard-limits body data buffered during a fetch; exceeded → aborted fetch,
	// 502 to the client. Distinct from MaxObjectSize, which only prevents storage after buffering.
	// Zero = 4 MiB.
	MaxResponseBytes int64
	// MaxObjectSize, when > 0, skips caching for larger bodies — still proxied. Zero = no limit.
	MaxObjectSize int64
	// DefaultSIE is applied to every stored object when the origin does not
	// send stale-if-error. Zero disables SIE fallback for this route.
	DefaultSIE time.Duration
	// OverrideTTL, when > 0, forces bouine's storage TTL regardless of the upstream freshness
	// headers; the upstream headers forward unaltered. RFC 9111 boolean directives (no-store,
	// private, no-cache, must-revalidate) are always honoured — only the numeric lifetime changes.
	OverrideTTL time.Duration
	// SWROverride, when > 0, forces the SWR window stamped onto stored objects — the SWR sibling
	// of OverrideTTL (ADR-0083). Wins over both the origin directive and DefaultSWR; content
	// responses only (status < 400), not jittered (fillPolicy.swrOverrideFor).
	SWROverride time.Duration
	// DefaultTTL is the operator TTL when the origin sends no explicit freshness; zero = heuristic
	// or uncacheable.
	DefaultTTL time.Duration
	// Compression is the routes.*.cache.compression block (edge-compression.md); zero value
	// disables. Compiled once at boot; one nil check per fill, never on the hit path.
	Compression CompressionSpec
	// JitterPercent adds random ±N% to TTLs (0–50). 0 disables.
	JitterPercent int
	// RefreshMargin is the duration before TTL expiry at which the
	// background refresh fires.
	RefreshMargin time.Duration
	// RefreshTimeout bounds a single background refresh fetch.
	RefreshTimeout time.Duration
	// RefreshConcurrency bounds concurrent background refresh fetches.
	RefreshConcurrency int
	// RefreshMinHits is the minimum hits per TTL window for re-scheduling after a background
	// refresh; zero disables the gate.
	RefreshMinHits int
	// RefreshPersistCycles keeps refreshing for N additional TTL cycles after the popularity gate
	// would block (decremented per unpopular refresh, reset by any popular one). Zero = the gate
	// kills re-scheduling immediately. Requires refresh_min_hits > 0.
	RefreshPersistCycles int
	// FetchTimeout bounds the total fetch (header + body); exceeded → aborted fetch, fetchResult
	// error. Zero = 60s. Replaces the blanket data-plane WriteTimeout.
	FetchTimeout time.Duration
	// FetchWaitTimeout bounds the semaphore wait before shedding (stale, or 503 + Retry-After).
	// Zero = 100ms; negatives rejected by validation. Route-level, like fetch_timeout.
	FetchWaitTimeout time.Duration
	// RefreshMaxRPS caps background refresh fetches per second per route.
	// Zero means no limit.
	RefreshMaxRPS int
	// Forwarded injects client-identity headers (XFF/Proto/Host, Via) on every origin-bound
	// fetch (#769) — outbound construction only: never the hit path, key, or stored RequestInfo.
	// Zero value = no-op.
	Forwarded ForwardedPolicy
	// RefreshReactiveFirst skips proactive refresh for new objects, relying on SWR promotion.
	// Requires StaleWhileRevalidate > 0 and RefreshMinHits > 0.
	RefreshReactiveFirst bool
	// StayinAlive enables emergency stale mode: serve cached objects
	// indefinitely when the upstream is unreachable or returning 5xx.
	StayinAlive bool
	// LogCacheKeys gates the SetUserValue("cacheKey") store on miss/revalidate/bypass — read only
	// by the access-log sampler; without an access logger the store is a wasted per-request alloc.
	LogCacheKeys bool
	// DownstreamFreshness mirrors routes.*.cache.downstream_freshness (ADR-0063): "sync"
	// synthesizes CDN-Cache-Control (RFC 9213) on every client-facing serve class so a downstream
	// CDN's clock cannot outlive bouine's; any other value forwards headers as today.
	DownstreamFreshness string
	// RefreshBeforeExpiry enables proactive background conditional
	// revalidation. A background timer fires at TTL - margin.
	RefreshBeforeExpiry bool
	// AllowSetCookie controls caching of client-state responses (Set-Cookie, Set-Login — both
	// per-user session state, ADR-0067). Default false: unconditionally blocked, matching nginx's
	// safe default (no session-state replay). True: cached per RFC 9111 with the client-state
	// header stripped from the stored object.
	AllowSetCookie bool
	// BypassOnCookie routes cookied requests entirely around the cache (ADR-0054): no lookup, no
	// storage, no in-flight sharing — for personalized SSR routes. Default false: RFC 9111.
	BypassOnCookie bool
	// BypassOnCookieNames routes requests carrying any listed cookie name around the cache —
	// BypassOnCookie's contract scoped to names (#768): case-insensitive name tokens, never values
	// or substrings; unlisted-only cookies participate per RFC 9111. In-flight sharing is refused
	// for EVERY cookied request by collapseDenied (ADR-0054) regardless of this list.
	Disabled bool
}

// FastClient performs an origin fetch into a pooled *fasthttp.Response; the caller releases it.
// The pooled request carries method, URI, and headers set by the caller; the context bounds
// timeout/cancellation.
type FastClient interface {
	Do(ctx context.Context, req *fasthttp.Request, resp *fasthttp.Response) error
	// DoDeadline bounds the fetch by an absolute deadline enforced via kernel connection
	// deadlines — no context timer, no goroutine, and (unlike a context Do) actually enforced on
	// production transports. Preferred for foreground fetches.
	DoDeadline(req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error
}

// acquireFetchSlot takes a foreground fetch-semaphore slot, bounded by fetchWaitTimeout. When
// the handler is wired to an origin pool (HandlerConfig.FetchSem), the semaphore is shared
// pool-level and the fasthttp.Client's MaxConnsPerHost is 0 — this is the only queue; a slot
// holder never waits a second time inside the client for a connection. Happy path: non-blocking
// send, zero allocs; the timer is created only when momentarily full. On expiry the fetch sheds
// with ErrFetchShed → stale-on-shed or 503 + Retry-After (#562) — the old shape parked forever
// with a dead cancellation arm. fetch_timeout still starts only after this returns: it bounds
// the fetch, not the queue (TestDoFetchTimeoutStartsAfterSemaphore).
func (h *Handler) acquireFetchSlot() error {
	select {
	case h.fetchSem <- struct{}{}:
		return nil
	default:
	}
	// Contended: reuse a pooled timer (~377 B / 7 allocs per contended miss). A nil pool (bare
	// struct-literal Handlers) falls back to a fresh timer — the pool is an optimization.
	var tp *time.Timer
	if h.fetchWaitTimerPool.New != nil {
		tp = h.fetchWaitTimerPool.Get().(*time.Timer)
	} else {
		tp = time.NewTimer(time.Hour)
	}
	if !tp.Stop() {
		select {
		case <-tp.C:
		default:
		}
	}
	tp.Reset(h.fetchWaitTimeout)
	defer func() {
		if !tp.Stop() {
			select {
			case <-tp.C:
			default:
			}
		}
		if h.fetchWaitTimerPool.New != nil {
			h.fetchWaitTimerPool.Put(tp)
		}
	}()
	select {
	case h.fetchSem <- struct{}{}:
		return nil
	case <-tp.C:
		if h.FetchShedInc != nil {
			h.FetchShedInc.Inc()
		}
		return fmt.Errorf("origin fetch queue wait exceeded %s: %w", h.fetchWaitTimeout, ErrFetchShed)
	}
}

// doFastFetch invokes the fast client with the fetch timeout as an absolute deadline; without
// one configured (only via direct field mutation — NewHandler always defaults it) it falls back
// to an undeadlined context Do.
func (h *Handler) doFastFetch(req *fasthttp.Request, resp *fasthttp.Response) error {
	if h.fetchTimeout > 0 {
		return h.fastClient.DoDeadline(req, resp, time.Now().Add(h.fetchTimeout))
	}
	return h.fastClient.Do(context.Background(), req, resp)
}

// targetPath returns the path portion of a raw request-target — the bytes the slow path's key
// hashes — without allocating. Origin-form used as-is up to the query; absolute-form reduces to
// its path; anything else returns nil (parse fallback). The query crosses verbatim.
func targetPath(uri []byte) []byte {
	rest := uri
	if len(rest) > 0 && rest[0] != '/' {
		i := bytes.Index(rest, sSlashSlashSlash)
		if i < 0 {
			return nil
		}
		rest = rest[i+3:]
		pathStart := -1
		for j := 0; j < len(rest); j++ {
			switch rest[j] {
			case '/':
				pathStart = j
			case '?', '#':
				// Authority ends with an empty path.
				return header.S2b("/")
			}
			if pathStart >= 0 {
				break
			}
		}
		if pathStart < 0 {
			return nil // authority only, no path
		}
		rest = rest[pathStart:]
	}
	if q := bytes.IndexByte(rest, '?'); q >= 0 {
		rest = rest[:q]
	}
	if f := bytes.IndexByte(rest, '#'); f >= 0 {
		rest = rest[:f]
	}
	return rest
}

// sSlashSlashSlash is the "://" separator of an absolute-form target.
var sSlashSlashSlash = []byte("://")

// canonicalOriginTarget normalizes the raw target's path exactly the way the cache key does —
// through fasthttp's own parser, so they can never drift (#847, AUD-04): the origin must
// receive the identity the key claims (the raw target was once forwarded verbatim, so /a/../b
// and /b shared a key while the origin saw two targets). Absolute-form with a canonical path
// passes through. The query is preserved verbatim — the key sorts it, but sending the sorted
// form would change duplicate-param and order semantics (cache.key.dedup is the opt-in).
// Canonical spellings: one scan, zero allocs; only flagged spellings pay the parse. Miss-path
// only (via originURI).
func canonicalOriginTarget(uri []byte) []byte {
	if len(uri) == 0 {
		return uri
	}
	if !pathNeedsNormalization(targetPath(uri)) {
		return uri
	}
	u := fasthttp.AcquireURI()
	defer fasthttp.ReleaseURI(u)
	if err := u.Parse(nil, uri); err != nil {
		// Unparseable: forward verbatim — the slow path keys the same bytes (its ctx parse failed
		// the same way), so cache and origin still agree.
		return uri
	}
	out := make([]byte, 0, len(uri))
	out = append(out, u.Path()...)
	if q := u.QueryString(); len(q) > 0 {
		out = append(out, '?')
		out = append(out, q...)
	}
	return out
}

// originURI returns the origin-bound form of uri: strip prefix removed and path_rewrite
// applied when configured — the single choke point every origin-bound URI passes through
// (miss, invalidating proxy, revalidate, background refresh/refill, stream, upstream fallbacks).
// Keys, ban matching, purges, Location resolution, and client surfaces keep the original uri.
func (h *Handler) originURI(uri []byte) []byte {
	// Normalize BEFORE stripping: the key hashes the normalized path (prefix included), so the
	// prefix match must see the form a clean spelling would produce — /a/../api/x strips like
	// /api/x.
	uri = canonicalOriginTarget(uri)
	uri = StripRequestURI(h.stripPrefix, uri)
	if h.pathRewrite != nil {
		return h.pathRewrite.RewriteURI(uri)
	}
	return uri
}

// rewriteRequestCtx applies the request-side rewrite directives to the ctx before headers are
// copied to the origin request — covers the Vary variant computation too. No-op without
// directives.
func (h *Handler) rewriteRequestCtx(ctx *fasthttp.RequestCtx) {
	if h.reqHeaderRemove != nil {
		for name := range h.reqHeaderRemove {
			ctx.Request.Header.Del(name)
		}
	}
	if h.reqHeaderSet != nil {
		for k, v := range h.reqHeaderSet {
			ctx.Request.Header.Set(k, v)
		}
	}
}

// rewriteOutboundAE normalizes Accept-Encoding on the origin request to the bucket's canonical
// token (or removes it for identity) — the pairing half of AE bucketing (bucketing.md §2.1): the
// key claims a bucket, so the origin must be asked for exactly that coding (a deflate-only origin
// storing deflate bytes under the gzip bucket would hand a gzip-only client undecodable bytes;
// inability falls back to identity for the whole bucket). Miss/revalidate/refill only. identity
// is REMOVED, not set — some origins treat a bare identity token as refusal and add Vary noise.
// Accept-Language gets the same pairing (plan §10.4): the winner tag per bucket; unbucketable
// chains stay untouched (they key via the legacy normalization).
func (h *Handler) rewriteOutboundAE(hdr *fasthttp.RequestHeader) {
	if h.policy.verbatimEncoding() {
		return
	}
	bucket := encodingBucket(string(hdr.Peek(header.AcceptEncoding)))
	if bucket == "identity" {
		hdr.Del(header.AcceptEncoding)
	} else {
		hdr.Set(header.AcceptEncoding, bucket)
	}
	if lang, ok := langBucket(string(hdr.Peek(header.AcceptLanguage))); ok {
		hdr.Set(header.AcceptLanguage, lang)
	}
}

// applyResponseRewrites applies the route's response rewrites in place — remove first, then
// set (Set replaces any origin value). Called on every emitted response; no-op without
// directives.
func (h *Handler) applyResponseRewrites(dst *fasthttp.ResponseHeader) {
	if h.respHeaderRemove != nil {
		for name := range h.respHeaderRemove {
			dst.Del(name)
		}
	}
	if h.respHeaderSet != nil {
		for k, v := range h.respHeaderSet {
			dst.Set(k, v)
		}
	}
}

// NewHandler creates a caching handler.
//
//nolint:funlen,gocyclo // 82 lines: initialization is inherently sequential; the rewrite-directive blocks add four flat branches
func NewHandler(cfg HandlerConfig) *Handler {
	cfg.Logger = observability.ResolveLogger(cfg.Logger)
	fp := fillPolicy{
		neg:         cfg.Negative,
		defaultTTL:  cfg.DefaultTTL,
		overrideTTL: cfg.OverrideTTL,
		defaultSWR:  cfg.DefaultSWR,
		swrOverride: cfg.SWROverride,
		defaultSIE:  cfg.DefaultSIE,
		jitterPct:   cfg.JitterPercent,
	}
	h := &Handler{
		upstream:                  cfg.Upstream,
		fastClient:                cfg.FastClient,
		directFetch:               cfg.DirectFetch,
		stripPrefix:               []byte(cfg.StripPrefix),
		pathRewrite:               cfg.PathRewrite,
		store:                     cfg.Store,
		logger:                    cfg.Logger,
		fp:                        fp,
		stayinAlive:               cfg.StayinAlive,
		logCacheKeys:              cfg.LogCacheKeys,
		variantSets:               make(map[api.Key]map[api.Key]struct{}),
		VaryCapHits:               cfg.VaryCapHits,
		VaryDriftInc:              cfg.VaryDrift,
		StreamingBufferBytesSet:   cfg.StreamingBufferBytes,
		StreamingFallbackInc:      cfg.StreamingFallback,
		FetchShedInc:              cfg.FetchShed,
		RewarmFillInc:             cfg.RewarmFill,
		FillBypassInc:             cfg.FillBypass,
		nearCache:                 cfg.NearCache,
		ownerFn:                   cfg.OwnerFn,
		peerFetch:                 cfg.PeerFetch,
		onPeerVariantMismatch:     cfg.OnPeerVariantMismatch,
		onResolverTwoStep:         cfg.OnResolverTwoStep,
		onResolverDerivedFallback: cfg.OnResolverDerivedFallback,
		peerPut:                   cfg.PeerPut,
		purgeBroadcast:            cfg.PurgeBroadcast,
		onInvalidated:             cfg.OnInvalidated,
		allowSetCookie:            cfg.AllowSetCookie,
		syncCDC:                   cfg.DownstreamFreshness == downstreamSync,
		bypassOnCookie:            cfg.BypassOnCookie,
		disabled:                  cfg.Disabled,
		uaBypass:                  compileUABypass(cfg.BypassOnUserAgent),
		bypassCookieNames:         newCookieNameScanner(cfg.BypassOnCookieNames),
		maxObjectSize:             cfg.MaxObjectSize,
		maxVariants:               cfg.MaxVariants,
		maxResponseBytes:          cfg.MaxResponseBytes,
		policy:                    cfg.Policy,
		refreshBeforeExpiry:       cfg.RefreshBeforeExpiry,
		refreshMargin:             cfg.RefreshMargin,
		refreshTimeout:            cfg.RefreshTimeout,
		refreshMinHits:            cfg.RefreshMinHits,
		refreshPersistCycles:      cfg.RefreshPersistCycles,
		refreshMinScore:           cfg.RefreshMinScore,
		refreshReactiveFirst:      cfg.RefreshReactiveFirst,
		routeName:                 cfg.RouteName,
		poolName:                  cfg.PoolName,
		compression:               newCompressionPolicy(cfg.Compression),
		done:                      make(chan struct{}),
	}
	if h.maxResponseBytes == 0 {
		h.maxResponseBytes = defaultMaxResponseBytes
	}
	if h.maxVariants <= 0 {
		h.maxVariants = DefaultMaxVariants
	}
	h.maxStreamingBufferBytes = cfg.MaxStreamingBufferBytes
	if h.maxStreamingBufferBytes <= 0 {
		h.maxStreamingBufferBytes = defaultMaxStreamingBufferBytes
	}
	if cfg.FetchSem != nil {
		// Shared pool-level semaphore: one queue across all routes on this
		// pool. The fasthttp.Client's MaxConnsPerHost is 0, so a slot holder
		// never queues a second time inside the client.
		h.fetchSem = cfg.FetchSem
	} else {
		h.fetchSem = make(chan struct{}, defaultFetchConcurrency)
	}
	h.fetchWaitTimerPool.New = func() any { return time.NewTimer(time.Hour) }
	h.fetchTimeout = cfg.FetchTimeout
	if h.fetchTimeout <= 0 {
		h.fetchTimeout = defaultFetchTimeout
	}
	h.fetchWaitTimeout = cfg.FetchWaitTimeout
	if h.fetchWaitTimeout <= 0 {
		h.fetchWaitTimeout = defaultFetchWaitTimeout
	}

	// Wire refresh-before-expiry.
	if h.refreshBeforeExpiry {
		if h.refreshTimeout <= 0 {
			h.refreshTimeout = defaultRefreshTimeout
		}
		rc := cfg.RefreshConcurrency
		if rc <= 0 {
			rc = defaultRefreshConcurrency
		}
		h.refreshSem = make(chan struct{}, rc)
		h.refreshRegistry = newRefreshRegistry()
		h.scheduler = NewRefreshScheduler(
			h.triggerBgRefresh,
			h.lookupForRefresh,
		)
		h.scheduler.Start()
		if cfg.RefreshMaxRPS > 0 {
			h.refreshLimiter = newRefreshRateLimiter(cfg.RefreshMaxRPS)
		}
		if cfg.RefreshMetrics != nil && cfg.RouteName != "" {
			h.refreshMetrics = cfg.RefreshMetrics.ForRoute(cfg.RouteName)
		} else {
			h.refreshMetrics = observability.RefreshMetricsForRoute{
				IncTotal:        func(string) {},
				IncErrors:       func(string) {},
				IncSkips:        func(string) {},
				IncInFlight:     func() {},
				DecInFlight:     func() {},
				SetScheduled:    func(float64) {},
				SetRegistrySize: func(float64) {},
			}
		}
	}

	h.revalSem = make(chan struct{}, defaultRevalConcurrency)
	h.rewarmSem = make(chan struct{}, defaultRewarmConcurrency)
	h.inflightStreams = newInflightTable()

	// Header rewrite policy, pre-canonicalized at construction: per-request work is map lookups
	// and setter calls; nil checks cost nothing on routes without directives.
	if len(cfg.RequestHeaderSet) > 0 {
		h.reqHeaderSet = cfg.RequestHeaderSet
	}
	if len(cfg.RequestHeaderRemove) > 0 {
		m := make(map[string]bool, len(cfg.RequestHeaderRemove))
		for _, name := range cfg.RequestHeaderRemove {
			m[strings.ToLower(name)] = true
		}
		h.reqHeaderRemove = m
	}
	// Client-identity forwarding (#769). The chain cap is defaulted here as well as in
	// config.Validate so hand-constructed configs cannot bypass the bound.
	if cfg.Forwarded.Enabled() {
		h.forwarded = cfg.Forwarded
		if h.forwarded.MaxAppend <= 0 {
			h.forwarded.MaxAppend = defaultForwardedMaxAppend
		}
	}
	if len(cfg.ResponseHeaderSet) > 0 {
		h.respHeaderSet = cfg.ResponseHeaderSet
	}
	if len(cfg.ResponseHeaderRemove) > 0 {
		m := make(map[string]bool, len(cfg.ResponseHeaderRemove))
		for _, name := range cfg.ResponseHeaderRemove {
			m[header.InternKey(name)] = true
		}
		h.respHeaderRemove = m
	}

	return h
}

// Close drains in-flight background goroutines (refresh, SWR) and stops the scheduler — before
// store.Close(), preventing use-after-close panics. Safe to call multiple times.
func (h *Handler) Close(ctx context.Context) error {
	h.closeOnce.Do(func() {
		close(h.done)
	})
	if h.scheduler != nil {
		h.scheduler.Stop()
	}

	// Drain refresh/SWR/refill goroutines; a zero WaitGroup returns immediately — safe in all
	// configurations.
	done := make(chan struct{})
	go func() {
		h.refreshWg.Wait()
		h.revalWg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Purge invalidates a primary key and every Vary variant under it (RFC 9111 §4.4: invalidating
// a resource invalidates all stored variants). owned=true when this handler had the key; false
// means no store mutation.
func (h *Handler) Purge(ctx context.Context, primaryKey api.Key) (bool, error) {
	// The experimental near-cache (ADR-0088) holds peer-fetched copies
	// for non-owned keys; the purge broadcast reaches this surface on
	// every node, so the near copy dies with the owner's copy.
	h.nearCache.Purge(ctx, primaryKey)
	h.variantMu.Lock()
	set := h.variantSets[primaryKey]
	delete(h.variantSets, primaryKey)
	h.variantMu.Unlock()

	if len(set) == 0 && !h.store.Has(primaryKey) {
		return false, nil
	}

	// Best-effort variant deletes: a missing key is not an error
	// (SIEVE may have evicted it already).
	for vk := range set {
		_ = h.store.Delete(ctx, vk)
		if h.refreshRegistry != nil {
			h.refreshRegistry.Unregister(vk)
		}
	}
	if err := h.store.Delete(ctx, primaryKey); err != nil {
		return true, err
	}
	if h.refreshRegistry != nil {
		h.refreshRegistry.Unregister(primaryKey)
	}
	return true, nil
}

// SoftPurge marks an object stale without deleting it (Varnish "refresh"): the next request
// serves stale under SWR or revalidates under SIE; with neither window it falls back to a hard
// delete — no graceful mode without a grace window. Returns (true, nil) soft-purged,
// (false, nil) not found, (true, err) on store failure.
func (h *Handler) SoftPurge(ctx context.Context, primaryKey api.Key) (bool, error) {
	// Near entries carry no grace windows (ADR-0088 admission zeroes
	// them), so a refresh's soft-purge is a hard delete on this
	// surface: the next request re-fetches fresh from the owner.
	h.nearCache.Refresh(ctx, primaryKey)
	// Snapshot variant keys under variantMu: iterating the live set after unlock races concurrent
	// registrations — an unrecoverable concurrent-map fatal (#880).
	h.variantMu.Lock()
	set := h.variantSets[primaryKey]
	keys := make([]api.Key, 0, len(set)+1)
	keys = append(keys, primaryKey)
	for vk := range set {
		keys = append(keys, vk)
	}
	h.variantMu.Unlock()

	owned := false
	for _, key := range keys {
		obj, _, err := h.store.Get(ctx, key)
		if err != nil || obj == nil {
			continue
		}
		owned = true

		// No SWR or SIE window: the stale body would never be servable — hard delete so the next
		// request fetches from origin.
		if obj.StaleWhileRevalidate == 0 && obj.StaleIfError == 0 {
			_ = h.store.Delete(ctx, key)
			if h.refreshRegistry != nil {
				h.refreshRegistry.Unregister(key)
			}
			continue
		}

		// TTL zero, StoredAt one second past: Fresh(now) guaranteed false, and the SWR window
		// measures from the soft-purge time — a fresh window for the background revalidation.
		softPurged := obj.CloneForRefresh()
		softPurged.StoredAt = time.Now().Add(-1 * time.Second)
		softPurged.TTL = 0
		softPurged.Hits = 0
		if err := h.store.Put(ctx, key, softPurged); err != nil {
			return owned, err
		}
	}

	if !owned && !h.store.Has(primaryKey) {
		return false, nil
	}
	return owned, nil
}

// lookupForRefresh returns the stored object for key when still fresh; nil when gone or stale.
// Used by the scheduler's compaction pass.
func (h *Handler) lookupForRefresh(key api.Key) *api.Object {
	ctx, cancel := context.WithTimeout(context.Background(), refreshGetTimeout)
	defer cancel()
	obj, _, err := h.store.Get(ctx, key)
	if err != nil || obj == nil {
		return nil
	}
	if !obj.Fresh(time.Now()) {
		return nil
	}
	return obj
}

// triggerBgRefresh is the scheduler's callback when a key's refreshAt elapses: checks freshness,
// then spawns the conditional background fetch.
func (h *Handler) triggerBgRefresh(key api.Key) {
	select {
	case <-h.done:
		return
	default:
	}

	ctx, cancel := context.WithTimeout(context.Background(), refreshGetTimeout)
	obj, _, err := h.store.Get(ctx, key)
	cancel()
	if err != nil || obj == nil {
		if h.refreshRegistry != nil {
			h.refreshRegistry.Unregister(key)
		}
		h.refreshMetrics.IncSkips("not_found")
		return
	}
	if !obj.Fresh(time.Now()) {
		if h.refreshRegistry != nil {
			h.refreshRegistry.Unregister(key)
		}
		h.refreshMetrics.IncSkips("stale")
		return
	}

	if h.refreshLimiter != nil && !h.refreshLimiter.Allow(time.Now()) {
		delay := time.Duration(100+rand.IntN(400)) * time.Millisecond //nolint:gosec // G404: jitter for deferral, not crypto
		h.scheduler.Schedule(key, time.Now().Add(delay))
		h.refreshMetrics.IncSkips("rate_limited")
		return
	}

	staleHits := h.store.WindowHits(key)

	select {
	case h.refreshSem <- struct{}{}:
	default:
		h.refreshMetrics.IncSkips("semaphore_full")
		return
	}

	h.refreshWg.Add(1)
	h.refreshMetrics.IncInFlight()
	go func() {
		defer func() {
			h.refreshWg.Done()
			<-h.refreshSem
			h.refreshMetrics.DecInFlight()
		}()

		bgCtx, bgCancel := context.WithTimeout(
			context.Background(),
			h.refreshTimeout,
		)
		defer bgCancel()

		// Cancel the refresh if the handler is shutting down so
		// we don't call store.Put on a closed store.
		go func() {
			select {
			case <-h.done:
				bgCancel()
			case <-bgCtx.Done():
			}
		}()

		h.doBackgroundRefresh(bgCtx, key, obj, staleHits)
	}()
}

// doBackgroundRefresh performs the conditional refresh: 304 → TTL refreshed in place; 200 →
// object replaced; error → re-scheduled with backoff.
func (h *Handler) doBackgroundRefresh(ctx context.Context, key api.Key, stale *api.Object, staleHits int64) {
	entry := h.refreshRegistry.Lookup(key)
	if entry == nil {
		h.refreshMetrics.IncSkips("not_registered")
		return
	}

	u, err := url.Parse(entry.url)
	if err != nil {
		h.refreshRegistry.Unregister(key)
		h.refreshMetrics.IncSkips("bad_url")
		return
	}

	// Replay the captured client identity, NOT the parsed URL: entry.url is origin-form, so
	// u.Host/u.Scheme are empty — deriving Host from the parse once left the outbound Host empty
	// and the pool dial refilled it from the POOL TARGET, silently bypassing preserve_host (the
	// 2026-11-19 incident: an origin keying on Host got the internal pool hostname and 500'd).
	// entry.host/tls are the triggering request's own pair — byte-for-byte what a foreground
	// fetch of the same key would send. u is still parsed for Path.
	ri := RequestInfo{
		Method: entry.method,
		URI:    entry.url,
		Host:   entry.host,
		Path:   u.Path,
		TLS:    entry.tls,
		Header: entry.header.Clone(),
	}
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod(ri.GetMethod())
	req.SetRequestURI(string(h.originURI([]byte(ri.GetURI()))))
	req.Header.SetHost(ri.GetHost())
	ri.Header.Range(func(k, v string) bool {
		req.Header.Set(k, v)
		return true
	})
	// Normalize AE to the bucket token so the refreshed variant
	// matches the key's bucket claim (see rewriteOutboundAE).
	h.rewriteOutboundAE(&req.Header)
	// Client-identity headers (#769) from the captured request info — no XFF append on background
	// fetches (see applyForwardedInfo).
	h.applyForwardedInfo(&req.Header, ri)
	setConditionalHeaders(func(k, v string) { req.Header.Set(k, v) }, stale)

	// Detached root span: the triggering request is gone; still attribute-bearing so slow
	// refreshes are filterable in Tempo.
	spanCtx, span := tracing.StartOriginSpan(
		ctx, []byte(ri.GetMethod()), []byte(ri.GetPath()), h.poolName, h.routeName,
	)
	defer span.End()

	res := h.collapsedFetchBg(spanCtx, req, key, ri)
	if res.Err != nil {
		// A failed fetch must not export as a clean span.
		tracing.RecordError(span, res.Err)
		h.scheduleRefreshRetry(key, stale, res.Err)
		return
	}

	// Don't store if the handler is shutting down — the store may
	// close before or during the Put.
	if ctx.Err() != nil {
		return
	}

	if res.StatusCode == fasthttp.StatusNotModified {
		refreshed := h.refreshFrom304(stale, res, ri, time.Now())
		h.detectVaryDrift(ctx, stale, ri, res.StatusCode, refreshed.VaryValue)
		h.storeObject(ctx, key, refreshed, ri, true, staleHits, false)
		h.refreshMetrics.IncTotal("304")
		return
	}

	resMap := res.Header.ToMap()
	if IsCacheableWithDefault(res.StatusCode, ri.Header, resMap, h.fp.neg, h.fp.defaultTTL) {
		if reason := h.skipStoreReason(resMap, len(res.Body)); reason != "" {
			h.refreshMetrics.IncSkips(reason)
			return
		}
		h.detectVaryDrift(ctx, stale, ri, res.StatusCode, effectiveVary(resMap, h.policy))
		obj := h.buildObject(key, ri, res, resMap, nil, time.Now())
		obj.Hits = 0
		h.storeObject(ctx, key, obj, ri, true, staleHits, res.bodyOwned)
		h.refreshMetrics.IncTotal("200")
		return
	}
	h.refreshMetrics.IncSkips("uncacheable")
}

// scheduleRefreshRetry records the failure metrics and re-schedules at half the remaining TTL,
// bounded by refresh_margin, floored at 1s; no retry once fully expired.
func (h *Handler) scheduleRefreshRetry(key api.Key, stale *api.Object, refreshErr error) {
	h.refreshMetrics.IncTotal("error")
	h.refreshMetrics.IncErrors(errorType(refreshErr))
	remaining := time.Until(stale.StoredAt.Add(stale.TTL))
	if remaining <= 0 {
		return
	}
	delay := min(h.refreshMargin, remaining/2)
	if delay < time.Second {
		delay = time.Second
	}
	h.scheduler.Schedule(key, time.Now().Add(delay))
}

// errorType classifies a refresh error for bouine_refresh_errors_total; coarse categories for
// alerting — the full error is logged.
func errorType(err error) string {
	if err == nil {
		return "unknown"
	}
	s := err.Error()
	switch {
	case strings.Contains(s, "timeout") || strings.Contains(s, "deadline"):
		return "timeout"
	case strings.Contains(s, "connection") || strings.Contains(s, "dial") || strings.Contains(s, "EOF"):
		return "connection"
	default:
		return "other"
	}
}

// RefreshStats returns the current scheduler heap size and registry size
// for gauge metrics. Returns zeros when refresh-before-expiry is disabled.
func (h *Handler) RefreshStats() (scheduled, registry int) {
	if h.scheduler != nil {
		scheduled = h.scheduler.Len()
	}
	if h.refreshRegistry != nil {
		registry = h.refreshRegistry.Len()
	}
	return
}

// RouteName returns the route name assigned to this handler, or empty
// when unset. Used by the engine to label refresh gauge metrics.
func (h *Handler) RouteName() string {
	return h.routeName
}

// logUpstreamPool returns the upstream_pool log stamp — the route's pool, "_default" for
// pool-less routes — the same fallback the metrics middleware applies, so log records join
// with bouine_requests_total.
func (h *Handler) logUpstreamPool() string {
	if h.poolName != "" {
		return h.poolName
	}
	return "_default"
}

// KeyPolicy returns the route's compiled key policy, or nil. The admin plane (purge/refresh/
// cachecheck) rebuilds keys with it so those surfaces compute keys exactly as the data plane
// does (e.g. include_host: false routes) — or they would purge keys never stored.
func (h *Handler) KeyPolicy() *KeyPolicy {
	return h.policy
}

// VariantCount returns the tracked variant keys for a primary key — the admin keys-query
// surface (#816) reports a resolver's fan-out without enumerating the store.
func (h *Handler) VariantCount(key api.Key) int {
	h.variantMu.Lock()
	defer h.variantMu.Unlock()
	return len(h.variantSets[key])
}

// RefreshEnabled reports whether refresh-before-expiry is configured; the engine filters
// handlers for drain and metric polling.
func (h *Handler) RefreshEnabled() bool {
	return h.refreshBeforeExpiry
}

// StreamingBufferBytes returns the live tee-buffer total; the engine polls it for the
// bouine_streaming_buffer_bytes gauge.
func (h *Handler) StreamingBufferBytes() int64 {
	return h.streamingBufferBytes.Load()
}

// StoreFromPeer stores a write-to-owner RPC object (#509) and schedules refresh. The object's
// Key/headers/TTL are authoritative — the owner does not re-evaluate cache headers. A synthetic
// request is built from the object's own headers so the refresh registry has Vary/conditional
// context.
func (h *Handler) StoreFromPeer(ctx context.Context, obj *api.Object) {
	if obj == nil || obj.Key == (api.Key{}) {
		return
	}
	// ADR-0068: a peer-put VARIANT must land in this handler's variant set under its primary key,
	// or a cluster-wide URL purge would miss it (RFC 9111 §4.4) — the fill ran on another node.
	// The variant carries its primary as PairedKey.
	if obj.VaryKey != "" && obj.PairedKey != (api.Key{}) && obj.PairedKey != obj.Key {
		h.reserveVariantSlotFromPeer(ctx, obj.PairedKey, obj.Key)
	}
	ri := RequestInfo{Method: "GET", Header: obj.Header.Clone()}
	h.storeObject(ctx, obj.Key, obj, ri, false, 0, false)
}

// buildKey constructs the cache key with the route's KeyPolicy, reading ctx byte slices
// directly — zero-alloc without a query string.
func (h *Handler) buildKey(ctx *fasthttp.RequestCtx) api.Key {
	return BuildKeyFast(ctx.Method(), ctx.RequestURI(), ctx.Host(), ctx.Path(), ctx.IsTLS(), h.policy)
}

// requestBypass reports whether a request-gate knob routes this request around the cache:
// bypass_on_cookie (ADR-0054), bypass_on_cookie_names (#768), or bypass_on_user_agent (#771,
// ADR-0055 — mirroring edge-CDN verified-bot bypass rules, so a crawler the edge sends around
// its cache is not served bouine's stored copy). Zero allocations: one header read per
// configured gate (PeekAll for cookie gates — Peek does NOT join repeated Cookie lines, so a
// single Peek would miss a listed cookie on the second line), byte-wise matching.
func (h *Handler) requestBypass(ctx *fasthttp.RequestCtx) bool {
	if h.cookieBypassTriggered(&ctx.Request.Header) {
		return true
	}
	return h.uaBypass != nil && h.uaBypass.matchBytes(ctx.Request.Header.Peek(header.UserAgent))
}

// serveCacheBypass dispatches a gated request around the cache. SSE intent wins: handleSSE
// already streams live with never-cache semantics. Everything else proxies via handleBypass
// (streamBypass) — no store write; the zero cacheKey keeps the access-log sampler consistent.
func (h *Handler) serveCacheBypass(ctx *fasthttp.RequestCtx) {
	if h.sseIntent(ctx) {
		h.handleSSE(ctx)
		return
	}
	ctx.SetUserValue("cacheKey", api.Key{})
	h.handleBypass(ctx)
}

// serveDisabledRoute serves a cache-disabled route (ADR-0074): the bypass path with the gate
// permanently open. Dispatch mirrors ServeRequest — unsafe methods still invalidate (RFC 9111
// §4.4), safe methods get rewrites then serveCacheBypass.
func (h *Handler) serveDisabledRoute(ctx *fasthttp.RequestCtx) {
	if isInvalidatingBytes(ctx.Method()) {
		h.serveInvalidating(ctx)
		return
	}
	h.rewriteRequestCtx(ctx)
	h.serveCacheBypass(ctx)
}

// ServeRequest implements fasthttp.RequestHandler. It dispatches
// cache-invalidating methods (POST/PUT/DELETE) to invalidateAndProxy
// and all others to the cache lookup pipeline.
//
//nolint:gocyclo,funlen // dispatch front door; the ADR-0074 disabled branch pushes it over the budget
func (h *Handler) ServeRequest(ctx *fasthttp.RequestCtx) {
	if h.disabled {
		h.serveDisabledRoute(ctx)
		return
	}

	if isInvalidatingBytes(ctx.Method()) {
		h.serveInvalidating(ctx)
		return
	}

	// Request-side rewrites applied to the ctx before any read — the Vary variant computation and
	// every origin-bound copy must see them. No-op without directives.
	h.rewriteRequestCtx(ctx)

	// Cookie bypass (ADR-0054, #768) and UA bypass (#771, ADR-0055): a gated request never
	// touches the cache — no lookup, no storage, no in-flight sharing. Gate-less routes return
	// before any header read (one bool read; one nil read — the zero-alloc hit path unchanged).
	// Flag-on cookie routes pay one PeekAll — fasthttp's Peek does NOT join repeated Cookie lines
	// (the first line until collectCookies runs), so the gate must see every line or a listed
	// cookie on the second line slips into the cache. After rewriteRequestCtx so rewrites can
	// strip/adjust Cookie/UA first; before lookup so no store read ever happens.
	if h.requestBypass(ctx) {
		h.serveCacheBypass(ctx)
		return
	}

	now := time.Now()
	// body is a copy of obj's body that the store hands apart when the stored one is slab memory
	// eviction recycles (lookup): obj.Body must not be read then, and anything that keeps or reads
	// the object beyond this request gets ownedObject. The copy goes back to its pool when this
	// request ends, so a plain serve copies it into the response first.
	primaryKey, key, obj, resolver, body, src := h.lookup(ctx)
	defer storage.ReleaseBody(body)
	// A stored partial that this request did not ask for is treated as
	// absent, so no later path can serve it or fall back to it.
	if isStoredPartial(obj) && !repeatsRange(&ctx.Request.Header, obj) {
		obj, body = nil, nil
	}

	// Fast path: evaluate via direct Peek, avoiding the headerFromCtx allocation. A full
	// RequestInfo is built only when leaving the hit path. SetUserValue deferred to miss/reval/
	// bypass paths — the api.Key→any boxing (1 alloc) stays off the hit path; access logging
	// handles a zero-value key.
	disp := evaluateFast(ctx, obj, now)

	// SSE intent (Accept: text/event-stream, WHATWG §9.2.2) changes fetch and delivery: live
	// unbuffered stream, never cached, never collapsed (handleSSE). Never applies to a stored
	// hit — the hit path pays nothing.
	if disp.Decision != Hit && disp.Decision != StaleHit && h.sseIntent(ctx) {
		h.handleSSE(ctx)
		return
	}

	switch disp.Decision {
	case Hit, StaleHit:
		cacheRes := cacheHit
		if disp.Decision == StaleHit {
			cacheRes = cacheStale
		}
		if h.tryConditional304Fast(ctx, disp.Object, src, "HIT", cacheRes, now, h.rewriteHook()) {
			// I8 (ADR-0063): a stale-sourced conditional 304 must fire the same revalidation
			// trigger the 200 path does, in both modes — without it a downstream CDN's
			// revalidations would freeze content for the full SWR window (the stale-304 hole also
			// existed in passthrough — fixed there too). Same triple gate as the 200 path.
			if disp.Decision == StaleHit && disp.Object.StaleWhileRevalidate > 0 && h.isOwnerOrUnmanaged(key) {
				ri := requestInfoFromCtx(ctx)
				h.triggerBgRevalidate(ri, key, ownedObject(obj, body))
			}
			return
		}
		// Range requests need the full RequestInfo for ServeRange.
		if hasRangeHeader(ctx) {
			ri := requestInfoFromCtx(ctx)
			if h.serveRange(&ctxResponseWriter{ctx}, ri, ownedObject(obj, body), disp.Decision == StaleHit, now) {
				setSourceUserValue(ctx, src)
				return
			}
		}
		h.serveObjectBody(ctx, obj, body, now, cacheRes, src)
		if disp.Decision == StaleHit && disp.Object.StaleWhileRevalidate > 0 && h.isOwnerOrUnmanaged(key) {
			ri := requestInfoFromCtx(ctx)
			h.triggerBgRevalidate(ri, key, ownedObject(obj, body))
		}
	case Miss:
		if h.logCacheKeys {
			ctx.SetUserValue("cacheKey", key)
		}
		ri := requestInfoFromCtx(ctx)
		h.handleCacheMiss(ctx, primaryKey, key, ownedObject(obj, body), resolver, now, src, ri)
	case Revalidate:
		if h.logCacheKeys {
			ctx.SetUserValue("cacheKey", key)
		}
		if !h.isOwnerOrUnmanaged(key) {
			ri := requestInfoFromCtx(ctx)
			h.handleCacheMiss(ctx, primaryKey, key, ownedObject(obj, body), nil, now, src, ri)
			return
		}
		ri := requestInfoFromCtx(ctx)
		h.revalidate(ctx, primaryKey, key, ownedObject(obj, body), now, src, ri, obj)
	case Bypass:
		if h.logCacheKeys {
			ctx.SetUserValue("cacheKey", key)
		}
		h.handleBypass(ctx)
	}
}

// sseIntent reports Accept: text/event-stream, zero-alloc (raw Peek bytes, in-place match).
// A bare "*/*" never matches — every ordinary browser request carries it.
func (h *Handler) sseIntent(ctx *fasthttp.RequestCtx) bool {
	return header.AcceptsEventStream(ctx.Request.Header.Peek(header.Accept))
}

// serveInvalidating handles POST/PUT/DELETE. POST-style SSE must not take the buffered proxy
// path: an endless body would stall until fetch_timeout and 502 — hinted requests stream live.
func (h *Handler) serveInvalidating(ctx *fasthttp.RequestCtx) {
	if h.sseIntent(ctx) {
		h.handleSSE(ctx)
		return
	}
	h.invalidateAndProxy(ctx)
}

// peerVaryAssertion derives the Vary assertion sent with a peer fetch: the stored VaryKey
// when lookup found one, the primary-key object's otherwise, "" on a plain miss.
func peerVaryAssertion(obj *api.Object) string {
	if obj == nil {
		return ""
	}
	return obj.VaryKey
}

// servePeerHit validates and serves a peer-fetched object: true = response written. RFC 9111
// §4.1: recompute the variant dimension THIS request selects and compare against the stored
// VaryKey — a mismatch (another variant's body, or the blank-VaryKey resolver) is treated as a
// miss, never cross-variant content (a cross-market body was served in production before this
// gate). false = rejected or not fresh; the caller falls back to origin.
func (h *Handler) servePeerHit(ctx *fasthttp.RequestCtx, lookupKey api.Key, peerObj *api.Object, now time.Time, ri RequestInfo) bool {
	if peerObj.VaryValue != "" &&
		!varyKeyMatches(peerObj.VaryValue, varyAssertSrc{m: ri.Header}, h.policy, peerObj.VaryKey) {
		if h.onPeerVariantMismatch != nil {
			h.onPeerVariantMismatch()
		}
		h.logger.Debug("peer fetch returned a foreign variant for this request",
			"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
			"key", lookupKey.Hex(), "vary", peerObj.VaryValue,
			"peer_vary_key", peerObj.VaryKey)
		return false
	}
	if isStoredPartial(peerObj) && !repeatsRange(&ctx.Request.Header, peerObj) {
		return false
	}
	if d := Evaluate(ri, peerObj, now); d.Decision == Hit || d.Decision == StaleHit {
		cacheRes := cacheHit
		if d.Decision == StaleHit {
			cacheRes = cacheStale
		}
		h.serveObject(ctx, peerObj, now, cacheRes, api.SourcePeer)
		// Do not store: the object came from the owner — caching on a non-owner would make the
		// fleet redundant (#509). A stale copy is still refreshed from here: the owner never learns
		// a peer served it, so without this trigger it stays stale for the whole SWR window (#857);
		// doBackgroundRevalidate forwards the fresh object to the owner.
		if d.Decision == StaleHit && peerObj.StaleWhileRevalidate > 0 {
			h.triggerBgRevalidate(ri, peerStaleKey(peerObj, lookupKey), peerObj)
		}
		return true
	}
	return false
}

// peerStaleKey is the key a peer-served stale object is refreshed and forwarded under: its own
// stored key, falling back to the lookup key for objects decoded without one.
func peerStaleKey(peerObj *api.Object, lookupKey api.Key) api.Key {
	if peerObj.Key != (api.Key{}) {
		return peerObj.Key
	}
	return lookupKey
}

// peerHintsApply reports whether a fast-path peer-branch hint (OwnerMiss/OwnerGateReject/
// OwnerShed, transferred by the h1parser) suppresses THIS handler's peer RPC — any hint proves
// the peer fetch was already attempted or shed. Trusted only when the stored object is nil (a
// stored object makes the slow path's question different) and the route has no KeyPolicy (the
// hint does not bind to the producing route's policy; conservative — the per-route fast path
// runs the route's own policy).
func (h *Handler) peerHintsApply(obj *api.Object, ctx *fasthttp.RequestCtx) bool {
	if obj != nil || h.policy != nil {
		return false
	}
	return ctx.UserValue(api.OwnerMissContextKey) == true ||
		ctx.UserValue(api.OwnerGateRejectContextKey) == true ||
		ctx.UserValue(api.OwnerShedContextKey) == true
}

// handleCacheMiss handles a miss: peer-fetch (L5) first, then origin via fetchAndStore or
// fetchAndStoreStayinAlive. Cluster: if this node does not own the key, ask the owner first —
// consistent hashing concentrates fills there. A peer hit is served but NOT stored locally
// (strong mode: the fleet cache is partitioned, not redundant; non-owners never trigger
// revalidations for keys they do not own, #509). src is the lookup tier source, overridden to
// "peer" on a peer hit. resolver is the primary-key Vary resolver on a variant miss; when it
// carries validators the origin fetch reuses them (RFC 9111 §4.3.1) before the unconditional fill.
//
//nolint:gocyclo // 16: miss/peer-hint/gate branches mirror the fast path's decision tree
func (h *Handler) handleCacheMiss(ctx *fasthttp.RequestCtx, primaryKey api.Key, lookupKey api.Key, obj, resolver *api.Object, now time.Time, src api.Source, ri RequestInfo) {
	// Fast-path peer-branch hints (OwnerMiss/OwnerGateReject): the H1 fast path already asked the
	// owner — a definitive miss, or a gate rejection (on a nil-policy route the two paths' gates
	// are byte-identical, TestPeerVaryGateHeaderParity, so the retry is deterministically
	// rejected twice) — so the identical second RPC is skipped. Both require obj == nil AND
	// h.policy == nil: a stored object changes the slow path's question, and a KeyPolicy voids
	// the identical-question proof. An owner populating the key in the race window is missed
	// either way; recovery: the origin fetch is singleflight-collapsed and peer-put to the owner.
	if h.peerHintsApply(obj, ctx) {
		// Either hint proves the owner was already asked for exactly
		// this (nil-policy, plain-key) question: skip the duplicate RPC.
	} else if h.ownerFn != nil && h.peerFetch != nil && !h.unstorableMemo.bypass(lookupKey) {
		// The memo gate mirrors the fast path's (F12): a no-store/private key cannot be held by the
		// owner, so the ask would 404. Fail-open wherever the ask key differs (policied routes) or
		// the window lapsed.
		if owner, isLocal := h.ownerFn(lookupKey); !isLocal {
			// Experimental near-cache (ADR-0088): before re-asking the
			// owner, consult the local near copy of a previously
			// peer-fetched object. Fresh-only serving — Lookup refuses
			// expired entries and admission zeroed the grace windows, so
			// Evaluate's Hit is the only servable outcome here, and a miss
			// falls through to the ordinary owner ask below.
			//
			// Non-owned keys only, like the fast path's tryPeerFetch
			// (which returns before its near branch when isLocal): a near
			// entry for a key this node OWNS can only be a leftover from a
			// ring change (admission runs on non-owners only), and serving
			// it would skip this node's authoritative fill for up to the
			// entry's TTL — the owner would 404 its peers into origin
			// while the leftover lives out its clock.
			if nearObj, fresh := h.nearCache.Lookup(ctx, lookupKey, now); fresh {
				if d := Evaluate(ri, nearObj, now); d.Decision == Hit {
					h.nearCache.RecordHit()
					h.serveObject(ctx, nearObj, now, cacheHit, api.SourceNear)
					return
				}
			}
			// ADR-0068: the fast path may have asked this exact blank question and fetched the
			// metadata resolver — reuse it; transferredResolver verifies the proof the boolean
			// hints cannot carry: the object's own Key.
			peerObj := transferredResolver(ctx, obj, lookupKey)
			var err error
			// derivedTried: the Vary list the ADR-0071 ask below attempted ("" = none): on a
			// metadata answer carrying the SAME list, the two-step's re-derivation would repeat the
			// identical variant-key question and is skipped.
			derivedTried := ""
			if peerObj == nil {
				// ADR-0071: on a plain cold miss whose KeyPolicy alone determines Vary,
				// the bare ask can only answer with resolver metadata — derive the variant key
				// locally, ask the variant's owner directly: one ask, not two; miss/rejection
				// falls to the bare ask, also the correction when it proves wrong. Both guards are
				// load-bearing: obj == nil keeps a stale object's different question off the ask;
				// resolver == nil keeps a VARIANT miss off it (lookup returned the resolver —
				// must win).
				if obj == nil && resolver == nil {
					derivedTried = configDerivedVary(h.policy)
					if derivedTried != "" {
						if h.serveDerivedPeerVariant(ctx, primaryKey, derivedTried, now, ri) {
							// Same counter as the wire-resolved two-step (ADR-0068):
							// through the variant's owner (ADR-0068).
							if h.onResolverTwoStep != nil {
								h.onResolverTwoStep()
							}
							return
						}
					}
				}
				peerObj, err = h.peerFetch(ctx, owner, lookupKey, peerVaryAssertion(obj))
			}
			switch {
			case err != nil:
				h.logger.Debug("peer fetch error, falling back to origin",
					"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
					"peer", owner.Addr, "key", lookupKey, "error", err)
			case peerObj != nil && isPeerResolverMetadata(peerObj):
				// ADR-0068: the owner answered with the metadata-only resolver — the Vary list
				// this node could not compute locally. Derive this request's variant key and
				// re-ask the variant's owner — unless the ADR-0071 ask asked exactly that
				// (a metadata answer carrying the SAME derived list: the derivation was right,
				// the answer rejected or stale). Two asks, not three; the fill recovers.
				if derivedTried != "" && peerObj.VaryValue == derivedTried {
					break
				}
				if derivedTried != "" {
					// ADR-0071 signal: the metadata carries a Vary list BEYOND the derived one —
					// the derivation proved wrong; the route is in degraded three-ask mode until
					// the origin stops declaring it. Increment the fallback counter, log both lists
					// with the route — the completions counter cannot see it.
					if h.onResolverDerivedFallback != nil {
						h.onResolverDerivedFallback()
					}
					h.logger.Warn("config-derived Vary list proved wrong, falling back to the two-step",
						"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
						"key", lookupKey.Hex(), "derived_vary", derivedTried,
						"authoritative_vary", peerObj.VaryValue)
				}
				if h.serveResolverPeerVariant(ctx, primaryKey, peerObj, now, ri) {
					return
				}
			case peerObj != nil:
				if h.servePeerHit(ctx, lookupKey, peerObj, now, ri) {
					// Experimental near-cache (ADR-0088): the owner's
					// answer is safe to remember locally — Admit's
					// guards (non-variant, bodyful, fresh, popular)
					// decide whether it is worth it. Admission clones;
					// peerObj stays owned by this request's serve.
					h.nearCache.Admit(ctx, lookupKey, peerObj, now)
					return
				}
			}
		}
	}
	// Vary-variant miss with a validator-bearing resolver (RFC 9111 §4.3.1): the stored response
	// can never be selected for this request, but the cache MAY combine the stored validators
	// into the forwarded request — the origin answers 304 (serveResolver304 serves the stored
	// representation only when the origin proves it is current for THIS request) or delivers a
	// full response (the ordinary fill). Ambiguous 304 or error → the unconditional fill; the
	// validators are an optimization, never a requirement. Authorization/Cookie requests are
	// excluded: the resolver can be another requester's variant, and ADR-0052 keeps personal
	// traffic from being entangled with another identity's stored state — even for metadata.
	if resolver != nil && resolver.ETag != "" && !collapseDenied(ri) && h.isOwnerOrUnmanaged(lookupKey) {
		if h.revalidateResolverMiss(ctx, primaryKey, resolver, now, src, ri) {
			return
		}
	}
	// A stale object gets fetchAndStoreStayinAlive (stale-on-error) — unless the stored response
	// carries must/proxy-revalidate, no-cache, or s-maxage, which require forwarding the error.
	// staleFallbackAllowed is a third OR term so objects without an explicit SIE window still get
	// stale-on-error, matching the revalidate path.
	if obj != nil && (h.stayinAlive || obj.StaleForSIE(now) || staleFallbackAllowed(obj)) {
		h.fetchAndStoreStayinAlive(ctx, lookupKey, primaryKey, obj, now, src, ri)
	} else {
		h.fetchAndStore(ctx, lookupKey, primaryKey, obj, ri)
	}
}

// revalidateResolverMiss runs the RFC 9111 §4.3.1 validator-reuse attempt for a Vary-variant
// miss: combine the stored resolver's entity-tag into the forwarded request; a 304 hands off to
// serveResolver304 (serves the stored representation only when the origin proves it current for
// THIS request), any full response takes the ordinary fill. Returns true when handled; false =
// proceed with the unconditional fill (error or ambiguous 304 — the validators were an
// optimization, never a requirement). Deliberately not singleflight-collapsed: joining the
// plain-miss flight would hand this caller an unconditional result, and vice versa a 304 with
// no stored response in scope. Variant mismatches are cold-path; concurrent ones each fetch.
func (h *Handler) revalidateResolverMiss(ctx *fasthttp.RequestCtx, primaryKey api.Key, resolver *api.Object, now time.Time, src api.Source, ri RequestInfo) bool {
	revalReq := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(revalReq)
	revalReq.Header.SetMethodBytes(ctx.Method())
	revalReq.SetRequestURIBytes(h.originURI(ctx.RequestURI()))
	revalReq.Header.SetHostBytes(ctx.Host())
	copyOutboundHeaders(&revalReq.Header, &ctx.Request.Header)
	// Normalize AE to the bucket token so the filled variant matches the
	// key's bucket claim (see rewriteOutboundAE).
	h.rewriteOutboundAE(&revalReq.Header)
	// Client-identity headers (request.forwarded, issue #769) on the
	// outbound copy only — see applyForwardedCtx.
	h.applyForwardedCtx(&revalReq.Header, ctx)
	// RFC 9111 §4.3.1: combine the received If-None-Match with the stored entity-tag — the union
	// replaces the client's list; with no client list, the stored tag alone. A bare "*" is never
	// unioned: it matches everything on its own, and mixing it in is invalid syntax (RFC 9110
	// §13.1.2) an origin may reject.
	if clientINM := revalReq.Header.Peek(header.IfNoneMatch); len(clientINM) > 0 {
		if bytes.Equal(bytes.TrimSpace(clientINM), []byte("*")) {
			// keep the wildcard as-is
		} else {
			revalReq.Header.Set(header.IfNoneMatch, string(clientINM)+", "+quoteETag(resolver.ETag))
		}
	} else {
		revalReq.Header.Set(header.IfNoneMatch, quoteETag(resolver.ETag))
	}
	// The stored Last-Modified rides along only when the client sent no If-Modified-Since:
	// If-None-Match takes precedence (RFC 9110 §13.1.2), and overwriting the client's date would
	// change their condition's meaning.
	if !resolver.LastModified.IsZero() && len(revalReq.Header.Peek(header.IfModifiedSince)) == 0 {
		revalReq.Header.Set(header.IfModifiedSince,
			resolver.LastModified.UTC().Format(httpTimeFormat))
	}

	// Span context stored by the middleware, never the RequestCtx (whose
	// lifetime ends at handler return); ended by the deferred End below.
	revalCtx, revalSpan := tracing.StartOriginSpan(
		tracing.SpanContextFromRequest(ctx),
		ctx.Method(), ctx.Path(), h.poolName, h.routeName,
	)
	defer revalSpan.End()
	res := h.doFetchBg(revalCtx, revalReq)
	if res.Err != nil {
		tracing.RecordError(revalSpan, res.Err)
		return false
	}

	if res.StatusCode == fasthttp.StatusNotModified {
		return h.serveResolver304(ctx, resolver, res, src, ri, now)
	}

	// Full response: the ordinary fill — writeAndMaybeStore derives the store key from this
	// response's own Vary, so the new variant lands under the variant key, not the resolver's
	// primary slot. stale is nil: the resolver was never usable for this request.
	h.writeAndMaybeStore(ctx, res, primaryKey, nil, ri)
	return true
}

// serveResolver304 handles the 304 answer to a vary-miss validator reuse: the forwarded
// If-None-Match carried the union of the client's and resolver's tags, so the 304 validates only
// SOME member (RFC 9111 §4.3.2); the origin's ETag names which representation is current.
// Cross-requester safety: the stored resolver's body is served to THIS requester only when the
// 304 identifies the resolver's tag (or its tag was the only condition sent) — a 304 answering
// the client's own tag, or naming neither, proves nothing about the stored body. The refreshed
// resolver is served to this client only, never re-stored: RFC 9111 §4.3.4 limits 304 freshening
// to responses that could have been chosen for the request, and the resolver could not. Returns
// true when handled; false = unconditional fill.
func (h *Handler) serveResolver304(ctx *fasthttp.RequestCtx, resolver *api.Object, res fetchResult, src api.Source, ri RequestInfo, now time.Time) bool {
	tag304 := res.Header.Get(header.ETag)
	clientConditional := len(ctx.Request.Header.Peek(header.IfNoneMatch)) > 0 ||
		len(ctx.Request.Header.Peek(header.IfModifiedSince)) > 0
	if tag304 == "" {
		// A 304 without an ETag cannot say which member matched (RFC 9110 §13.1.2: the origin 304s
		// when ANY listed tag matches). Without a client conditional, the resolver's tag was the
		// only one sent — it was the match. With one, nothing about the stored body is proven —
		// refetch unconditionally.
		if clientConditional {
			return false
		}
	} else if tag304 != "*" && !etagMatch(tag304, resolver.ETag) {
		// The 304 names a representation other than the stored
		// resolver's.
		if inm := ctx.Request.Header.Peek(header.IfNoneMatch); len(inm) > 0 && etagMatch(string(inm), tag304) {
			// The client's own tag: its condition was validated (the complement of RFC 9111
			// §4.3.2's MUST-generate-200). Reply with the origin's 304; store untouched.
			res.Header.CopyToFastHTTP(&ctx.Response.Header)
			dst := &ctx.Response.Header
			if h.syncCDC {
				// ADR-0063 I3/I4: the origin's CDC lines are removed, the 304 capped strictly —
				// this branch relays the origin's 304 while the stored resolver keeps its own
				// (stale) clock, so the strict cap is the only honest one: bouine would not
				// revalidation, so downstream must not trust it either.
				removeCDCFamily(dst)
				dst.SetCanonical(header.S2b(header.CDNCacheControl), header.S2b(cdcStrict))
			}
			dst.SetCanonical(header.S2b(header.XCache), header.S2b("REVALIDATED"))
			setSourceUserValue(ctx, src)
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			h.applyResponseRewrites(dst)
			return true
		}
		// Neither representation was named: nothing reusable is proven — the ordinary unconditional
		// fill (the validators were an optimization, never a requirement).
		return false
	}
	// The 304 proves the stored resolver's representation is current for THIS request. Serve it,
	// merged with the 304's metadata (RFC 9111 §4.3.2); the stored resolver keeps its own clock.
	// ADR-0068: the resolver is metadata-only — the bytes are the mirror variant's, fetched here;
	// legacy resolvers (pre-ADR-0068 warm blobs) carry their own body and serve directly. If the
	// mirror is gone from both tiers, the 304 proves nothing servable for a bodyless resolver —
	// fall through to the ordinary fill.
	stored := resolver
	if resolver.PairedKey != (api.Key{}) {
		mirror, _, mErr := h.store.Get(ctx, resolver.PairedKey)
		if mErr != nil || mirror == nil {
			return false
		}
		stored = mirror
	}
	// A stored partial answers only the request that repeats its Range,
	// and that request selects its own variant instead of missing on it.
	if isStoredPartial(stored) {
		return false
	}
	body, bodySize := stored.Body, stored.BodySize
	refreshed := h.refreshFrom304(resolver, res, ri, now)
	refreshed.Body = body
	refreshed.BodySize = bodySize
	if body != nil {
		// Belt: serve what the mirror holds so the head never advertises bytes it can't back.
		// back.
		var clBuf [16]byte
		refreshed.Header.Set(header.ContentLength, string(strconv.AppendInt(clBuf[:0], int64(len(body)), 10)))
	}
	// Drift check (ADR-0058): a declaration change in the 304 purges the resolver and variants —
	// they are keyed under the retired declaration.
	h.detectVaryDrift(ctx, resolver, ri, res.StatusCode, refreshed.VaryValue)
	// RFC 9111 §4.3.1: the MUST-generate-200 clause applies only when the 304's ETag is not in
	// the client's own list. When the client's condition was part of what the origin validated,
	// the client gets its 304 — the same complement the plain revalidation path serves.
	if h.tryConditional304Fast(ctx, refreshed, src, "REVALIDATED", cacheRevalidated, now, h.rewriteHook()) {
		return true
	}
	h.serveObject(ctx, refreshed, now, cacheRevalidated, src)
	return true
}

// lookup resolves the cache key and stored object, accounting for Vary secondary keys; returns
// the serving tier's source. On a variant miss obj is nil and resolver carries the primary-key
// resolver — usable for a validator-reuse attempt (RFC 9111 §4.3.1) even though the response
// itself can never be selected for this request.
// lookup resolves the cache key and stored object, accounting for Vary secondary keys; body is the
// served object's body handed apart by the store (getWithBody), nil when it owns its body. A
// caller hands body back with storage.ReleaseBody once it is done with it.
func (h *Handler) lookup(ctx *fasthttp.RequestCtx) (primaryKey api.Key, lookupKey api.Key, obj, resolver *api.Object, body *[]byte, src api.Source) {
	primaryKey = h.buildKey(ctx)
	obj, body, src, err := h.getWithBody(ctx, primaryKey)
	if err != nil {
		h.logger.Warn("cache lookup error",
			"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
			"key", primaryKey, "error", err)
	}
	if obj == nil || obj.VaryValue == "" {
		return primaryKey, primaryKey, obj, nil, body, src
	}
	vk := VariantKeyFast(primaryKey, obj.VaryValue, &ctx.Request.Header, h.policy)
	if vk == primaryKey {
		return primaryKey, primaryKey, obj, nil, body, src
	}
	vobj, vbody, vsrc, verr := h.getWithBody(ctx, vk)
	if verr == nil && vobj != nil {
		// The primary object's copy is not the one served.
		storage.ReleaseBody(body)
		return primaryKey, vk, vobj, nil, vbody, vsrc
	}
	// The resolver outlives this lookup on the miss path: it must own its body.
	resolver = ownedObject(obj, body)
	storage.ReleaseBody(body)
	return primaryKey, vk, nil, resolver, nil, src
}

// getWithBody fetches key from the store. On a bodyStore the body comes apart from the object,
// and obj.Body must then not be read (HotStore.GetWithBody); body is nil otherwise.
func (h *Handler) getWithBody(ctx context.Context, key api.Key) (obj *api.Object, body *[]byte, src api.Source, err error) {
	if bs, ok := h.store.(bodyStore); ok {
		return bs.GetWithBody(ctx, key)
	}
	obj, src, err = h.store.Get(ctx, key)
	return obj, nil, src, err
}

// isOwnerOrUnmanaged reports whether this node owns key, or the handler is single-node/
// eventual (ownerFn nil). In strong mode only the owner revalidates and stores; non-owners
// defer via peer-fetch (#509).
func (h *Handler) isOwnerOrUnmanaged(key api.Key) bool {
	if h.ownerFn == nil {
		return true
	}
	_, isLocal := h.ownerFn(key)
	return isLocal
}

// TriggerBgRevalidateFromFastPath is the fast-path StaleHit SWR hook: materializes the
// RawRequest fields (they alias the h1parser read buffer and die with this request's iteration)
// into an owned RequestInfo, then triggers the miss path's background revalidation.
// Non-blocking. Owner-gated: a local stale copy on a non-owner is a ring-change leftover —
// refreshing it would leave every request going to origin; peer-served stale uses
// TriggerBgRevalidateFromPeerStale.
func (h *Handler) TriggerBgRevalidateFromFastPath(req *api.RawRequest, key api.Key, stale *api.Object) {
	if !h.isOwnerOrUnmanaged(key) {
		return
	}
	// Materialize before the request buffer is reused by the next
	// keep-alive request on the same connection.
	ri := requestInfoFromRaw(req)
	h.triggerBgRevalidate(ri, key, stale)
}

// TriggerBgRevalidateFromPeerStale is the fast-path hook for a STALE object served from the
// owner (#857) — the fast-path hook without the owner gate: the owner never learns a peer
// served its stale copy, so the serving node refreshes and forwards the fresh object to the
// owner instead of storing (#509).
func (h *Handler) TriggerBgRevalidateFromPeerStale(req *api.RawRequest, key api.Key, stale *api.Object) {
	// Materialize before the request buffer is reused.
	h.triggerBgRevalidate(requestInfoFromRaw(req), key, stale)
}

// remapHeadToGet converts HEAD to GET for background fetches refreshing a stored object: the
// stored object is the GET representation, and HEAD differs only by the omitted body (RFC 9110
// §9.3.2) — fetching HEAD would refresh with an empty body (#752). The fast path remaps too
// (requestInfoFromRaw).
func remapHeadToGet(method string) string {
	if method == "HEAD" {
		return "GET"
	}
	return method
}

// requestInfoFromRaw builds an owned RequestInfo from a RawRequest — all strings copied (the
// fields alias the h1parser read buffer). Cookie lines: the h1parser keeps them separate and
// header.Map.Set overwrites, so a per-line Set would keep only the LAST line's pairs, dropping
// a listed cookie and skewing cookie keying — the lines join into one §4.2 value, the shape
// headerFromCtx produces, so both paths' RequestInfos key identically.
func requestInfoFromRaw(req *api.RawRequest) RequestInfo {
	// strings.Clone: the RawRequest strings alias the connection read buffer, which the next
	// keep-alive request overwrites while the background revalidation still reads them. Header
	// values need no clone: header.Map.Set interns (copies).
	path := strings.Clone(req.Path)
	uri := path
	if req.Query != "" {
		uri = path + "?" + req.Query
	}
	method := strings.Clone(remapHeadToGet(req.Method))
	ri := RequestInfo{
		Method: method,
		URI:    uri,
		Host:   strings.Clone(req.Host),
		Path:   path,
		TLS:    req.Scheme == "https",
	}
	ri.Header = header.NewMap(req.NHeaders)
	for i := 0; i < req.NHeaders; i++ {
		if api.EqualFold(req.Headers[i].Key, header.Cookie) {
			continue
		}
		ri.Header.Set(req.Headers[i].Key, req.Headers[i].Value)
	}
	if cv := req.CookieValue(); cv != "" {
		ri.Header.Set(header.Cookie, cv)
	}
	return ri
}

// forwardToOwnerIfRemote forwards obj to its owner via write-to-owner RPC when this node is a
// non-owner (strong mode, #509). Best-effort, fire-and-forget — never blocks the response. No-op
// in single-node/eventual mode and for the owner.
func (h *Handler) forwardToOwnerIfRemote(ctx context.Context, obj *api.Object) {
	if h.peerPut == nil || h.ownerFn == nil {
		return
	}
	owner, isLocal := h.ownerFn(obj.Key)
	if isLocal {
		return
	}
	h.peerPut(ctx, owner, obj)
}

// handleBypass handles the BYPASS path, delegating to handleBypassFast and overwriting bouine's
// attribution header so an origin-supplied X-Cache cannot spoof the cache_result metric label.
// Dispatched branches carry api.SourceOrigin; the shed 503, no-client 502, and only-if-cached
// 504 keep the empty source — the origin was never reached ("bouine").
func (h *Handler) handleBypass(ctx *fasthttp.RequestCtx) {
	reqCC := ParseCacheControlBytes(ctx.Request.Header.Peek(header.CacheControl))
	if reqCC.OnlyIfCached {
		ctx.Error("Gateway Timeout", fasthttp.StatusGatewayTimeout)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
		return
	}
	h.handleBypassFast(ctx)
}

func (h *Handler) handleBypassFast(ctx *fasthttp.RequestCtx) {
	if h.fastClient == nil {
		// Upstream fallback (#598): run the wired Upstream (staticfile) in-process — the
		// already in ctx.Response. The origin-bound URI (strip_prefix / path_rewrite) is applied
		// here, in place, exactly once (the old baked-in rewrite wrappers double-applied).
		if h.upstream != nil {
			if u := h.originURI(ctx.RequestURI()); !bytes.Equal(u, ctx.RequestURI()) {
				ctx.Request.SetRequestURIBytes(u)
			}
			h.upstream(ctx)
			ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("BYPASS"))
			ctx.SetUserValue(header.XBouineSource, "origin")
			h.applyResponseRewrites(&ctx.Response.Header)
			return
		}
		// RFC 9111 §5.2.2.2: no fast client and no upstream (misconfiguration) — 502, not a panic.
		// ctx.Error resets the response, so X-Cache is written after. No fetch dispatched: source
		// stays "bouine".
		ctx.Error("upstream error: no fast client configured", fasthttp.StatusBadGateway)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("BYPASS"))
		h.applyResponseRewrites(&ctx.Response.Header)
		return
	}
	h.streamBypass(ctx, "BYPASS")
}

// stripNoCacheFields removes headers named in a no-cache="…" field list before writing to the
// client: a cache MUST NOT forward them without successful revalidation (RFC 9111 §5.2.2.4).
func stripNoCacheFields(dst *fasthttp.ResponseHeader, ccHeader string) {
	if ccHeader == "" {
		return
	}
	cc := ParseCacheControl(ccHeader)
	if cc.NoCacheFields == "" {
		return
	}
	for _, field := range strings.FieldsFunc(cc.NoCacheFields, func(r rune) bool {
		return r == ',' || r == ' '
	}) {
		if field != "" {
			del := header.InternKey(field)
			dst.Del(del)
		}
	}
}

// stripConnectionListedHeaders removes headers listed in the stored response's Connection
// header (RFC 9110 §7.6.1): per-connection fields must not be forwarded by proxies.
func stripConnectionListedHeaders(dst *fasthttp.ResponseHeader, stored header.Map) {
	conn := stored.Get(header.Connection)
	if conn == "" {
		return
	}
	for _, field := range strings.FieldsFunc(conn, func(r rune) bool {
		return r == ',' || r == ' '
	}) {
		if field != "" {
			del := header.InternKey(field)
			dst.Del(del)
		}
	}
}

// cacheResult selects the X-Cache header and optional Warning for served objects.
type cacheResult int

const (
	cacheHit         cacheResult = iota
	cacheStale                   // SWR / SIE path — adds Warning: 110
	cacheRevalidated             // origin confirmed freshness via 304
)

// serveObject writes a cached object with the appropriate X-Cache and Age; stale serves add
// Warning: 110 (RFC 7234 §5.5.3). src rides the XBouineSource UserValue (zero alloc). First
// hit builds a pre-built *fasthttp.ResponseHeader (excluding hop-by-hop, internal, no-cache,
// and dynamic fields); later hits CopyTo it (one bulk copyArgs instead of N SetCanonical).
// Only Age/X-Cache/Warning are set per request; SetBodyRaw is zero-copy.
func (h *Handler) serveObject(ctx *fasthttp.RequestCtx, obj *api.Object, now time.Time, result cacheResult, src api.Source) {
	h.serveObjectBody(ctx, obj, nil, now, result, src)
}

// serveObjectBody is serveObject with the body served apart from the object (see lookup): body is
// nil when the object owns its body. fasthttp writes the response after the handler returns, by
// which time a handed-apart copy is back in its pool, so that one is copied into the response.
func (h *Handler) serveObjectBody(ctx *fasthttp.RequestCtx, obj *api.Object, body *[]byte, now time.Time, result cacheResult, src api.Source) {
	dst := &ctx.Response.Header

	// Pre-built header for CopyTo: one bulk copy replaces per-header SetCanonical calls.
	fh := getOrComputeFastHeader(obj)
	fh.CopyTo(dst)

	var ageBuf [16]byte
	ageSeconds := int64(ComputeAge(obj, now).Seconds())
	ageStr := strconv.AppendInt(ageBuf[:0], ageSeconds, 10)
	dst.SetCanonical(header.S2b(header.Age), ageStr)

	setSourceUserValue(ctx, src)

	switch result {
	case cacheHit:
		dst.SetCanonical(header.S2b(header.XCache), header.S2b("HIT"))
	case cacheStale:
		dst.SetCanonical(header.S2b(header.XCache), header.S2b("STALE"))
		dst.SetCanonical(header.S2b(header.Warning), header.S2b(`110 - "Response is Stale"`))
	case cacheRevalidated:
		dst.SetCanonical(header.S2b(header.XCache), header.S2b("REVALIDATED"))
	}

	// Sync (ADR-0063): under sync the origin's CDC-family lines are replaced (I3, the synthesis
	// is authoritative) and the cap synthesized from bouine's own clock — before the route's
	// response rewrites, so header_set/header_remove remain the operator escape hatch (I7).
	if h.syncCDC {
		removeCDCFamily(dst)
		var cdcBuf [80]byte
		dst.SetCanonical(header.S2b(header.CDNCacheControl),
			appendServeCDCDirectives(cdcBuf[:0], obj, now, result))
	}

	ctx.SetStatusCode(obj.StatusCode)
	if !bytes.Equal(ctx.Method(), []byte("HEAD")) {
		if body != nil {
			ctx.Response.SetBody(*body)
		} else {
			ctx.Response.SetBodyRaw(obj.Body) // #nosec G705 -- obj.Body is an immutable cached origin response
		}
	}
	h.applyResponseRewrites(dst)
}

// collapsedFetch deduplicates concurrent fetches for the same key; the shared fetchResult is
// detached per caller (buildObject mutates its resMap). Authorized requests skip the dedup
// (collapseDenied, ADR-0052) — an authorized response is never shareable in-flight. Others park
// under collapseFlightKey: the variant key on a warm flight, the dimension-extended key on a
// cold include_headers route, no shared flight on a cold include-free miss (ADR-0057). A
// client-state response (Set-Cookie/Set-Login) is never handed to a second caller (ADR-0067).
func (h *Handler) collapsedFetch(ctx *fasthttp.RequestCtx, lookupKey, primaryKey api.Key, obj *api.Object, ri RequestInfo) fetchResult {
	if collapseDenied(ri) {
		res := h.doFetch(ctx)
		res.Header = res.Header.ownedClone()
		return res
	}
	sfKey := collapseFlightKey(h, primaryKey, lookupKey, obj, ri)
	if sfKey == (api.Key{}) {
		res := h.doFetch(ctx)
		res.Header = res.Header.ownedClone()
		return res
	}
	suffix := uint64(0)
	if bytes.Equal(ctx.Method(), []byte("HEAD")) {
		suffix = headRevalKeySuffix
	}
	v, _, shared := h.flight.Do(sfKey.SingleFlightKey(suffix), func() (any, error) {
		res := h.doFetch(ctx)
		return res, nil
	})
	res := v.(fetchResult)
	if shared && flightUnshareable(res) {
		// ADR-0067: the flight's response carries client-state headers minted for whichever caller
		// fetched it — never served to another caller, nor a 206 holding only that request's
		// Range bytes. x/sync cannot distinguish leader from follower (both see shared=true), so
		// every shared caller fetches its own; a solo caller keeps its own. The cost — one extra
		// fetch when a client-state origin meets concurrent anonymous misses — mirrors ADR-0052's
		// refusal to collapse what cannot be proven shareable.
		res = h.doFetch(ctx)
	}
	res.Header = res.Header.ownedClone()
	return res
}

// revalKeySuffix XORs the key with a constant: a singleflight key that never collides with
// regular fetches while still deduplicating concurrent revalidations.
const revalKeySuffix uint64 = 0x726576616c // "reval" in ASCII

// headRevalKeySuffix separates HEAD-led fetch flights from GET-led ones in the singleflight
// space: a HEAD representation cannot substitute a GET one — sharing let a GET follower store a
// HEAD-led flight's empty body under the GET-shared key (the #752 poisoning via singleflight),
// and would hand a HEAD follower a GET-led full response. HEAD collapses with HEAD; background
// fetches remap HEAD→GET (remapHeadToGet) and stay in the GET space. The cache KEY space is
// untouched — BuildKey still folds HEAD into GET; only the in-flight dedup is method-aware.
const headRevalKeySuffix uint64 = 0x68656164 // "head" in ASCII

// collapsedFetchBg deduplicates concurrent background fetches for the same key: every caller
// holds a stored object, so the flight key already encodes the declared dimensions. Authorized
// requests still skip (collapseDenied, ADR-0052).
func (h *Handler) collapsedFetchBg(ctx context.Context, req *fasthttp.Request, key api.Key, ri RequestInfo) fetchResult {
	if collapseDenied(ri) {
		res := h.doFetchBg(ctx, req)
		res.Header = res.Header.ownedClone()
		return res
	}
	v, _, _ := h.flight.Do(key.SingleFlightKey(0), func() (any, error) {
		res := h.doFetchBg(ctx, req)
		return res, nil
	})
	res := v.(fetchResult)
	res.Header = res.Header.ownedClone()
	return res
}

// collapsedRevalidateBg deduplicates concurrent revalidations for the same key. Authorized
// requests skip entirely (collapseDenied, ADR-0052): the conditional carries the caller's
// credentials, so its response is never shareable in-flight. Every revalidation holds a stored
// object, so the flight always shares; the refusal branch is defense-in-depth.
func (h *Handler) collapsedRevalidateBg(ctx context.Context, req *fasthttp.Request, lookupKey, primaryKey api.Key, stale *api.Object, ri RequestInfo) fetchResult {
	sfKey := api.Key{}
	if !collapseDenied(ri) {
		sfKey = collapseFlightKey(h, primaryKey, lookupKey, stale, ri)
	}
	if sfKey == (api.Key{}) {
		res := h.doFetchBgDirect(ctx, req)
		res.Header = res.Header.ownedClone()
		return res
	}
	suffix := revalKeySuffix
	if req.Header.IsHead() {
		suffix = headRevalKeySuffix
	}
	v, _, shared := h.flight.Do(sfKey.SingleFlightKey(suffix), func() (any, error) {
		res := h.doFetchBgDirect(ctx, req)
		return res, nil
	})
	res := v.(fetchResult)
	if shared && res.StatusCode != fasthttp.StatusNotModified && flightUnshareable(res) {
		// ADR-0067: a full 200 carrying client state is per-caller, as is a 206: every shared
		// caller re-issues its own conditional fetch. A 304 never leaks client state:
		// MergeHeaders304 excludes it, and the follower's response is served from the object.
		res = h.doFetchBgDirect(ctx, req)
	}
	res.Header = res.Header.ownedClone()
	return res
}

// flightUnshareable reports whether a shared flight's response may be served only to the
// request that fetched it: client state (ADR-0067), or a 206 holding just that request's Range.
func flightUnshareable(res fetchResult) bool {
	return res.Err == nil && (carriesClientState(res.Header) ||
		res.StatusCode == fasthttp.StatusPartialContent)
}

func (h *Handler) doFetchBg(ctx context.Context, req *fasthttp.Request) (res fetchResult) {
	defer func() {
		if r := recover(); r != nil {
			if err, ok := r.(error); ok && errors.Is(err, ErrAbortHandler) {
				res = fetchResult{Err: ErrAbortHandler}
				return
			}
			panic(r) //nolint:forbidigo // re-panic for real (non-abort) panics
		}
	}()
	if h.fastClient == nil {
		if h.upstream != nil {
			// Upstream fallback (#598): the caller (revalidate / refresh) already built the
			// complete upstream-bound request shape — replay it verbatim into the scratch ctx.
			return h.fetchViaUpstreamRequest(req)
		}
		return fetchResult{Err: ErrNoFastClient}
	}
	// The caller starts the bouine.origin span and passes only its context; the span's owner
	// ends it and records errors from the result. Deadline-based timeout: ctx.Deadline() maps to
	// kernel connection deadlines (the old WithCancel + AfterFunc never reached production
	// transports — fetch_timeout was silently ignored). Unlike the foreground doFastFetch, this
	// path uses context.WithTimeout because background callers cancel on shutdown and that
	// cancellation must reach the transport. Deliberately unslotted on fetchSem: callers are
	// bounded by their own pools; the old opportunistic acquire only starved foreground misses.
	fetchCtx := ctx

	if h.fetchTimeout > 0 {
		var cancel context.CancelFunc
		fetchCtx, cancel = context.WithTimeout(fetchCtx, h.fetchTimeout)
		defer cancel()
	}

	resp := fasthttp.AcquireResponse()

	fetchStart := time.Now()
	if err := h.fastClient.Do(fetchCtx, req, resp); err != nil {
		fasthttp.ReleaseResponse(resp)
		return fetchResult{Err: fmt.Errorf("origin fetch: %w", err)}
	}

	if h.maxResponseBytes > 0 && int64(len(resp.Body())) > h.maxResponseBytes {
		fasthttp.ReleaseResponse(resp)
		return fetchResult{Err: fmt.Errorf("upstream response exceeds %d bytes", h.maxResponseBytes)}
	}

	hdrMap := header.FromFastHTTPFetched(&resp.Header)

	statusCode := resp.StatusCode()
	// Exact-size copy: the body may be stored, and the hot tier pins slice slack for the object's
	// lifetime.
	bodyCopy := make([]byte, len(resp.Body()))
	copy(bodyCopy, resp.Body())
	fasthttp.ReleaseResponse(resp)

	return fetchResult{
		StatusCode: statusCode,
		Header:     fromHeaderMap(hdrMap),
		Body:       bodyCopy,
		bodyOwned:  true,
		Delay:      time.Since(fetchStart),
	}
}

// fillReentryUserKey marks a request re-entering after a fill flight (ADR-0066): its own fetch
// must never park on a fill flight again, or the completed leader's not-yet-deleted entry would
// spin the follower between wake and re-lookup. Scoped to internal/cache.
const fillReentryUserKey = "bouine.fill_reentry"

// fillWaveUserKey carries the released fill wave's size from serveFillFollower to the
// follower's own-fetch site. Set alongside fillReentryUserKey on every re-entry; scoped to
// internal/cache.
const fillWaveUserKey = "bouine.fill_wave"

// fillRefetchStaggerPerFollower and fillRefetchStaggerMax bound the stagger window over
// which a released fill wave re-fetches: each follower sleeps a uniform-random slice of a
// window growing linearly with the wave, capped at 100ms — the same scale as fetchWaitTimeout.
const (
	fillRefetchStaggerPerFollower = time.Millisecond
	fillRefetchStaggerMax         = 100 * time.Millisecond
)

// fillRefetchDelay returns the stagger delay for one member of a released wave of n: a lone
// follower never delays; wave members spread over a window proportional to the wave so the
// origin observes staggered arrivals, never one synchronized burst.
func fillRefetchDelay(n int) time.Duration {
	if n <= 1 {
		return 0
	}
	window := time.Duration(n) * fillRefetchStaggerPerFollower
	if window > fillRefetchStaggerMax {
		window = fillRefetchStaggerMax
	}
	return time.Duration(rand.IntN(int(window))) //nolint:gosec // G404: herd-release spacing, not crypto
}

// waveSize reads the released wave's size from the re-entered request's user value; absent (0)
// means not a fill follower — a lone sequential arrival, never delayed.
func waveSize(ctx *fasthttp.RequestCtx) int {
	if n, ok := ctx.UserValue(fillWaveUserKey).(int); ok {
		return n
	}
	return 0
}

// fetchAndStore fills a miss, parking concurrent misses for the same key on one leader flight
// when the collapse rules allow it. Personal requests (Authorization, Cookie) and unsafe
// methods never share (ADR-0052/0054). Every other request parks under fetchFlightKey
// (ADR-0057 + ADR-0066): the lookup/dimension key on warm and declared-dimension flights
// (followers receive the leader's buffered result), and the fill-flight key on an anonymous
// cold include-free miss — whose followers never receive the leader's bytes; they wait for the
// store settle and re-enter the pipeline (serveFillFollower).
func (h *Handler) fetchAndStore(ctx *fasthttp.RequestCtx, lookupKey, primaryKey api.Key, obj *api.Object, ri RequestInfo) {
	if ctx.UserValue(fillReentryUserKey) == true {
		// A fill follower fetching its own: never re-park. When part of a released wave (nothing
		// usable stored), the wave must not reach the origin as a synchronized burst: N followers
		// completing within microseconds cluster same-status responses adjacently in the pool's
		// passive-health accounting (a healthy origin serving one 5xx path can hit the
		// consecutive-5xx ejection threshold off a single wave — PR #837, #839) and hammer a
		// struggling origin. The stagger restores the sequential arrival spread; store-served
		// followers never pass here (zero added latency).
		time.Sleep(fillRefetchDelay(waveSize(ctx)))
		h.streamMiss(ctx, primaryKey, ri, newInflightStream())
		return
	}
	sfKey, fillFlight := fetchFlightKey(h, primaryKey, lookupKey, obj, ri)
	if sfKey == (api.Key{}) {
		h.streamMiss(ctx, primaryKey, ri, newInflightStream())
		return
	}
	if fillFlight && h.unstorableMemo.bypass(primaryKey) {
		// The key's last fill settled no-store/private within the window (ADR-0066 #2): parking
		// again could only hand every follower the wait plus stagger before the same own-fetch —
		// the fill provably stores nothing shareable. Fetch own immediately, the sequential
		// behavior; no bytes shared, so the follower's response passes exactly the gates a
		// sequential request passes.
		if h.FillBypassInc != nil {
			h.FillBypassInc.Inc()
		}
		h.streamMiss(ctx, primaryKey, ri, newInflightStream())
		return
	}
	// Try to become the streaming leader for this key.
	// If another request is already streaming, wait for its buffered result.
	inflight := newInflightStream()
	if actual, loaded := h.inflightStreams.loadOrStore(sfKey, inflight); loaded {
		// Follower: wait for the leader's buffered result.
		existing := actual
		existing.followers.Add(1)
		if fillFlight {
			h.serveFillFollower(ctx, lookupKey, ri, existing)
			return
		}
		<-existing.done
		res := existing.res
		if res.Err != nil {
			if errors.Is(res.Err, ErrStreamUnshareable) {
				// The leader's response was unbuffered (SSE, variant overflow): no body to
				// share, and the leader released us at header time. Fetch our own — outside
				// singleflight: a live stream cannot be replayed (ADR-0042).
				h.streamMiss(ctx, primaryKey, ri, newInflightStream())
				return
			}
			if errors.Is(res.Err, ErrFetchShed) {
				h.writeShed503(ctx, "MISS")
				// The leader shed without fetching: schedule the bounded
				// background refill so this shed is not a lost re-warm.
				h.triggerShedRefill(ri, lookupKey)
				return
			}
			writeUpstreamError(ctx, res.Err)
			ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
			ctx.SetUserValue(header.XBouineSource, "origin")
			h.applyResponseRewrites(&ctx.Response.Header)
			return
		}
		// No re-store: the leader already stored.
		h.writeBufferedResult(ctx, res, primaryKey, ri)
		return
	}
	// Leader: remove from inflight map when done.
	defer h.inflightStreams.delete(sfKey)
	h.streamMiss(ctx, primaryKey, ri, inflight)
}

// dropStaleOwnerHints invalidates the H1 fast path's peer hints before a fill follower
// re-enters ServeRequest. The hints prove the owner was asked — BEFORE the leader's fill
// settled, which may have changed the owner's answer (stored locally or peerPut). With a stale
// hint, a non-owner follower would fetch its own origin copy instead of serving the fill's
// object from the owner — losing the store-mediated serve ADR-0066 promises in strong mode.
func dropStaleOwnerHints(ctx *fasthttp.RequestCtx) {
	ctx.SetUserValue(api.OwnerMissContextKey, false)
	ctx.SetUserValue(api.OwnerGateRejectContextKey, false)
	ctx.SetUserValue(api.OwnerShedContextKey, false)
}

// serveFillFollower resolves a fill-flight follower (ADR-0066): it NEVER reads the leader's bytes.
// It waits for the fill to settle in the store, then re-enters ServeRequest as a freshly-arrived
// request — every response passes the same gates a sequential request passes (Vary selection,
// RFC 9111 §3.5 storage, freshness, conditionals — pinned byte-for-byte by
// TestFetchAndStore_FillFollowerSequentialEquivalence). Error verdicts follow the same rule (a
// transient leader failure is not the follower's response), except ErrFetchShed keeps its direct
// 503: the shed signals semaphore saturation and a re-fetch would queue behind it. The re-entry
// guard bounds the follower's own fetch to one.
func (h *Handler) serveFillFollower(ctx *fasthttp.RequestCtx, lookupKey api.Key, ri RequestInfo, existing *inflightStream) {
	// The re-entry re-asks the owner: the pre-fill hints are stale once
	// the leader's fill has (or will) populated the owner.
	dropStaleOwnerHints(ctx)
	<-existing.stored
	// Carry the wave size to the own-fetch site: every follower that ends up fetching its own
	// staggers over a window proportional to the wave instead of the burst the settle signal
	// would produce.
	ctx.SetUserValue(fillWaveUserKey, int(existing.followers.Load()))
	res := existing.res
	if res.Err != nil {
		if errors.Is(res.Err, ErrFetchShed) {
			h.writeShed503(ctx, "MISS")
			// The leader shed without fetching: schedule the bounded refill — not a lost
			// re-warm. The follower does not re-fetch: its acquire would wait on the same
			// semaphore; the 503 is the verdict a sequential request receives under the same load.
			h.triggerShedRefill(ri, lookupKey)
			return
		}
		// Every other error verdict — transport failure, or the leader's response being unshareable
		// (SSE, variant overflow) — means nothing usable was stored: the follower fetches its own
		// through the pipeline (ADR-0066 sequential equivalence; the re-entry guard bounds it),
		// since inheriting the leader's error would answer a concurrent request with another
		// request's verdict.
		ctx.SetUserValue(fillReentryUserKey, true)
		h.ServeRequest(ctx)
		return
	}
	// The fill settled (or was definitively unstorable). Behave as a freshly-arrived request:
	// identical gates, variant selection, freshness, and conditional handling.
	ctx.SetUserValue(fillReentryUserKey, true)
	h.ServeRequest(ctx)
}

// writeShed503 writes the 503 + Retry-After for a shed request (semaphore wait expired, no
// stale in scope) — distinct from the 502 origin-failure mapping: the origin was never
// contacted, so clients should retry shortly (#562). No source UserValue.
func (h *Handler) writeShed503(ctx *fasthttp.RequestCtx, xCache string) {
	ctx.Error("origin fetch queue full", fasthttp.StatusServiceUnavailable)
	ctx.Response.Header.SetCanonical(header.S2b(header.RetryAfter), header.S2b("1"))
	ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b(xCache))
}

// writeBufferedResult writes a fetchResult to the client without storing (the leader stored);
// used by singleflight followers on the streaming miss path.
func (h *Handler) writeBufferedResult(
	ctx *fasthttp.RequestCtx,
	res fetchResult,
	_ api.Key,
	_ RequestInfo,
) {
	dst := &ctx.Response.Header
	res.Header.CopyToFastHTTP(dst)
	dst.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
	ctx.SetUserValue(header.XBouineSource, "origin")
	// Same corrected Age as the leader's response (RFC 9111 §4.2.3): origin Age + the leader's
	// response delay — followers must not report a different initial age; res.Delay rides the
	// shared fetchResult.
	setCorrectedAgeHeader(dst, res.Header, res.Delay)
	ctx.SetStatusCode(res.StatusCode)
	if !bytes.Equal(ctx.Method(), []byte("HEAD")) {
		ctx.Response.SetBodyRaw(res.Body)
	}
	h.applyResponseRewrites(dst)
}

// fetchAndStoreStayinAlive is fetchAndStore falling back to the super-stale obj when the
// upstream is unavailable. src is the lookup source threaded to stale-fallback serves;
// lookupKey (possibly a variant key) drives singleflight dedup so different variants never
// collapse into one fetch; primaryKey is the canonical key for Vary variant storage.
func (h *Handler) fetchAndStoreStayinAlive(ctx *fasthttp.RequestCtx, lookupKey, primaryKey api.Key, stale *api.Object, now time.Time, src api.Source, ri RequestInfo) {
	res := h.collapsedFetch(ctx, lookupKey, primaryKey, stale, ri)
	if res.Err != nil {
		if errors.Is(res.Err, ErrFetchShed) {
			// Shed — the queue was full for fetchWaitTimeout. Debug level so a shed storm
			// cannot INFO-spam; the shed counter carries the signal.
			h.logger.Debug("stayin-alive: fetch wait timeout, serving stale",
				"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
				"key", lookupKey)
			// Stale protects this client, but the shed must not be a lost
			// refill: schedule the bounded background re-warm.
			h.triggerShedRefill(ri, lookupKey)
		} else if h.stayinLog.shouldLog() {
			h.logger.Info("stayin-alive: upstream unreachable, serving stale indefinitely",
				"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
				"error", res.Err, "key", lookupKey)
		}
		h.serveObject(ctx, stale, now, cacheStale, src)
		return
	}
	if res.StatusCode >= 500 {
		if h.stayinLog.shouldLog() {
			h.logger.Info("stayin-alive: upstream 5xx, serving stale indefinitely",
				"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
				"status", res.StatusCode, "key", lookupKey)
		}
		h.serveObject(ctx, stale, now, cacheStale, src)
		return
	}
	// RFC 9111 §4.3.5 (freshening with HEAD): a full origin response to a HEAD on a stale-but-
	// choosable entry updates the stored headers and freshness instead of being merely served
	// through; a non-freshenable response falls to writeAndMaybeStore's write-through.
	if bytes.Equal(ctx.Method(), []byte("HEAD")) &&
		h.freshenFromHead(ctx, res, lookupKey, stale, now, src, ri) {
		return
	}
	h.writeAndMaybeStore(ctx, res, primaryKey, stale, ri)
}

// revalidate sends a conditional request and refreshes the stored object. lookupKey (possibly
// a variant key) drives singleflight dedup and stores the 304-refreshed object; primaryKey is
// the canonical key for variant storage in writeAndMaybeStore.
// anchor is the store object the request read before the revalidation —
// nil when unavailable; the 304's refresh stores in place only against it.
func (h *Handler) revalidate(ctx *fasthttp.RequestCtx, primaryKey api.Key, lookupKey api.Key, stale *api.Object, now time.Time, src api.Source, ri RequestInfo, anchor *api.Object) {
	revalReq := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(revalReq)
	revalReq.Header.SetMethodBytes(ctx.Method())
	revalReq.SetRequestURIBytes(h.originURI(ctx.RequestURI()))
	revalReq.Header.SetHostBytes(ctx.Host())
	copyOutboundHeaders(&revalReq.Header, &ctx.Request.Header)
	// Normalize AE to the bucket token so the revalidated variant
	// matches the key's bucket claim (see rewriteOutboundAE).
	h.rewriteOutboundAE(&revalReq.Header)
	// Client-identity headers (request.forwarded, issue #769) on the
	// outbound copy only — see applyForwardedCtx.
	h.applyForwardedCtx(&revalReq.Header, ctx)
	setConditionalHeaders(func(k, v string) { revalReq.Header.Set(k, v) }, stale)

	// Collapse concurrent revalidations for the same key — each would otherwise fire its own
	// conditional request. The key is suffixed to avoid colliding with fetch collapsing. Start
	// here, not inside doFetchBg, so the span carries this request's attributes; each caller owns
	// its span.
	revalCtx, revalSpan := tracing.StartOriginSpan(
		tracing.SpanContextFromRequest(ctx),
		ctx.Method(), ctx.Path(), h.poolName, h.routeName,
	)
	// Join the client trace like the other foreground fetches; the
	// singleflight leader's span context is what gets injected.
	tracing.InjectFastHTTP(revalCtx, revalReq)
	res := h.collapsedRevalidateBg(revalCtx, revalReq, lookupKey, primaryKey, stale, ri)
	if res.Err != nil {
		tracing.RecordError(revalSpan, res.Err)
	}
	// Not deferred: a defer would extend the span over the post-fetch
	// serve work below, which is not the origin fetch.
	revalSpan.End()

	// stale-on-error gate: the connection-error and 5xx paths share the same
	// staleFallbackAllowed check so the policy cannot drift between error sites. stayinAlive
	// bypasses the gate (an explicit emergency-mode override). staleFallbackAllowed is false for
	// must/proxy-revalidate, no-cache, and s-maxage — all require successful revalidation before
	// serving stale (RFC 9111 §5.2.2). The cache-tests suite expects stale serving on origin
	// errors regardless of an explicit SIE window (matching Trafficserver and squid).
	if h.stayinAlive && (res.Err != nil || res.StatusCode >= 500) {
		if h.stayinLog.shouldLog() {
			if res.Err != nil {
				h.logger.Info("stayin-alive: upstream unreachable, serving stale indefinitely",
					"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
					"error", res.Err, "key", stale.Key)
			} else {
				h.logger.Info("stayin-alive: upstream 5xx, serving stale indefinitely",
					"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
					"status", res.StatusCode, "key", stale.Key)
			}
		}
		h.serveObject(ctx, stale, now, cacheStale, src)
		return
	}
	if res.Err != nil {
		if staleFallbackAllowed(stale) {
			h.serveObject(ctx, stale, now, cacheStale, src)
			return
		}
		writeUpstreamError(ctx, res.Err)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
		ctx.SetUserValue(header.XBouineSource, "origin")
		h.applyResponseRewrites(&ctx.Response.Header)
		return
	}
	if res.StatusCode >= 500 {
		if staleFallbackAllowed(stale) {
			h.serveObject(ctx, stale, now, cacheStale, src)
			return
		}
	}

	if res.StatusCode == fasthttp.StatusNotModified {
		refreshed := h.refreshFrom304(stale, res, ri, now)
		// Drift check before the store (ADR-0058): refreshed.VaryValue carries the merged 304
		// declaration; purging first removes the old resolver even if the variant re-lands.
		h.detectVaryDrift(ctx, stale, ri, res.StatusCode, refreshed.VaryValue)
		// safeBody nil: the slow path's refreshed.Body is ownedObject's
		// copy (or a heap body that outlives eviction) — safe to read.
		h.storeRefreshObject(ctx, lookupKey, refreshed, ri, anchor, nil)
		// RFC 9111 §4.3.1: a 304 means the stored conditionals are satisfied. The client's own
		// conditional is evaluated against the freshened validators — the complement of the rule
		// that a 304 whose ETag is not in the client's list MUST produce a 200. A matching
		// If-None-Match/If-Modified-Since gets the 304 it asked for.
		if h.tryConditional304Fast(ctx, refreshed, src, "REVALIDATED", cacheRevalidated, now, h.rewriteHook()) {
			return
		}
		h.serveObject(ctx, refreshed, now, cacheRevalidated, src)
		return
	}

	// RFC 9111 §4.3.5: the origin answered the HEAD with a full response. Serve the freshened
	// stored entry (retained headers + the HEAD's §3.2 updates) while the stored GET body stays
	// (#752); non-freshenable responses fall to the ordinary write-through. GETs take the full-
	// response handling below.
	if bytes.Equal(ctx.Method(), []byte("HEAD")) &&
		h.freshenFromHead(ctx, res, lookupKey, stale, now, src, ri) {
		return
	}

	// A 200 is a full fresh response: writeAndMaybeStore compares its effectiveVary against the
	// stored one INSIDE the cacheability gate — an uncacheable response must not purge the live
	// surface it will not replace.
	h.writeAndMaybeStore(ctx, res, primaryKey, stale, ri)
}

// refreshFrom304 builds an updated copy of stale after a metadata-only validating response (a
// 304, or a HEAD via freshenFromHead, RFC 9111 §4.3.5): merges the validating response's
// headers and recomputes freshness, keeping status and body.
func (h *Handler) refreshFrom304(stale *api.Object, res fetchResult, ri RequestInfo, now time.Time) *api.Object {
	refreshed := stale.CloneForRefresh()
	refreshed.StoredAt = now
	// Restamp the grace-retention pair from the route's CURRENT config
	// (ADR-0051): the refreshed object replaces the stored one, so the
	// flag must track the route's stayin_alive setting as of now —
	// inheriting the stale object's value would pin (or unpin) retention
	// based on the config at the original fill.
	refreshed.KeepGrace = h.stayinAlive
	refreshed.Pool = h.poolName
	// Reset Hits for the new TTL window: Object.Hits is a SIEVE eviction signal; the popularity
	// gate uses windowHits from the store.
	refreshed.Hits = 0
	MergeHeaders304(refreshed, res.Header.ToMap())
	// Recompute HasDate in case the 304 response added or changed Date.
	refreshed.HasDate = refreshed.Header.Has(header.Date)
	// effectiveVary keeps the stored VaryValue carrying the include_headers union across
	// revalidation: a 304 that drops Vary must not collapse an include-keyed variant onto the
	// primary key.
	refreshed.VaryValue = effectiveVary(refreshed.Header, h.policy)
	// Recompute VaryKey from the same union: CloneForRefresh copies it verbatim, and a 304 that
	// changes Vary would skew the pair — a mismatch the peer gates reject on sight, failing every
	// peer fetch until TTL (the bug class buildObject guards against). A union containing "*" is
	// unkeyable the way lookup treats it (VariantKey short-circuits to primary on
	// varyContainsStar), so a "Vary: *" 304 merged over an include-keyed object must blank
	// VaryKey for the pair to stay consistent with every lookup site.
	if refreshed.VaryValue != "" && !varyContainsStar(refreshed.VaryValue) {
		refreshed.VaryKey = BuildVaryKey(refreshed.VaryValue, ri.Header, h.policy)
	} else {
		refreshed.VaryKey = ""
	}
	// Recompute CacheControl string and parsed TTL from the updated headers.
	refreshed.CacheControl = refreshed.Header.Get(header.CacheControl)
	newCC := ParseCacheControl(refreshed.CacheControl)
	refreshed.RespNoCache = newCC.NoCache
	refreshed.RespMustRevalidate = newCC.MustRevalidate || newCC.ProxyRevalidate
	if ttl, ok := FreshnessLifetime(newCC, refreshed.Header.Get); ok {
		refreshed.TTL = ttl
	}
	// Re-apply the route override (success responses only) so a 304 cannot revert storage lifetime
	// to the upstream's (potentially shorter) max-age; errors keep the ladder TTL (ADR-0059).
	if ttl := h.fp.overrideTTLFor(refreshed.StatusCode); ttl > 0 {
		refreshed.TTL = ttl
	}
	// Re-apply the route's SWR override so a merged swr directive cannot revert the bounded stale
	// window (ADR-0083) — the same guarantee the TTL re-application gives OverrideTTL; a 304
	// never widens past the operator's configured window. No-op without an override.
	if swr := h.fp.swrOverrideFor(refreshed.StatusCode); swr > 0 {
		refreshed.StaleWhileRevalidate = swr
	}
	// RFC 9111 §4.2.3: a 304 is an origin response too — its round-trip delay ages the freshened
	// object exactly like a full response's (Age + response_delay, floored by apparent age).
	// Without it a slow-origin 304 would restore full freshness to already-aged validators.
	refreshed.OriginAge = correctedInitialAge(
		parseOriginAge(refreshed.Header), res.Delay,
		refreshed.Header.Get(header.Date), now)
	if newETag := res.Header.Get(header.ETag); newETag != "" {
		refreshed.ETag = newETag
	}
	// Recompute the parsed Last-Modified from the merged line so future revalidations send the
	// merged validator (setConditionalHeaders reads the parsed field).
	if lm := refreshed.Header.Get(header.LastModified); lm != "" {
		if t, err := time.Parse(httpTimeFormat, lm); err == nil {
			refreshed.LastModified = t
		}
	}
	return refreshed
}

// freshenFromHead applies RFC 9111 §4.3.5 to a full response for a HEAD on a stored GET entry:
// update the stored headers (§3.2 merge) and freshness, preserving status and body (never store a
// bodiless response, #752); the client gets the freshened headers under the HEAD's status, no
// body. true = handled; false = ordinary write-through (never stores for a HEAD client), when:
// validators or Content-Length mismatch (representations differ — stale, not freshened); status
// other than 200/410 (§4.3.5 specifies 200; cache-tests extends to 410 — redirects must keep
// reaching GET clients); or the fetch returned a body (a bodied fetch is a full GET response).
func (h *Handler) freshenFromHead(
	ctx *fasthttp.RequestCtx,
	res fetchResult,
	lookupKey api.Key,
	stale *api.Object,
	now time.Time,
	src api.Source,
	ri RequestInfo,
) bool {
	if res.StatusCode != fasthttp.StatusOK && res.StatusCode != fasthttp.StatusGone {
		return false
	}
	if len(res.Body) > 0 || !headFreshenAllowed(stale, res) {
		return false
	}
	// refreshFrom304 is the shared §3.2 merge machinery: clone (keeping status and body), merge
	// headers, recompute freshness — identical requirements for a HEAD response.
	refreshed := h.refreshFrom304(stale, res, ri, now)
	// Drift check before the store (ADR-0058), mirroring the 304 branch.
	h.detectVaryDrift(ctx, stale, ri, res.StatusCode, refreshed.VaryValue)
	h.storeObject(ctx, lookupKey, refreshed, ri, false, 0, false)
	// The HEAD client's own conditional is evaluated against the
	// freshened entry, mirroring the 304 branch (§4.3.1).
	if h.tryConditional304Fast(ctx, refreshed, src, "REVALIDATED", cacheRevalidated, now, h.rewriteHook()) {
		return true
	}
	dst := &ctx.Response.Header
	fh := getOrComputeFastHeader(refreshed)
	fh.CopyTo(dst)
	var ageBuf [16]byte
	ageStr := strconv.AppendInt(ageBuf[:0], int64(ComputeAge(refreshed, now).Seconds()), 10)
	dst.SetCanonical(header.S2b(header.Age), ageStr)
	setSourceUserValue(ctx, src)
	dst.SetCanonical(header.S2b(header.XCache), header.S2b("REVALIDATED"))
	// Write-through status: the client gets the HEAD response's status
	// (e.g. 410), while the stored entry keeps its own.
	ctx.SetStatusCode(res.StatusCode)
	h.applyResponseRewrites(dst)
	return true
}

// headFreshenAllowed implements the §4.3.5 validator gate: freshen only when every received
// validator matches the stored entry and a received Content-Length matches the stored body's
// size. Any mismatch (or unparseable value) = representations differ — leave it stale.
func headFreshenAllowed(stale *api.Object, res fetchResult) bool {
	if e := res.Header.Get(header.ETag); e != "" && !etagMatch(e, stale.ETag) {
		return false
	}
	if lm := res.Header.Get(header.LastModified); lm != "" {
		lmTime := parseHTTPDate(lm)
		if lmTime.IsZero() || stale.LastModified.IsZero() || !stale.LastModified.Equal(lmTime) {
			return false
		}
	}
	if cl := res.Header.Get(header.ContentLength); cl != "" {
		n, err := strconv.Atoi(cl)
		if err != nil || int64(n) != stale.BodySize {
			return false
		}
	}
	return true
}

// triggerBgRevalidate fires the background goroutine fetching a fresh copy after a SWR serve.
// revalSem prevents goroutine explosion; revalWg tracks it so Close drains before store.Close.
func (h *Handler) triggerBgRevalidate(ri RequestInfo, key api.Key, stale *api.Object) {
	// Bail out early if the handler is already shutting down.
	select {
	case <-h.done:
		return
	default:
	}

	select {
	case h.revalSem <- struct{}{}:
	default:
		return // semaphore full — next client will retry
	}
	// Materialize the request fields now: ri's []byte fields alias the RequestCtx's internal
	// buffers, reused by the next keep-alive request once this handler returns — the background
	// goroutine must not read them after. ri.Header is an owned Map. HEAD is remapped to GET:
	// the fetch must reproduce the stored GET representation (RFC 9110 §9.3.2; #752) — the same
	// remap the fast path applies.
	bgReq := RequestInfo{
		Method: remapHeadToGet(ri.GetMethod()),
		URI:    ri.GetURI(),
		Host:   ri.GetHost(),
		Path:   ri.GetPath(),
		Header: ri.Header,
		TLS:    ri.TLS,
	}
	// Detach from the client's context (the fetch must survive the response), but wrap it so
	// Close can signal shutdown. context.Background, not WithoutCancel(ctx): the RequestCtx is
	// Reset for the next request once the handler returns, and retaining it as a parent keeps a
	// live reference whose Value lookups race with that reset.
	bgCtx, bgCancel := context.WithCancel(context.Background())
	h.revalWg.Add(1)
	go func() {
		defer func() {
			h.revalWg.Done()
			<-h.revalSem
		}()
		defer bgCancel()
		// Cancel the background fetch if the handler is shutting down so
		// we don't call store.Put on a closed store.
		go func() {
			select {
			case <-h.done:
				bgCancel()
			case <-bgCtx.Done():
			}
		}()
		h.doBackgroundRevalidate(bgCtx, bgReq, key, stale)
	}()
}

// doBackgroundRevalidate fetches a fresh copy and stores it, deduplicating concurrent SWR
// triggers for the same key. The stored/registry URI stays original; only the origin-bound
// URI is stripped.
func (h *Handler) doBackgroundRevalidate(ctx context.Context, ri RequestInfo, key api.Key, stale *api.Object) {
	// ADR-0068: resolvers never register for refresh; a stale resolver here is a pre-upgrade
	// registry entry. Its mirror variant refreshes on its own cycle, and a full-200 refresh of
	// the primary would re-store a body there — resurrecting the duplicate #824 removed.
	if stale.IsVaryResolver() {
		return
	}
	revalReq := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(revalReq)
	revalReq.Header.SetMethod(ri.GetMethod())
	revalReq.SetRequestURI(string(h.originURI([]byte(ri.GetURI()))))
	revalReq.Header.SetHost(ri.GetHost())
	ri.Header.Range(func(k, v string) bool {
		revalReq.Header.Set(k, v)
		return true
	})
	// Normalize AE to the bucket token so the revalidated variant
	// matches the key's bucket claim (see rewriteOutboundAE).
	h.rewriteOutboundAE(&revalReq.Header)
	// Client-identity headers (#769) from the captured info — no XFF append on background fetches.
	h.applyForwardedInfo(&revalReq.Header, ri)
	setConditionalHeaders(func(k, v string) { revalReq.Header.Set(k, v) }, stale)

	// The origin span starts here, detached from any client trace (the triggering response is
	// already served); still attribute-bearing so slow SWR fetches are filterable in Tempo.
	spanCtx, span := tracing.StartOriginSpan(
		ctx, []byte(ri.GetMethod()), []byte(ri.GetPath()), h.poolName, h.routeName,
	)
	defer span.End()

	staleHits := h.store.WindowHits(key)

	res := h.collapsedFetchBg(spanCtx, revalReq, key, ri)
	if res.Err != nil {
		// The span's owner records the failure: a fetch that never succeeded must not export clean
		// (errors were silently green before).
		tracing.RecordError(span, res.Err)
		return
	}

	if res.StatusCode == fasthttp.StatusNotModified {
		refreshed := h.refreshFrom304(stale, res, ri, time.Now())
		h.detectVaryDrift(ctx, stale, ri, res.StatusCode, refreshed.VaryValue)
		h.storeObject(ctx, key, refreshed, ri, true, staleHits, false)
		// A non-owner refreshing a peer-served stale copy (issue #857)
		// delivers it to the owner; no-op on the owner itself.
		h.forwardToOwnerIfRemote(ctx, refreshed)
		return
	}

	// Pre-parse Cache-Control/CDN-Cache-Control once instead of up to 6 times.
	bgResMap := res.Header.ToMap()
	bgParsed := newParsedResponse(res.StatusCode, ri.Header, bgResMap)

	if bgParsed.isCacheableWithDefault(h.fp.neg, h.fp.defaultTTL) {
		if h.skipStoreReason(bgResMap, len(res.Body)) != "" {
			return
		}
		h.detectVaryDrift(ctx, stale, ri, res.StatusCode, effectiveVary(bgResMap, h.policy))
		obj := h.buildObject(key, ri, res, bgResMap, nil, time.Now())
		// Keep the variant's primary link (ADR-0068): the owner registers a forwarded variant
		// in the primary's variant set, as for any peer-put variant.
		if obj.VaryKey != "" {
			obj.PairedKey = stale.PairedKey
		}
		h.storeObject(ctx, key, obj, ri, true, staleHits, res.bodyOwned)
		h.forwardToOwnerIfRemote(ctx, obj)
	}
}

func (h *Handler) writeAndMaybeStore(
	ctx *fasthttp.RequestCtx,
	res fetchResult,
	primaryKey api.Key,
	stale *api.Object,
	ri RequestInfo,
) {
	dst := &ctx.Response.Header
	res.Header.CopyToFastHTTP(dst)
	// Under sync the origin's CDC-family lines never reach a downstream
	// cache (ADR-0063 I3): the synthesized cap below is authoritative.
	if h.syncCDC {
		removeCDCFamily(dst)
	}
	// Overwrite origin-supplied attribution headers (prevent spoofing).
	dst.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
	ctx.SetUserValue(header.XBouineSource, "origin")
	// Cache the ToMap() result — used below for lookups (Age, Set-Cookie, Vary) and passed to
	// buildObject; each call allocates a new header.Map.
	resMap := res.Header.ToMap()
	// RFC 9111 §4.2.3/§5.1: compute Age from the corrected initial age — origin Age + response
	// delay, floored by apparent age — replacing any copied origin Age.
	setCorrectedAgeHeader(dst, res.Header, res.Delay)
	ctx.SetStatusCode(res.StatusCode)
	if !bytes.Equal(ctx.Method(), []byte("HEAD")) {
		ctx.Response.SetBodyRaw(res.Body)
	}
	h.applyResponseRewrites(dst)

	// A HEAD exchange must never (re)store: HEAD shares the GET cache key, and storing would
	// replace a live body with an empty one served to every subsequent GET (#752). The
	// revalidation path freshens from the HEAD's headers instead (RFC 9111 §4.3.5) and never
	// reaches this guard; the streaming path applies its own (!isHEAD); background fetchers remap
	// HEAD→GET (remapHeadToGet).
	if bytes.Equal(ctx.Method(), []byte("HEAD")) {
		return
	}

	// Pre-parse Cache-Control/CDN-Cache-Control once instead of up to 6 times.
	parsed := newParsedResponse(res.StatusCode, ri.Header, resMap)

	// Sync (ADR-0063): the fill cap is computed at header-processing time — the same fillFinalTTL
	// the object is stored with, so the advertised cap and stored clock never diverge — and
	// applies to every RFC-cacheable fill, stored or not. Uncacheable-to-shared fills (private,
	// no-store, Vary:*, unauthorized) never synthesize: a synthesized public line must never
	// override an origin privacy marker at a downstream cache (RFC 9111 §5.2.2.5, §5.2.2.7).
	var fillTTL *time.Duration
	if h.syncCDC && parsed.isCacheableWithDefault(h.fp.neg, h.fp.defaultTTL) {
		ttl := h.fillFinalTTLFor(resMap, res.Delay, parsed, time.Now())
		var cdcBuf [88]byte
		dst.SetCanonical(header.S2b(header.CDNCacheControl),
			appendFillCDCDirectives(cdcBuf[:0], parsed.respCC, originEffectiveMaxAge(parsed.respCC, resMap), ttl))
		fillTTL = &ttl
	}

	// Fill compression (ADR-0075) implies the response now varies by AE — one stored variant per
	// bucket even without origin Vary. Stamp the Vary BEFORE effectiveVary reads it and before
	// the client response is finalized, so the store key is the variant key and downstream caches
	// vary too (RFC 9111 §4.1, §7.1.4; nginx gzip_vary parity); identity-bucket fills get their
	// own variant instead of the compressed one.
	if h.compression != nil && parsed.isCacheableWithDefault(h.fp.neg, h.fp.defaultTTL) {
		stampAEDependentVary(&resMap, dst)
	}

	if parsed.isCacheableWithDefault(h.fp.neg, h.fp.defaultTTL) {
		if h.skipStoreReason(resMap, len(res.Body)) != "" {
			return
		}
		// Drift check inside the store gate (ADR-0058): only a response that WILL be stored may
		// purge the stored declaration. The cold-miss path passes stale=nil — a no-op.
		h.detectVaryDrift(ctx, stale, ri, res.StatusCode, effectiveVary(resMap, h.policy))
		// primaryKey is passed in from lookup() to avoid a redundant
		// buildKey call on the same request.
		storeKey := primaryKey
		if vary := effectiveVary(resMap, h.policy); vary != "" {
			storeKey = VariantKey(primaryKey, vary, ri.Header, h.policy)
		}
		obj := h.buildObject(storeKey, ri, res, resMap, fillTTL, time.Now())
		if storeKey != primaryKey {
			// Enforce the MaxVariants cap: RFC 9110 §12.5.5 — unbounded variants are a DoS vector.
			if !h.reserveVariantSlot(ctx, primaryKey, storeKey) {
				return
			}
			// ADR-0068: the variant carries its primary key so a write-to-owner RPC can
			// register it in the primary's variant set (cluster-wide purge reachability).
			obj.PairedKey = primaryKey
		}
		h.storeObject(ctx, storeKey, obj, ri, false, 0, res.bodyOwned)
		// In strong mode storeObject is a no-op for non-owners: forward the object to the owner
		// so subsequent peer-fetches hit instead of going to origin (#509).
		h.forwardToOwnerIfRemote(ctx, obj)
		if storeKey != primaryKey {
			// The primary-key entry is the metadata-only resolver (ADR-0068, #824): the old
			// clone shared the body slice, but the hot store deep-copies per Put — aliasing
			// copy, costing Vary URLs 2x their body in RAM.
			primaryObj := buildResolver(obj, primaryKey)
			h.storeObject(ctx, primaryKey, primaryObj, ri, false, 0, false)
			// Forward the primary (Vary-resolver) entry to its owner too —
			// the primary key may hash to a different owner than the variant.
			h.forwardToOwnerIfRemote(ctx, primaryObj)
		}
	}
}

// reserveVariantSlot ensures a slot for storeKey in the primary's variant set, reconciling
// evicted entries when the cap is reached; false if still exceeded after reconciliation.
func (h *Handler) reserveVariantSlot(reqCtx context.Context, primaryKey, storeKey api.Key) bool {
	return h.reserveVariantSlotMode(reqCtx, primaryKey, storeKey, false)
}

// reserveVariantSlotFromPeer registers a peer-put variant (ADR-0068): the fill ran on another
// node, and the primary's and variant's owners are independent ring assignments — skip the local
// primary probe (treating the absent primary as stale wipes live variants; a cluster purge would
// miss them). Registration ALWAYS succeeds, past the cap too: the object is already stored — a
// refused registration would leave a stored-but-untracked variant, servable yet invisible to the
// cluster-wide URL purge (RFC 9111 §4.4), the shape ADR-0068 closes. Growth bounded by SIEVE
// eviction and the dead-variant sweep; the cap stays a storage refusal on the local-fill path.
func (h *Handler) reserveVariantSlotFromPeer(reqCtx context.Context, primaryKey, storeKey api.Key) {
	h.reserveVariantSlotMode(reqCtx, primaryKey, storeKey, true)
}

// liveVariantSet returns the tracked set for primaryKey, registering an empty set when absent
// (a concurrent Purge may have detached it). variantMu held.
func (h *Handler) liveVariantSet(primaryKey api.Key) map[api.Key]struct{} {
	set := h.variantSets[primaryKey]
	if set == nil {
		set = make(map[api.Key]struct{})
		h.variantSets[primaryKey] = set
	}
	return set
}

// reconcileStaleIncarnation reconciles a primary key's variant set whose incarnation may have been
// evicted; variantMu held, released around the store probes (never span I/O), reacquired before
// returning. Single-node: absent primary = prior evicted incarnation — wipe wholesale. Cluster:
// the primary legitimately lives on another node while this one stores its variants — a wholesale
// wipe deleted LIVE registrations, invisible to the cluster purge (the shape ADR-0068 closes);
// liveness is decided per tracked variant (only entries gone from the local store are pruned).
// The set is re-read under the lock on every return path — a registration into a detached map is
// invisible to the next purge (#880).
func (h *Handler) reconcileStaleIncarnation(reqCtx context.Context, primaryKey api.Key) map[api.Key]struct{} {
	h.variantMu.Unlock()
	probeCtx := context.WithoutCancel(reqCtx)
	pkObj, _, _ := h.store.Get(probeCtx, primaryKey)
	if pkObj != nil {
		h.variantMu.Lock()
		return h.liveVariantSet(primaryKey)
	}
	if h.ownerFn == nil {
		h.variantMu.Lock()
		fresh := make(map[api.Key]struct{})
		h.variantSets[primaryKey] = fresh
		return fresh
	}
	// Snapshot the tracked keys UNDER the lock, then release around the per-variant probes:
	// iterating the live set without the lock races registrations — an unrecoverable
	// concurrent-map fatal (#880). pruneDeadVariants reacquires and returns the survivors.
	h.variantMu.Lock()
	set := h.variantSets[primaryKey]
	keys := make([]api.Key, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	h.variantMu.Unlock()
	return h.pruneDeadVariants(reqCtx, primaryKey, keys)
}

// pruneDeadVariants removes tracked variants gone from the local store (SIEVE/TTL, Delete, an
// already-run purge) and returns the surviving set. Called WITHOUT variantMu; reacquires it.
func (h *Handler) pruneDeadVariants(reqCtx context.Context, primaryKey api.Key, keys []api.Key) map[api.Key]struct{} {
	probeCtx := context.WithoutCancel(reqCtx)
	dead := make([]api.Key, 0, len(keys))
	for _, k := range keys {
		obj, _, _ := h.store.Get(probeCtx, k)
		if obj == nil {
			dead = append(dead, k)
		}
	}
	h.variantMu.Lock()
	set := h.liveVariantSet(primaryKey)
	for _, k := range dead {
		delete(set, k)
	}
	return set
}

// reserveVariantSlotMode is the shared implementation; fromPeer skips reconciliation and
// registers past the cap (the peer-put object is already stored). Cluster mode prunes
// per-variant liveness; wholesale wipes only in single-node mode, where an absent primary
// really retires the set.
func (h *Handler) reserveVariantSlotMode(reqCtx context.Context, primaryKey, storeKey api.Key, fromPeer bool) bool {
	h.variantMu.Lock()
	set := h.liveVariantSet(primaryKey)
	if _, exists := set[storeKey]; exists {
		h.variantMu.Unlock()
		return true
	}
	// The set may hold entries from a prior incarnation of this primary (SIEVE/TTL-evicted):
	// without reconciliation, variantSets grows without bound and stale entries mis-enforce the
	// cap. What "stale" means depends on the deployment shape (reconcileStaleIncarnation).
	if len(set) > 0 && !fromPeer {
		set = h.reconcileStaleIncarnation(reqCtx, primaryKey)
	}
	if len(set) < h.maxVariants {
		set[storeKey] = struct{}{}
		h.variantMu.Unlock()
		return true
	}
	// Cap reached: snapshot keys, release lock, probe store for
	// liveness, reacquire. pruneDeadVariants locks on return.
	keys := make([]api.Key, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	h.variantMu.Unlock()
	set = h.pruneDeadVariants(reqCtx, primaryKey, keys)
	if len(set) < h.maxVariants || fromPeer {
		// fromPeer tracks past the cap (reserveVariantSlotFromPeer): the object is already stored —
		// an untracked variant would be purge-proof. Local fills fall to the refusal below.
		set[storeKey] = struct{}{}
		h.variantMu.Unlock()
		return true
	}
	h.logger.Warn("vary cap exceeded, skipping variant storage",
		"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
		"primary_key", primaryKey, "cap", h.maxVariants)
	if h.VaryCapHits != nil {
		h.VaryCapHits.Inc()
	}
	h.variantMu.Unlock()
	return false
}

// invalidateAndProxy handles POST/PUT/DELETE: fetch via FastClient, proxy to the client, and
// invalidate cached entries for the affected resource.
func (h *Handler) invalidateAndProxy(ctx *fasthttp.RequestCtx) {
	if h.fastClient == nil {
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
		ctx.SetUserValue(header.XBouineSource, "origin")
		h.applyResponseRewrites(&ctx.Response.Header)
		ctx.Error("upstream error: no fast client configured", fasthttp.StatusBadGateway)
		return
	}
	// Linked to the client trace: the fetch is part of the triggering
	// request.
	fetchCtx, span := tracing.StartOriginSpan(
		tracing.SpanContextFromRequest(ctx),
		ctx.Method(), ctx.Path(), h.poolName, h.routeName,
	)
	defer span.End()

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	// The streaming path hands resp's release to postStreamBody.Close; the
	// deferred release below covers every other exit.
	streamResp := false
	defer func() {
		if !streamResp {
			fasthttp.ReleaseResponse(resp)
		}
	}()

	// Direct raw fetch (api.DirectFetcher): one connection, one Write of the
	// whole request, one head read — the fetch-machinery slice the direct
	// miss/bypass paths removed, for the non-reissuable methods. The
	// materialized response feeds the ordinary branches below unchanged;
	// every decline is pre-fetch, and the fetch owns the response shapes.
	direct := false
	if directPostCapable(h) && postDirectQualifies(ctx) {
		dresp, derr := h.fetchDirectPost(ctx)
		if derr != nil {
			tracing.RecordError(span, derr)
			if directPostOverCap(derr) {
				h.logger.Warn("upstream response exceeded max_response_bytes, aborting",
					"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
					"key", h.buildKey(ctx), "limit", h.maxResponseBytes)
				ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
				ctx.SetUserValue(header.XBouineSource, "origin")
				h.applyResponseRewrites(&ctx.Response.Header)
				ctx.Error("upstream response too large", fasthttp.StatusBadGateway)
				return
			}
			writeUpstreamError(ctx, derr)
			ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
			ctx.SetUserValue(header.XBouineSource, "origin")
			h.applyResponseRewrites(&ctx.Response.Header)
			return
		}
		fasthttp.ReleaseResponse(resp)
		resp = dresp
		direct = true
	}

	if !direct {
		req.Header.SetMethodBytes(ctx.Method())
		req.SetRequestURIBytes(h.originURI(ctx.RequestURI()))
		req.Header.SetHostBytes(ctx.Host())
		copyOutboundHeaders(&req.Header, &ctx.Request.Header)
		// Client-identity headers (request.forwarded, issue #769) on the
		// outbound copy only — see applyForwardedCtx.
		h.applyForwardedCtx(&req.Header, ctx)
		if ctx.Request.Body() != nil {
			body := ctx.Request.Body()
			req.SetBodyRaw(body)
		}
		tracing.InjectFastHTTP(fetchCtx, req)

		// StreamBody lets the common path forward origin bytes as they arrive;
		// buffer-only paths below still recover the body via resp.Body().
		resp.StreamBody = true
		if err := h.doFastFetch(req, resp); err != nil {
			tracing.RecordError(span, err)
			// writeUpstreamError first: ctx.Error resets the response, so the attribution headers go
			// after it — the same order as the sibling 50x branches.
			writeUpstreamError(ctx, err)
			ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
			ctx.SetUserValue(header.XBouineSource, "origin")
			h.applyResponseRewrites(&ctx.Response.Header)
			return
		}
	}

	// Streaming is safe only with a known, within-cap length and no
	// Content-Location (reusablePostResponse is then false at its loc check,
	// so skipping the store path below is correct).
	cl := resp.Header.ContentLength()
	canStream := resp.IsBodyStream() && // the origin client exposed a body stream
		cl > 0 &&
		(h.maxResponseBytes <= 0 || int64(cl) <= h.maxResponseBytes) &&
		len(resp.Header.Peek(header.ContentLocation)) == 0
	if canStream {
		statusCode := resp.StatusCode()
		dst := &ctx.Response.Header
		for k, v := range resp.Header.All() {
			if bytes.Equal(k, []byte(header.XCache)) || bytes.Equal(k, []byte(header.XCacheSourceLegacy)) {
				continue
			}
			dst.AddBytesKV(k, v)
		}
		dst.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
		ctx.SetUserValue(header.XBouineSource, "origin")
		ctx.SetStatusCode(statusCode)
		h.applyResponseRewrites(dst)

		// Hazard: SetBodyStream below arms resp's release for after this
		// handler returns — every resp read must happen before it.
		if statusCode >= 200 && statusCode < 400 {
			getRI := requestInfoFromCtx(ctx)
			getRI.Method = "GET"
			key := BuildKey(getRI, h.policy)
			h.invalidateKeys(ctx, resp, key)
		}

		// Stream the origin body with the origin's fixed-length framing. SetBodyStream
		// sets Content-Length=cl (fixed-length, not chunked) and fasthttp calls Close on
		// the stream after writing it — where postStreamBody releases resp.
		streamResp = true // resp is released in postStreamBody.Close, not the defer above
		ctx.Response.SetBodyStream(&postStreamBody{resp: resp}, cl)
		return
	}

	if h.maxResponseBytes > 0 && int64(len(resp.Body())) > h.maxResponseBytes {
		h.logger.Warn("upstream response exceeded max_response_bytes, aborting",
			"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
			"key", h.buildKey(ctx), "limit", h.maxResponseBytes)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
		ctx.SetUserValue(header.XBouineSource, "origin")
		ctx.Error("upstream response too large", fasthttp.StatusBadGateway)
		return
	}

	dst := &ctx.Response.Header
	for k, v := range resp.Header.All() {
		if bytes.Equal(k, []byte(header.XCache)) || bytes.Equal(k, []byte(header.XCacheSourceLegacy)) {
			continue
		}
		dst.AddBytesKV(k, v)
	}
	dst.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
	ctx.SetUserValue(header.XBouineSource, "origin")
	ctx.SetStatusCode(resp.StatusCode())
	h.applyResponseRewrites(dst)
	_, _ = ctx.Write(resp.Body())

	// Only invalidate on 2xx/3xx success.
	statusCode := resp.StatusCode()
	if statusCode >= 200 && statusCode < 400 {
		h.invalidateAfterProxyFast(ctx, resp)
	}
}

// postStreamBody forwards an origin response body stream to the client and returns the
// origin response to its pool once fasthttp has finished writing the body (fasthttp calls
// Close after the stream is consumed, on both success and error). This mirrors the
// streamMissNoCache response lifetime: the pooled origin response outlives the handler and
// is released at body-complete, not when the handler returns.
type postStreamBody struct {
	resp     *fasthttp.Response
	released bool
}

func (s *postStreamBody) Read(p []byte) (int, error) { return s.resp.BodyStream().Read(p) }

func (s *postStreamBody) Close() error {
	if s.released {
		return nil
	}
	s.released = true
	err := s.resp.CloseBodyStream()
	fasthttp.ReleaseResponse(s.resp)
	return err
}

// invalidateAfterProxyFast handles cache invalidation and optional
// POST-response storage after a successful fasthttp origin fetch.
func (h *Handler) invalidateAfterProxyFast(ctx *fasthttp.RequestCtx, resp *fasthttp.Response) {
	getRI := requestInfoFromCtx(ctx)
	getRI.Method = "GET"
	key := BuildKey(getRI, h.policy)
	h.invalidateKeys(ctx, resp, key)

	// RFC 7231 §9.3.3: a POST response may be stored under the GET key when it carries explicit
	// freshness and its Content-Location names the request URI. RFC 9111 dropped this; bouine
	// keeps it.
	h.maybeStorePostResponseFast(ctx, getRI, key, resp)
}

// invalidateKeys purges the request's GET-equivalent key and every Location/Content-Location-
// derived key (RFC 9111 §4.4), fanning out to peers and reporting each URL to onInvalidated.
func (h *Handler) invalidateKeys(ctx *fasthttp.RequestCtx, resp *fasthttp.Response, key api.Key) {
	h.purgeAndBroadcast(ctx, key)
	if h.onInvalidated != nil {
		h.onInvalidated(absoluteRequestURL(ctx))
	}

	for _, hdr := range []string{header.ContentLocation, header.Location} {
		if loc := string(resp.Header.Peek(hdr)); loc != "" {
			locKey, locURL := h.buildLocationKey(ctx, loc)
			if !locKey.IsZero() {
				h.purgeAndBroadcast(ctx, locKey)
				if h.onInvalidated != nil && locURL != "" {
					reqScheme := "http"
					if ctx.IsTLS() {
						reqScheme = "https"
					}
					if sameHost(locURL, string(ctx.Host()), reqScheme) {
						h.onInvalidated(locURL)
					} else {
						// Cross-host targets purge locally only: not forwarded.
						// the CDN purge would target a different zone.
						h.logger.Debug("cdn propagation skipped for cross-host Location target",
							"upstream_pool", h.logUpstreamPool(), "route", h.routeName)
					}
				}
			}
		}
	}
}

// absoluteRequestURL renders the client-visible request as an absolute URL — the full URI
// preserved: downstream CDNs key by the exact URL they served, not the normalized form.
func absoluteRequestURL(ctx *fasthttp.RequestCtx) string {
	uri := string(ctx.RequestURI())
	if strings.HasPrefix(uri, "http://") || strings.HasPrefix(uri, "https://") {
		// Absolute-form request target (RFC 9110 §3.2.2): already
		// absolute; trust the client's scheme.
		return uri
	}
	scheme := "http"
	if ctx.IsTLS() {
		scheme = "https"
	}
	return scheme + "://" + string(ctx.Host()) + uri
}

// sameHost reports whether rawURL addresses the same origin (host:port) as the request: a
// Location legitimately points at third parties, whose CDN purge targets another zone and only
// produces API errors — not reported. Default ports normalized per scheme; a mismatch only
// downgrades to a skipped notification.
func sameHost(rawURL, requestHost, requestScheme string) bool {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return false
	}
	return normalizeHostPort(u.Host, u.Scheme) == normalizeHostPort(requestHost, requestScheme)
}

// normalizeHostPort lowercases host[:port] and strips the scheme's default port so explicit
// spellings compare equal to the implicit one.
func normalizeHostPort(host, scheme string) string {
	h := strings.ToLower(host)
	switch scheme {
	case "https":
		return strings.TrimSuffix(h, ":443")
	case "http":
		return strings.TrimSuffix(h, ":80")
	}
	return h
}

// purgeAndBroadcast invalidates key locally, then fans out to peers (#753) — regardless of the
// local owned result: in strong mode the owner holds the object while this node may not, and in
// eventual mode every node caches independently. Single-node wiring = the plain local purge.
func (h *Handler) purgeAndBroadcast(ctx *fasthttp.RequestCtx, key api.Key) {
	_, _ = h.Purge(ctx, key)
	if h.purgeBroadcast != nil {
		h.purgeBroadcast(key)
	}
}

// maybeStorePostResponseFast stores a POST response under the GET key when RFC 7231 §9.3.3
// lets a later GET reuse it. RFC 9111 dropped the rule; bouine keeps it.
func (h *Handler) maybeStorePostResponseFast(ctx *fasthttp.RequestCtx, getRI RequestInfo, key api.Key, resp *fasthttp.Response) {
	// A cache-disabled route (ADR-0074) never stores, not even the
	// RFC 7231 §9.3.3 POST-response exception that rides the invalidating path.
	if h.disabled {
		return
	}
	// Responses with client-state headers (Set-Cookie, Set-Login) are
	// per-user and never stored from a POST response.
	if clientStateInFastHTTP(&resp.Header) {
		return
	}
	hdr, ok := h.reusablePostResponse(ctx, getRI, key, resp)
	if !ok {
		return
	}
	body := make([]byte, len(resp.Body()))
	copy(body, resp.Body())
	res := fetchResult{
		StatusCode: resp.StatusCode(),
		Header:     fromHeaderMap(hdr),
		Body:       body,
		bodyOwned:  true,
	}
	now := time.Now()
	obj := h.buildObject(key, getRI, res, hdr, nil, now)
	h.storeObject(ctx, key, obj, getRI, false, 0, res.bodyOwned)
}

// reusablePostResponse returns the response's headers when a POST response may be stored under
// the GET key (RFC 7231 §9.3.3): a 200 passing the store gates, with explicit freshness and
// Content-Location naming the request URI.
func (h *Handler) reusablePostResponse(ctx *fasthttp.RequestCtx, getRI RequestInfo, key api.Key, resp *fasthttp.Response) (header.Map, bool) {
	if string(ctx.Method()) != fasthttp.MethodPost || resp.StatusCode() != fasthttp.StatusOK {
		return header.Map{}, false
	}
	loc := string(resp.Header.Peek(header.ContentLocation))
	if loc == "" {
		return header.Map{}, false
	}
	if locKey, _ := h.buildLocationKey(ctx, loc); locKey != key {
		return header.Map{}, false
	}
	// A request asking that nothing be stored (RFC 9111 §5.2.1.5) gets
	// its wish, as it does on the GET path.
	if ParseCacheControl(getRI.Header.GetAll(header.CacheControl)).NoStore {
		return header.Map{}, false
	}
	resMap := header.FromFastHTTPFetched(&resp.Header)
	parsed := newParsedResponse(resp.StatusCode(), getRI.Header, resMap)
	return resMap, h.skipStoreReason(resMap, len(resp.Body())) == "" &&
		parsed.isCacheable(h.fp.neg) && parsed.explicitlyFresh()
}

func (h *Handler) buildLocationKey(ctx *fasthttp.RequestCtx, loc string) (api.Key, string) {
	baseURL, err := url.Parse(string(ctx.RequestURI()))
	if err != nil {
		// An unparseable request target has no URL to resolve against.
		return api.Key{}, ""
	}
	ref, err := url.Parse(loc)
	if err != nil {
		return api.Key{}, ""
	}
	resolved := baseURL.ResolveReference(ref)
	scheme := resolved.Scheme
	if scheme == "" {
		if ctx.IsTLS() {
			scheme = "https"
		} else {
			scheme = "http"
		}
	}
	host := resolved.Host
	if host == "" {
		host = string(ctx.Host())
	}
	resolvedStr := resolved.String()
	ri := requestInfoFromURL("GET", resolvedStr)
	ri.Host = host
	ri.TLS = scheme == "https"
	abs := resolvedStr
	switch {
	case resolved.Scheme != "":
	case resolved.Host != "":
		abs = scheme + ":" + abs
	default:
		abs = scheme + "://" + host + abs
	}
	return BuildKey(ri, h.policy), abs
}

// ownedBodyStore is the optional store capability used when fetchResult.bodyOwned is set: the
// store takes the body as the stored bytes instead of cloning. Declared in the consumer (the
// cache layer) per the layering rule; HotStore and TieredStore implement it; stores without it
// keep the cloning Put.
type ownedBodyStore interface {
	PutOwned(ctx context.Context, key api.Key, obj *api.Object) error
}

// refreshInPlaceStore is the optional store capability for metadata-only
// refreshes: a 304's freshened object whose body the origin confirmed
// unchanged. The anchor is the object the caller read from the store before
// the revalidation — the refresh lands in place only when the entry is still
// that exact object; safeBody is the fallback Put's body bytes (nil when the
// object's own Body is safe to read). Declared in the consumer per the same
// layering rule as ownedBodyStore.
type refreshInPlaceStore interface {
	PutRefresh(ctx context.Context, key api.Key, obj *api.Object, anchor *api.Object, safeBody []byte) error
}

// storeRefreshObject stores a 304's freshened object — in place when the
// store still holds the anchor entry (no body copy), the ordinary Put
// otherwise. The scheduler bookkeeping mirrors storeObject's.
func (h *Handler) storeRefreshObject(ctx context.Context, key api.Key, refreshed *api.Object, ri RequestInfo, anchor *api.Object, safeBody []byte) {
	// In strong mode only the owner stores: the same gate as storeObject.
	if h.ownerFn != nil {
		if _, isLocal := h.ownerFn(key); !isLocal {
			return
		}
	}
	if rs, ok := h.store.(refreshInPlaceStore); ok {
		_ = rs.PutRefresh(ctx, key, refreshed, anchor, safeBody)
	} else if safeBody == nil {
		_ = h.store.Put(ctx, key, refreshed)
	} else {
		// The fast reval hands the entry object, not an owned copy: its
		// Body may alias slab memory a concurrent eviction already
		// recycled. The fallback stores the safe copy the caller owns.
		_ = h.store.Put(ctx, key, refreshed.CloneForStorage(safeBody))
	}
	h.registerRefresh(key, refreshed, ri, false, 0)
}

// storeObject stores obj under key and, under refresh-before-expiry, registers the key and
// schedules the refresh at TTL - margin — every cacheable store must go through here so
// scheduling is never skipped. isRefresh (background origin) enables the popularity gate: fewer
// than refreshMinHits hits in the previous window (staleHits) → not re-scheduled; foreground
// stores pass false so every object gets one cycle. bodyOwned: the store aliases the exact-size
// cache-owned body via ownedBodyStore; false (caller-reusable buffer, or bytes shared with a
// stored object) keeps the defensive clone — the stored body must be immutable and must never
// point at a region eviction can free while the old entry still serves it.
func (h *Handler) storeObject(ctx context.Context, key api.Key, obj *api.Object, ri RequestInfo, isRefresh bool, staleHits int64, bodyOwned bool) {
	// In strong mode only the owner stores: a non-owner serves the response but does not cache —
	// the object is forwarded via peerPut so subsequent peer-fetches hit. Without this gate every
	// pod caches the same hot keys, the ring is decorative, and peer fetch has 0% hit rate (#509).
	if h.ownerFn != nil {
		if _, isLocal := h.ownerFn(key); !isLocal {
			return
		}
	}
	if ob, ok := h.store.(ownedBodyStore); ok && bodyOwned {
		_ = ob.PutOwned(ctx, key, obj)
	} else {
		_ = h.store.Put(ctx, key, obj)
	}
	h.registerRefresh(key, obj, ri, isRefresh, staleHits)
}

// registerRefresh handles the refresh-before-expiry half of storeObject: policy-gated
// registration and scheduling at TTL - margin, extracted for complexity budget. Gates, in order:
// negative-cached errors never re-fetch (amplifying a struggling origin); reactive-first routes
// register only reactively; popularity-gated refreshes fall back to persist cycles before
// unregistering.
func (h *Handler) registerRefresh(key api.Key, obj *api.Object, ri RequestInfo, isRefresh bool, staleHits int64) {
	if !h.shouldRegisterRefresh(obj, ri) {
		return
	}
	if h.fp.neg.Cacheable(obj.StatusCode) {
		return
	}
	if !isRefresh && h.refreshReactiveFirst {
		return
	}
	if isRefresh && h.refreshMinHits > 0 && !h.shouldRefresh(staleHits, obj) {
		if h.refreshPersistCycles > 0 && h.refreshRegistry.DecrementPersist(key) {
			h.scheduler.Schedule(key, obj.StoredAt.Add(obj.TTL-h.refreshMargin))
			h.refreshMetrics.IncTotal("persist_cycle")
			return
		}
		if h.refreshRegistry != nil {
			h.refreshRegistry.Unregister(key)
		}
		h.refreshMetrics.IncSkips("below_min_hits")
		return
	}
	var varyHeader string
	if obj.Header.Len() > 0 {
		varyHeader = obj.VaryValue
	}
	h.refreshRegistry.Register(key, ri, varyHeader, h.refreshPersistCycles, h.policy)
	h.scheduler.Schedule(key, obj.StoredAt.Add(obj.TTL-h.refreshMargin))
}

// triggerShedRefill schedules a bounded background fetch storing the object WITHOUT serving
// anyone (the caller got its 503): the post-ban re-warm allowance — a shed used to be a lost
// refill, so after a purge ban the miss storm pinned the hit ratio at the shed equilibrium. The
// refill runs on rewarmSem, not the fetchSem it was just shed from — sharing that budget would
// starve the re-warm by the demand it recovers from. Dedup: the same inflight-stream collapse
// as the foreground path; a full pool drops the refill (the next request re-triggers).
func (h *Handler) triggerShedRefill(ri RequestInfo, key api.Key) {
	// Bail out early if the handler is already shutting down.
	select {
	case <-h.done:
		return
	default:
	}
	if h.fastClient == nil {
		return
	}
	select {
	case h.rewarmSem <- struct{}{}:
	default:
		return // allowance full — the next request re-triggers
	}
	// Materialize the request fields now: ri's []byte fields alias the RequestCtx's buffers,
	// reused once the handler returns. ri.Header is owned. HEAD remapped to GET for the same
	// reason as the SWR goroutine: the refill must reproduce the stored GET representation (#752).
	bgReq := RequestInfo{
		Method: remapHeadToGet(ri.GetMethod()),
		URI:    ri.GetURI(),
		Host:   ri.GetHost(),
		Path:   ri.GetPath(),
		Header: ri.Header,
		TLS:    ri.TLS,
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	h.revalWg.Add(1)
	go func() {
		defer func() {
			h.revalWg.Done()
			<-h.rewarmSem
		}()
		defer bgCancel()
		// Cancel the refill if the handler is shutting down so we do not
		// call store.Put on a closed store.
		go func() {
			select {
			case <-h.done:
				bgCancel()
			case <-bgCtx.Done():
			}
		}()
		h.doShedRefill(bgCtx, bgReq, key)
	}()
}

// doShedRefill fetches the object and stores it, serving no one, collapsing behind any
// concurrent fetch for the same key (the shared singleflight group) so a refill landing while a
// foreground miss is queued costs zero extra origin load. Deliberately unslotted: the allowance
// IS this pool. The URI is the client's own request line (path/query, stripped); the dialed
// host is the operator-configured pool target, never a request parameter (suppressed
// go/request-forgery alerts; docs/security/threat-model.md §A10).
func (h *Handler) doShedRefill(ctx context.Context, ri RequestInfo, key api.Key) {
	// Rebuild the origin request from the materialized fields.
	//nolint:gosec // G106/CWE-918: origin target is operator-configured; see above
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod(ri.GetMethod())
	// lgtm[go/request-forgery] — origin target is the configured pool; see docs/security/threat-model.md §A10
	req.SetRequestURI(string(h.originURI([]byte(ri.GetURI()))))
	req.Header.SetHost(ri.GetHost())
	ri.Header.Range(func(k, v string) bool {
		req.Header.Set(k, v)
		return true
	})
	// Normalize AE to the bucket token so the refilled variant matches
	// the key's bucket claim (see rewriteOutboundAE).
	h.rewriteOutboundAE(&req.Header)
	// Client-identity headers (#769) from the captured info — no XFF append on background fetches.
	h.applyForwardedInfo(&req.Header, ri)

	// Deadline-based timeout mirroring doFetchBg's transport deadline. Detached root span —
	// attribute-bearing so slow refills are filterable in Tempo.
	spanCtx, span := tracing.StartOriginSpan(
		ctx, []byte(ri.GetMethod()), []byte(ri.GetPath()), h.poolName, h.routeName,
	)
	defer span.End()
	fetchCtx := spanCtx
	if h.fetchTimeout > 0 {
		var cancel context.CancelFunc
		fetchCtx, cancel = context.WithTimeout(spanCtx, h.fetchTimeout)
		defer cancel()
	}

	// Collapse with concurrent foreground misses for this key: the foreground leader runs the
	// slotted fetch and stores; if it sheds, our leader slot re-runs it here — unslotted, the
	// point of the allowance. Authorized triggers skip the shared flight (collapseDenied,
	// ADR-0052): the refill carries credentials, never shareable in-flight.
	var res fetchResult
	if collapseDenied(ri) {
		res = h.doRefillFetch(fetchCtx, req)
	} else {
		v, _, _ := h.flight.Do(key.SingleFlightKey(0), func() (any, error) {
			return h.doRefillFetch(fetchCtx, req), nil
		})
		res = v.(fetchResult)
	}
	// Detach the header.Map before buildObject mutates it: the flight shares one result, and
	// concurrent SetEntryRaw/Del on a shared Map corrupt the entries/values pairing
	// (index-out-of-range). Same contract as collapsedFetch's ownedClone.
	res.Header = res.Header.ownedClone()
	if res.Err != nil {
		return
	}

	// Cacheability gate before storage, mirroring the buffered streaming
	// path's store gate (no client response is written here).
	resMap := res.Header.ToMap()
	parsed := newParsedResponse(res.StatusCode, ri.Header, resMap)
	if !parsed.isCacheableWithDefault(h.fp.neg, h.fp.defaultTTL) ||
		h.skipStoreReason(resMap, len(res.Body)) != "" {
		return
	}
	obj := h.buildObject(key, ri, res, resMap, nil, time.Now())
	h.storeObject(ctx, key, obj, ri, true, 0, res.bodyOwned)
	h.forwardToOwnerIfRemote(ctx, obj)
}

// doRefillFetch performs one unslotted fetch with doFetchBg's response handling: bounded body
// copy, owned header.Map — safe to share with singleflight callers.
func (h *Handler) doRefillFetch(ctx context.Context, req *fasthttp.Request) (res fetchResult) {
	defer func() {
		if r := recover(); r != nil {
			if err, ok := r.(error); ok && errors.Is(err, ErrAbortHandler) {
				res = fetchResult{Err: ErrAbortHandler}
				return
			}
			panic(r) //nolint:forbidigo // re-panic for real (non-abort) panics
		}
	}()
	resp := fasthttp.AcquireResponse()
	if err := h.fastClient.Do(ctx, req, resp); err != nil {
		fasthttp.ReleaseResponse(resp)
		return fetchResult{Err: fmt.Errorf("origin fetch: %w", err)}
	}
	if h.maxResponseBytes > 0 && int64(len(resp.Body())) > h.maxResponseBytes {
		fasthttp.ReleaseResponse(resp)
		return fetchResult{Err: fmt.Errorf("upstream response exceeds %d bytes", h.maxResponseBytes)}
	}
	hdrMap := header.FromFastHTTPFetched(&resp.Header)
	statusCode := resp.StatusCode()
	// Exact-size copy: the body may be stored in the cache, and the hot
	// tier pins slice slack for the object's lifetime.
	bodyCopy := make([]byte, len(resp.Body()))
	copy(bodyCopy, resp.Body())
	fasthttp.ReleaseResponse(resp)
	return fetchResult{
		StatusCode: statusCode,
		Header:     fromHeaderMap(hdrMap),
		Body:       bodyCopy,
		bodyOwned:  true,
	}
}

// shouldRefresh returns true if the object passes both the hit-count and score popularity
// gates; the caller handles persist-cycle logic.
func (h *Handler) shouldRefresh(staleHits int64, obj *api.Object) bool {
	if staleHits < int64(h.refreshMinHits) {
		return false
	}
	if h.refreshMinScore > 0 && staleHits*obj.BodySize < h.refreshMinScore {
		return false
	}
	return true
}

func (h *Handler) doFetch(ctx *fasthttp.RequestCtx) (res fetchResult) {
	// Fetch via FastClient into a pooled response — no intermediate allocations.
	return h.doFetchFast(ctx)
}

// doFetchFast performs an origin fetch using the fasthttp client.
// The response is captured directly in a pooled *fasthttp.Response.
func (h *Handler) doFetchFast(ctx *fasthttp.RequestCtx) (res fetchResult) {
	defer func() {
		if r := recover(); r != nil {
			if err, ok := r.(error); ok && errors.Is(err, ErrAbortHandler) {
				res = fetchResult{Err: ErrAbortHandler}
				return
			}
			panic(r) //nolint:forbidigo // re-panic for real (non-abort) panics
		}
	}()
	if h.fastClient == nil {
		if h.upstream != nil {
			// Upstream fallback (#598): materialize the response through a scratch
			// RequestCtx, then convert to a fetchResult. Miss-path only; off the hit path.
			return h.fetchViaUpstream(ctx)
		}
		return fetchResult{Err: ErrNoFastClient}
	}
	// Span context stored by the middleware, never the RequestCtx (whose
	// lifetime ends at handler return).
	fetchCtx, span := tracing.StartOriginSpan(
		tracing.SpanContextFromRequest(ctx),
		ctx.Method(), ctx.Path(), h.poolName, h.routeName,
	)
	defer span.End()

	if err := h.acquireFetchSlot(); err != nil {
		return fetchResult{Err: err}
	}
	defer func() { <-h.fetchSem }()

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	resp := fasthttp.AcquireResponse()
	// resp is released inside doFetchFast after the headers are detached into an owned Map and the
	// body copied: the shared result must not alias pooled state.

	// Populate the request from *fasthttp.RequestCtx.
	// Use *Bytes variants to avoid string([]byte) conversions.
	req.Header.SetMethodBytes(ctx.Method())
	req.SetRequestURIBytes(h.originURI(ctx.RequestURI()))
	req.Header.SetHostBytes(ctx.Host())
	copyOutboundHeaders(&req.Header, &ctx.Request.Header)
	// Normalize AE to the bucket token so the stored variant matches
	// the key's bucket claim (see rewriteOutboundAE).
	h.rewriteOutboundAE(&req.Header)
	// Client-identity headers (#769) on the outbound copy only — never the ctx, so the key, the
	// Vary variant key, and the stored RequestInfo stay untouched.
	h.applyForwardedCtx(&req.Header, ctx)
	// Inject W3C TraceContext.
	tracing.InjectFastHTTP(fetchCtx, req)

	fetchStart := time.Now()
	if err := h.doFastFetch(req, resp); err != nil {
		fasthttp.ReleaseResponse(resp)
		tracing.RecordError(span, err)
		return fetchResult{Err: fmt.Errorf("origin fetch: %w", err)}
	}

	if h.maxResponseBytes > 0 && int64(len(resp.Body())) > h.maxResponseBytes {
		fasthttp.ReleaseResponse(resp)
		return fetchResult{Err: fmt.Errorf("upstream response exceeds %d bytes", h.maxResponseBytes)}
	}

	statusCode := resp.StatusCode()
	bodyCopy := make([]byte, len(resp.Body()))
	copy(bodyCopy, resp.Body())

	// Detach into an owned Map and release the pooled response before returning: collapsedFetch
	// shares this result — keeping fastResp alive meant each caller's release re-released the SAME
	// pooled response, corrupting fasthttp's pool (two requests on one response: one parsing
	// origin headers into it while the other iterated All(), panicking "index out of range").
	// Miss-path cost only.
	hdrMap := header.FromFastHTTPFetched(&resp.Header)
	fasthttp.ReleaseResponse(resp)

	return fetchResult{
		StatusCode: statusCode,
		Header:     fromHeaderMap(hdrMap),
		Body:       bodyCopy,
		bodyOwned:  true,
		Delay:      time.Since(fetchStart),
	}
}

// fetchViaUpstream materializes a fetchResult by running the configured Upstream handler
// in-process (#598): a cached-static-route handler is wired with Upstream (staticfile) and no
// FastClient, so when the cache cannot answer (MISS, revalidation, BYPASS, SSE) the upstream IS
// the origin. The request is replayed into a scratch RequestCtx and the response converted.
func (h *Handler) fetchViaUpstream(ctx *fasthttp.RequestCtx) (res fetchResult) {
	defer func() {
		if r := recover(); r != nil {
			if err, ok := r.(error); ok && errors.Is(err, ErrAbortHandler) {
				res = fetchResult{Err: ErrAbortHandler}
				return
			}
			panic(r) //nolint:forbidigo // re-panic for real (non-abort) panics
		}
	}()
	if h.fetchTimeout > 0 {
		deadline := time.NewTimer(h.fetchTimeout)
		defer deadline.Stop()
		done := make(chan struct{}, 1)
		var upstreamCtx *fasthttp.RequestCtx
		var panicVal any
		go func() {
			defer func() {
				if r := recover(); r != nil {
					panicVal = r
				}
				done <- struct{}{}
			}()
			upstreamCtx = &fasthttp.RequestCtx{}
			h.runUpstream(ctx, upstreamCtx)
			done <- struct{}{}
		}()
		select {
		case <-done:
			if panicVal != nil {
				panic(panicVal) //nolint:forbidigo // re-panic: the recover at the top of fetchViaUpstream maps ErrAbortHandler; the same convention as doFetchFast
			}
			defer upstreamCtx.Response.Reset()
			return upstreamFetchResult(upstreamCtx)
		case <-deadline.C:
			return fetchResult{Err: fmt.Errorf("origin fetch: timeout after %s", h.fetchTimeout)}
		}
	}
	upstreamCtx := &fasthttp.RequestCtx{}
	defer upstreamCtx.Response.Reset()
	h.runUpstream(ctx, upstreamCtx)
	return upstreamFetchResult(upstreamCtx)
}

// runUpstream replays the client request into a scratch RequestCtx and invokes the upstream
// handler. Replayed via fasthttp's Request.Copy (the scratch outlives the client's conn-owned
// buffer on streaming paths). No dialing: the scratch feeds the wired in-process handler only
// — the same data flow the FastClient paths carry (suppressed go/request-forgery alerts;
// docs/security/threat-model.md §A10: origin targets are operator-configured, never request-
// derived).
func (h *Handler) runUpstream(ctx *fasthttp.RequestCtx, upstreamCtx *fasthttp.RequestCtx) {
	upstreamCtx.Request.Reset()
	ctx.Request.CopyTo(&upstreamCtx.Request)
	upstreamCtx.Request.SetRequestURIBytes(h.originURI(ctx.Request.URI().RequestURI()))
	h.upstream(upstreamCtx)
}

// upstreamFetchResult converts a scratch RequestCtx into the shared fetchResult shape;
// exact-size body copy — shared with followers and possibly stored, never aliasing the scratch.
func upstreamFetchResult(ctx *fasthttp.RequestCtx) fetchResult {
	hdrMap := header.FromFastHTTPFetched(&ctx.Response.Header)
	statusCode := ctx.Response.StatusCode()
	bodyCopy := make([]byte, len(ctx.Response.Body()))
	copy(bodyCopy, ctx.Response.Body())
	return fetchResult{
		StatusCode: statusCode,
		Header:     fromHeaderMap(hdrMap),
		Body:       bodyCopy,
		bodyOwned:  true,
	}
}

// fetchViaUpstreamRequest is the request-shaped variant: the caller already built a complete
// upstream-bound request, replayed verbatim into a scratch RequestCtx. No dialing — the same
// data flow as the FastClient paths (suppressed alerts; threat-model §A10: operator-
// configured targets, never request-derived).
func (h *Handler) fetchViaUpstreamRequest(req *fasthttp.Request) (res fetchResult) {
	defer func() {
		if r := recover(); r != nil {
			if err, ok := r.(error); ok && errors.Is(err, ErrAbortHandler) {
				res = fetchResult{Err: ErrAbortHandler}
				return
			}
			panic(r) //nolint:forbidigo // re-panic for real (non-abort) panics
		}
	}()
	upstreamCtx := &fasthttp.RequestCtx{}
	defer upstreamCtx.Response.Reset()
	req.CopyTo(&upstreamCtx.Request)
	if h.fetchTimeout > 0 {
		deadline := time.NewTimer(h.fetchTimeout)
		defer deadline.Stop()
		done := make(chan struct{}, 1)
		var panicVal any
		go func() {
			defer func() {
				if r := recover(); r != nil {
					panicVal = r
				}
				done <- struct{}{}
			}()
			h.upstream(upstreamCtx)
			done <- struct{}{}
		}()
		select {
		case <-done:
			if panicVal != nil {
				panic(panicVal) //nolint:forbidigo // re-panic: the recover at the top of fetchViaUpstreamRequest maps ErrAbortHandler; the same convention as doFetchFast
			}
			return upstreamFetchResult(upstreamCtx)
		case <-deadline.C:
			return fetchResult{Err: fmt.Errorf("origin fetch: timeout after %s", h.fetchTimeout)}
		}
	}
	h.upstream(upstreamCtx)
	return upstreamFetchResult(upstreamCtx)
}

// skipStoreReason reports why a cacheable fill must not be stored, or "": client-state
// headers under the default gate, then the admission size cap. The pair was repeated at every
// fill gate; the string is also the refresh path's skip metric label.
func (h *Handler) skipStoreReason(resMap header.Map, bodyLen int) string {
	if !h.allowSetCookie && clientStateInMap(resMap) {
		return "set_cookie"
	}
	if h.maxObjectSize > 0 && int64(bodyLen) > h.maxObjectSize {
		return "too_large"
	}
	return ""
}

// buildObject assembles the stored api.Object. Route knobs never vary per call: the freshness
// ladder lives on h.fp (fillPolicy), the identity stamps on the Handler — keeping both off the
// parameter list removes the adjacent time.Duration run whose transposition compiled and
// silently served wrong grace windows.
func (h *Handler) buildObject(key api.Key, ri RequestInfo, res fetchResult, resMap header.Map, presetTTL *time.Duration, now time.Time) *api.Object {
	// Parse Cache-Control (merge multiple headers first); CDN-Cache-Control overrides for
	// shared caches (RFC 9213). ToMap() cached — it was called 5x, each allocating a new Map.
	ccHeader := resMap.GetAll(header.CacheControl)
	var respCC Directives
	if cdnCC, hasCDN := cdnCacheControl(resMap); hasCDN {
		respCC = cdnCC
		// Store CDN-Cache-Control string as the object's pre-parsed CC so
		// Evaluate reads the CDN directives on every hit path.
		ccHeader = resMap.GetAll(header.CDNCacheControl)
	} else {
		respCC = ParseCacheControl(ccHeader)
	}
	// RFC 9111 §4.2.3: corrected_initial_age = max(apparent_age, Age + response_delay) — a slow
	// origin's response is already aged on arrival; apparent age from Date guards clock skew.
	dateStr := resMap.Get(header.Date)
	hasDate := dateStr != ""
	originAge := correctedInitialAge(parseOriginAge(resMap), res.Delay, dateStr, now)
	// computeTTL consolidates heuristic, fallback, negative, jitter, and Age subtraction. presetTTL
	// (non-nil) is the caller-computed final TTL: the ADR-0063 sync fill cap must advertise the
	// exact stored clock, and the streaming paths flush the head before the store runs. Nil =
	// compute here.
	var ttl time.Duration
	if presetTTL != nil {
		ttl = *presetTTL
	} else {
		ttl = h.fp.fillFinalTTL(resMap, res.StatusCode, respCC, originAge, now)
	}

	// res.Body is already an independently-owned copy: all production callers copy from the pooled
	// buffer before calling — using it directly avoids a redundant make+copy per miss.
	obj := &api.Object{
		Key:          key,
		StatusCode:   res.StatusCode,
		Header:       resMap,
		Body:         res.Body,
		BodySize:     int64(len(res.Body)),
		StoredAt:     now,
		TTL:          ttl,
		ETag:         resMap.Get(header.ETag),
		CacheControl: ccHeader,  // Lead 1: pre-stored, avoids re-parsing on every hit
		OriginAge:    originAge, // Lead 3: pre-stored, avoids re-parsing on the read path
		HasDate:      hasDate,
		// effectiveVary, not joinedVary/Get: Vary lines combine (RFC 9110 §5.2) and include_headers
		// union in. Computed once so VaryValue and VaryKey see the identical value — skew between
		// them breaks the peer variant gates.
		VaryValue:          effectiveVary(resMap, h.policy),
		RespNoCache:        respCC.NoCache,
		RespMustRevalidate: respCC.MustRevalidate || respCC.ProxyRevalidate,
		// P1b grace stamp (ADR-0051): the object carries the route's stayin_alive intent so
		// storage can gate reaping on origin-pool health without route knowledge. Two field writes
		// on the miss path; zero hit-path cost.
		KeepGrace: h.stayinAlive,
		Pool:      h.poolName,
	}
	// Stamp internal headers for ban matching (stripped before serving). SetEntryRaw skips
	// interning: paths/hosts are unique per object — the intern never hits, allocates per attempt,
	// and serializes all miss goroutines on the global intern mutex. The strings are freshly
	// materialized and only read after storage.
	obj.Header.SetEntryRaw(header.XBouinePath, ri.GetPath())
	obj.Header.SetEntryRaw(header.XBouineHost, ri.GetHost())
	if res.StatusCode == fasthttp.StatusPartialContent {
		obj.Header.SetEntryRaw(header.XBouineRange, ri.Header.Get(header.Range))
	}
	// Client-state headers are always stripped from cached objects: joined Set-Cookie values are
	// non-conformant (RFC 9110 §5.2) and serving another client's session state is a security
	// risk. AllowSetCookie gates whether such responses are cached at all (ADR-0012, ADR-0067);
	// it never preserves them in the cache.
	obj.Header.Del(header.SetCookie)
	obj.Header.Del(header.SetLogin)
	// Ensure Content-Length so hits don't fall back to chunked: Go's client strips
	// Transfer-Encoding, leaving no length — computed from the body at store time (Varnish-style).
	if obj.Header.Get(header.ContentLength) == "" && obj.BodySize > 0 &&
		obj.StatusCode != fasthttp.StatusNotModified {
		var clBuf [16]byte
		clStr := strconv.AppendInt(clBuf[:0], obj.BodySize, 10)
		obj.Header.Set(header.ContentLength, string(clStr))
	}
	// Precedence (ADR-0083): the route override bounds the window regardless of the origin;
	// without it the origin's swr wins and defaultSWR is only a floor. Content responses only —
	// errors keep the origin directives and the negative ladder (ADR-0059).
	if swr := h.fp.swrOverrideFor(obj.StatusCode); swr > 0 {
		obj.StaleWhileRevalidate = swr
	} else if respCC.StaleWhileRevalidSet {
		obj.StaleWhileRevalidate = respCC.StaleWhileRevalid
	} else if h.fp.defaultSWR > 0 {
		obj.StaleWhileRevalidate = h.fp.defaultSWR
	}
	if respCC.StaleIfErrorSet {
		obj.StaleIfError = respCC.StaleIfError
	} else if h.fp.defaultSIE > 0 {
		obj.StaleIfError = h.fp.defaultSIE
	}
	if lm := obj.Header.Get(header.LastModified); lm != "" {
		if t, err := time.Parse(httpTimeFormat, lm); err == nil {
			obj.LastModified = t
		}
	}
	obj.VaryKey = BuildVaryKey(obj.VaryValue, ri.Header, h.policy)

	obj.SurrogateKeys = parseSurrogateKeys(resMap)

	// Pre-compute whether strip functions are needed on the hit path: most objects have neither
	// Connection headers nor no-cache fields, so the hit path skips those calls entirely.
	obj.HasConnectionList = obj.Header.Get(header.Connection) != ""
	obj.HasNoCacheFields = respCC.NoCacheFields != ""

	// SerializedHead is lazily computed on the first fast-path hit (getOrComputeSerializedHead):
	// avoids ~512 B per object never served via the fast path.

	return obj
}

// serializeHead pre-renders the static header block ("Key: Value\r\n" pairs, no status line
// or trailing \r\n) at fill time, for the H1 fast path's net.Buffers writes. Excludes dynamic
// headers, internal headers, no-cache fields (RFC 9111 §5.2.2.4), Connection-listed fields
// (RFC 9110 §7.6.1 — must match the slow path's stripConnectionListedHeaders), and — under sync
// (ADR-0063 I3) — the origin's CDC-family lines (the synthesized cap is authoritative).
func serializeHead(obj *api.Object, skipCDC bool) []byte {
	noCacheFields := parseNoCacheFieldNames(obj.CacheControl)
	var connListed map[string]bool
	if obj.HasConnectionList {
		connListed = parseConnectionListedHeaders(obj)
	}
	buf := make([]byte, 0, 512)
	n := obj.Header.Len()
	for i := 0; i < n; i++ {
		key, value := obj.Header.At(i)
		if skipStaticHeader(key, noCacheFields, connListed, skipCDC) {
			continue
		}
		buf = append(buf, key...)
		buf = append(buf, ": "...)
		buf = append(buf, value...)
		buf = append(buf, '\r', '\n')
	}
	return buf
}

// fillPolicy owns the route's freshness knobs applied on every fill — the negative-caching
// table, default/override TTLs, SWR/SIE floors and the SWR override, and TTL jitter. buildObject,
// the ADR-0063 sync fill cap, and the 304-refresh re-application all consume it, so the stored
// clock, advertised cap, and revalidated lifetime can never diverge. The knobs previously rode
// call sites as adjacent time.Duration parameters — a transposed pair compiled and silently
// served wrong grace windows.
type fillPolicy struct {
	neg         *StatusTTL
	defaultTTL  time.Duration // operator fallback when origin sends no freshness
	overrideTTL time.Duration // content statuses: wins over origin freshness (ADR-0059)
	defaultSWR  time.Duration // operator SWR floor, only when the origin sends no swr
	swrOverride time.Duration // wins over the origin's swr (content statuses); no jitter (ADR-0083)
	defaultSIE  time.Duration // operator-level stale-if-error floor
	jitterPct   int
}

// fillFinalTTL computes the fill's final TTL: the computeTTL ladder, then the route override
// for content statuses. Single definition — buildObject and the ADR-0063 sync fill cap both call
// it, so the advertised cap and the stored clock can never diverge.
func (fp *fillPolicy) fillFinalTTL(resMap header.Map, status int, respCC Directives,
	originAge time.Duration, now time.Time) time.Duration {
	ttl := fp.computeTTL(resMap, status, respCC, originAge, now)
	if ov := fp.overrideTTLFor(status); ov > 0 {
		ttl = ov
	}
	return ttl
}

// overrideTTLFor returns the jittered route override for a content status, or 0. The override
// wins over upstream freshness for content responses (status < 400); errors keep the negative
// ladder (ADR-0059). Applied after the ladder so jitter seeds from the override value.
func (fp *fillPolicy) overrideTTLFor(status int) time.Duration {
	if fp.overrideTTL <= 0 || status >= 400 {
		return 0
	}
	return JitterTTL(fp.overrideTTL, fp.jitterPct)
}

// swrOverrideFor returns the route's SWR override for a content status, or 0. Wins over the
// upstream's swr AND defaultSWR for content responses; errors keep the origin directives
// (ADR-0059's split). Deliberately NOT jittered: the window is an operator bound (ADR-0083),
// and jitter would serve past it.
func (fp *fillPolicy) swrOverrideFor(status int) time.Duration {
	if fp.swrOverride <= 0 || status >= 400 {
		return 0
	}
	return fp.swrOverride
}

// computeTTL derives the freshness lifetime. No explicit freshness (max-age/s-maxage/valid
// Expires) → precedence: per-status negative TTL for covered statuses (a 5xx cached for hours
// because the origin echoes Last-Modified is exactly what negative_ttl exists to prevent) >
// heuristic (Last-Modified) > operator default TTL. Jitter and the origin Age adjustment last.
func (fp *fillPolicy) computeTTL(hdr header.Map, status int, respCC Directives,
	originAge time.Duration, now time.Time) time.Duration {
	ttl, explicit := FreshnessLifetimeH(respCC, hdr)
	if !explicit {
		// Per-status negative caching outranks every other implicit source (Cloudflare's
		// "Cache TTL by status code" semantics), but only for the statuses it covers.
		if negTTL := fp.neg.TTL(status); negTTL > 0 {
			ttl = negTTL
		} else {
			ttl = HeuristicTTL(hdr, now)
			if ttl == 0 && fp.defaultTTL > 0 {
				ttl = fp.defaultTTL
			}
		}
	}
	ttl = JitterTTL(ttl, fp.jitterPct)
	ttl -= originAge
	if ttl < 0 {
		ttl = 0
	}
	return ttl
}

// parseSurrogateKeys extracts surrogate/cache-tag keys from standard and dialect headers
// (Fastly Surrogate-Key, Cloudflare Cache-Tag, Varnish X-Cache-Tags): first non-empty header
// wins; whitespace/comma-separated tokens, deduplicated.
func parseSurrogateKeys(h header.Map) []string {
	for _, hdr := range header.SurrogateKeyHeaders {
		v := h.Get(hdr)
		if v == "" {
			continue
		}
		// Stack dedup instead of a map: operators tag 0-5 keys; >16 is extremely rare.
		// Overflow stops dedup but returns all tags (possible duplicates).
		var seen [16]string
		var n int
		var keys []string
		for _, tag := range strings.Fields(strings.ReplaceAll(v, ",", " ")) {
			tag = strings.TrimSpace(tag)
			if tag == "" {
				continue
			}
			if n < len(seen) {
				if slices.Contains(seen[:n], tag) {
					continue
				}
				seen[n] = tag
				n++
			}
			keys = append(keys, tag)
		}
		return keys
	}
	return nil
}

// staleFallbackAllowed reports whether a stale object may be served when the upstream 5xx's or
// errors: false for must/proxy-revalidate, no-cache, or s-maxage — all require successful
// revalidation.
func staleFallbackAllowed(obj *api.Object) bool {
	// Empty Cache-Control parses to the zero Directives (all false), so a
	// response with no directives is allowed — no special case needed.
	cc := objDirectives(obj)
	return !cc.MustRevalidate && !cc.ProxyRevalidate && !cc.NoCache && !cc.SMaxAgeSet
}

// isInvalidating returns true for unsafe methods that should trigger
// cache invalidation (RFC 9111 §4.4). GET, HEAD, and OPTIONS are safe.
func isInvalidating(method string) bool {
	return method != "GET" &&
		method != "HEAD" &&
		method != "OPTIONS"
}

// isInvalidatingBytes is the zero-allocation variant of isInvalidating,
// accepting the raw []byte from fasthttp's ctx.Method() directly.
func isInvalidatingBytes(method []byte) bool {
	return !bytes.Equal(method, []byte("GET")) &&
		!bytes.Equal(method, []byte("HEAD")) &&
		!bytes.Equal(method, []byte("OPTIONS"))
}

// rewriteHook returns the response-rewrite applier when the route configures any response
// rewrite directive; used by package-level writers (write304Fast) with no handler reference.
func (h *Handler) rewriteHook() func(*fasthttp.ResponseHeader) {
	if h.respHeaderRemove == nil && h.respHeaderSet == nil {
		return nil
	}
	return h.applyResponseRewrites
}

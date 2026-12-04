package cache

import (
	"context"
	"errors"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// fastPathHeaderPool pools 4 KB header write buffers for FastPathResponse.
// Buffers that grow beyond 64 KB are discarded to avoid pinning memory.
var fastPathHeaderPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 4096)
		return &buf
	},
}

// fastPathRespPool pools FastPathResponse objects. The Buffers slice is
// rebuilt from the fixed-size BuffersArr on every TryHit, so we don't
// pre-allocate it here.
var fastPathRespPool = sync.Pool{
	New: func() any {
		return &api.FastPathResponse{}
	},
}

// maxFastPathHeaderBytes caps the serialized header block. Responses
// exceeding this fall through to the full handler.
const maxFastPathHeaderBytes = 8 * 1024

// FastPathHandler implements api.FastPathHandler for the cache layer.
// It holds a reference to the storage store and cache config, and attempts
// to serve cache hits without constructing a full RequestInfo.
type FastPathHandler struct {
	store storage.Store
	// owner is the cache.Handler this handler was built from
	// (NewFastPathHandler); nil when store-constructed. Retained so
	// the engine can wire per-route SWR through the owning route
	// handler (see Owner).
	owner *Handler
	// ownerFn and peerFetch mirror the slow-path Handler fields of the
	// same names (handler.go): ownerFn reports the ring owner for a key
	// and whether it is local; peerFetch asks that owner for the object.
	// Nil in single-node and eventual modes — the peer branch then never
	// runs and TryHit behaves exactly as before.
	ownerFn   func(key api.Key) (owner api.PeerInfo, isLocal bool)
	peerFetch func(ctx context.Context, peer api.PeerInfo, key api.Key, varyKey string) (*api.Object, error)
	policy    *KeyPolicy // nil = no query/header policy
	onStale   func(req *api.RawRequest, key api.Key, stale *api.Object)
	// onPeerStale is onStale for STALE objects served by the peer
	// branch (issue #857). Nil leaves them unrefreshed.
	onPeerStale func(req *api.RawRequest, key api.Key, stale *api.Object)
	// uaBypass mirrors the owning Handler's compiled
	// cache.bypass_on_user_agent patterns (issue #771, ADR-0055). When
	// non-nil, TryHit declines matching requests so they fall through
	// to the slow path's ServeRequest, which routes them to
	// handleBypass — no lookup, no storage, no in-flight sharing. Nil
	// (default) keeps the fast path's behavior unchanged: the gate is
	// a single nil read paid on every request, with the header scan
	// only on pattern-configured routes' requests.
	uaBypass   *uaBypass
	cachedDate atomic.Pointer[string]
	poolName   string
	// bypassCookieNames mirrors the owning Handler's
	// cache.bypass_on_cookie_names scanner (issue #768). When the
	// owner lists names, TryHit declines requests carrying one of
	// them; the scan walks the RawRequest's Cookie header lines
	// (kept individually by the h1parser, unlike fasthttp's joined
	// Peek). Empty scanner (no names) costs one bool read.
	bypassCookieNames cookieNameScanner
	// syncCDC mirrors the owning route's downstream_freshness mode
	// (ADR-0063): when true, the fast path appends the synthesized
	// CDN-Cache-Control to the dynamic head and skips the origin's
	// CDC-family lines in the static head. Store-constructed handlers
	// (NewFastPathHandlerFromStore) keep the zero value (passthrough):
	// they share one store across routes, so no single mode applies.
	syncCDC bool
	// bypassOnCookie mirrors the owning Handler's cache.bypass_on_cookie
	// flag (ADR-0054). When true, TryHit declines cookied requests so
	// they fall through to the slow path's ServeRequest, which routes
	// them to handleBypass — no lookup, no storage, no in-flight
	// sharing. False (default) keeps the fast path's behavior
	// unchanged: the flag test is a single bool read paid on every
	// request, with the header scan (req.Header) only on flag-on
	// routes' cookied requests.
	bypassOnCookie bool
	// cachedDateUnix is the unix second the cachedDate string is valid
	// for; a value field placed after the pointer block
	// (fieldalignment).
	cachedDateUnix atomic.Int64
}

// NewFastPathHandler creates a FastPathHandler from a Handler's
// config. The Handler must be fully initialized before calling this.
// The cluster peer wiring (ownerFn/peerFetch) is deliberately NOT
// inherited: the engine decides per deployment whether the fast path
// may issue blocking peer RPCs (experimental.h1_fast_peer_path), and
// applies it explicitly via WithPeerFetch. Inheriting silently would
// put a blocking network call on every h1parser goroutine with no
// flag opt-in (issue #696).
func NewFastPathHandler(h *Handler) *FastPathHandler {
	return &FastPathHandler{
		store:             h.store,
		owner:             h,
		poolName:          h.poolName,
		policy:            h.policy,
		bypassOnCookie:    h.bypassOnCookie,
		bypassCookieNames: h.bypassCookieNames,
		uaBypass:          h.uaBypass,
		syncCDC:           h.syncCDC,
	}
}

// Owner returns the cache.Handler this handler was built from by
// NewFastPathHandler; nil for store-constructed handlers. The engine
// uses it to wire per-route SWR revalidation (WithOnStale) through the
// route's own handler.
func (f *FastPathHandler) Owner() *Handler {
	return f.owner
}

// WithOnStale sets the callback invoked after a fast-path StaleHit is
// served, so the wired Handler can trigger stale-while-revalidate
// background revalidation (RFC 5861 §3). The callback runs on the
// h1parser goroutine: it must not block and must not retain the
// RawRequest (its fields alias the connection's read buffer) without
// copying.
func (f *FastPathHandler) WithOnStale(fn func(req *api.RawRequest, key api.Key, stale *api.Object)) *FastPathHandler {
	f.onStale = fn
	return f
}

// WithOnPeerStale sets the callback invoked after the peer branch
// serves a STALE object fetched from the owner (issue #857). Same
// contract as WithOnStale; kept separate because the local-stale hook
// is owner-gated and this one must not be.
func (f *FastPathHandler) WithOnPeerStale(fn func(req *api.RawRequest, key api.Key, stale *api.Object)) *FastPathHandler {
	f.onPeerStale = fn
	return f
}

// NewFastPathHandlerFromStore creates a FastPathHandler directly from a
// storage.Store. This is used by the engine when the fast path is enabled
// but no specific route handler is available (e.g. multi-route setups
// where the store is shared across routes).
func NewFastPathHandlerFromStore(store storage.Store) *FastPathHandler {
	return &FastPathHandler{
		store: store,
	}
}

// WithPeerFetch wires the cluster owner lookup and peer-fetch closure
// onto a store-constructed FastPathHandler, mirroring the slow path's
// HandlerConfig.OwnerFn/PeerFetch. Both are nil (or fetch is nil) in
// single-node and eventual modes; the peer branch then never runs.
// The closures must be non-blocking-safe for the h1parser goroutine
// contract: they may block on network I/O (misses fall through, the
// parser hands the connection to the slow-path handler), but must not
// retain req without copying.
func (f *FastPathHandler) WithPeerFetch(ownerFn func(key api.Key) (owner api.PeerInfo, isLocal bool), peerFetch func(ctx context.Context, peer api.PeerInfo, key api.Key, varyKey string) (*api.Object, error)) *FastPathHandler {
	f.ownerFn = ownerFn
	f.peerFetch = peerFetch
	return f
}

// TryHit attempts to serve a cache hit from the parsed request. See
// api.FastPathHandler for the full contract.
func (f *FastPathHandler) TryHit(req *api.RawRequest, now time.Time) (*api.FastPathResponse, bool) {
	// Cookie bypass (ADR-0054 presence trigger, issue #768 named
	// trigger): decline before the store Get so a cookied request never
	// reads — or is later served from — the cache on routes that opted
	// in. The h1parser falls through to the slow path, whose
	// ServeRequest runs handleBypass. The named trigger scans the
	// RawRequest's Cookie lines because the h1parser keeps them
	// individually (fasthttp's joined Peek shape lives on the slow
	// path) — a listed cookie on any line must bypass.
	if (f.bypassOnCookie || !f.bypassCookieNames.empty()) &&
		cookieBypassTriggeredRaw(f.bypassOnCookie, f.bypassCookieNames, req) {
		return nil, false
	}
	// User-Agent bypass (issue #771, ADR-0055): decline before the
	// store Get so a matching request never reads — or is later served
	// from — the cache on routes that configured patterns. The
	// h1parser falls through to the slow path, whose ServeRequest runs
	// handleBypass. req.Header scans the already-parsed array, no
	// re-parse, and the match itself is allocation-free.
	if f.uaBypass != nil && f.uaBypass.matchString(req.Header(header.UserAgent)) {
		return nil, false
	}
	return f.tryHit(req, now)
}

// tryHit serves the qualified hit path; TryHit gates on the cookie
// bypass first. Split so the gate stays a one-branch guard on the
// entry function (gocyclo).
func (f *FastPathHandler) tryHit(req *api.RawRequest, now time.Time) (*api.FastPathResponse, bool) {
	reqCC, ok := qualifiesForFastPath(req)
	if !ok {
		return nil, false
	}

	// Use context.Background() directly — store.Get has its own internal
	// timeout mechanisms. Creating a context.WithTimeout per hit allocates
	// a timer + cancelFunc + deadlineCtx on the heap, which defeats the
	// fast-path's zero-allocation goal.
	ctx := context.Background()

	key := buildKeyFromRaw(req, f.policy)
	obj, src, err := f.store.Get(ctx, key)
	if err != nil || obj == nil {
		// Local miss: a strong-cluster node asks the key's owner before
		// falling through to the slow path (peer-fetch again, then
		// origin). The branch never runs without cluster wiring.
		return f.tryPeerFetch(ctx, req, key, now, reqCC)
	}

	lookupKey := key
	if vary := obj.VaryValue; vary != "" {
		vk := VariantKeyFromRaw(key, vary, req, f.policy)
		if vk != key {
			vobj, vsrc, verr := f.store.Get(ctx, vk)
			if verr != nil || vobj == nil {
				return nil, false
			}
			obj = vobj
			src = vsrc
			lookupKey = vk
		}
	}
	// Range requests never reach the fast path, so a stored partial
	// (a 206 kept from a Range request) can never answer this request.
	if isStoredPartial(obj) {
		return nil, false
	}

	disp := evaluate(obj, reqCC, respGateFromObject(obj), now)
	switch disp.Decision {
	case Hit:
		resp := f.serializeResponse(req, obj, src, now, "HIT")
		if resp == nil {
			return nil, false
		}
		return resp, true
	case StaleHit:
		resp := f.serializeResponse(req, obj, src, now, "STALE")
		if resp == nil {
			return nil, false
		}
		// Stale-while-revalidate: the miss-path handler triggers a
		// background refresh after serving a stale object (RFC 5861
		// §3, handler.go triggerBgRevalidate). Without this the fast
		// path would serve stale objects that never refresh.
		if f.onStale != nil && obj.StaleWhileRevalidate > 0 {
			f.onStale(req, lookupKey, obj)
		}
		return resp, true
	default:
		return nil, false
	}
}

// tryPeerFetch serves a local miss by asking the key's cluster owner
// before falling through to the slow path (which would peer-fetch again
// then hit origin). It mirrors handleCacheMiss's owner-first lookup
// (handler.go): consult ownerFn, ask the owner, and re-run the fast-path
// freshness gate on the returned object. The variant-miss case — a
// stored Vary resolver exists but the selected variant is missing —
// never reaches this branch: TryHit returns (nil, false) before it, and
// the slow path peer-fetches with the resolver's VaryKey
// (peerVaryAssertion).
//
// RFC 9111 §4.1 variant gate (issue #630): the response-side check
// (peerGateMatchesVary) catches a peer that answers with another
// variant's body (or the primary-key resolver, whose VaryKey is blank
// by protocol) and falls back to the slow path instead of serving
// cross-variant content. The wire assertion for a plain miss is ""
// (accept-any — no stored resolver to derive one from); the gate below
// is the actual defense, and the peer's resolver-withhold rule
// (peerfetch.go, blank-VaryKey answer) is the second.
//
// Blocking: this call runs on the connection's h1parser goroutine —
// the peerFetch closure may block on network I/O for up to the
// peer-fetch timeout (dial + read). A miss storm therefore blocks one
// goroutine per in-flight miss, the same concurrency the parser
// fallback path gives after a fall-through. Acceptable because a miss
// must hit the network either way; the fallthrough duplicate fetch
// below is the price of keeping TryHit's contract.
//
// The returned response carries Source "peer" so access logs and
// metrics report the same cache_result/source pair as the slow path.
// Peer objects are served but never stored — on a non-owner that would
// make the fleet cache redundant (issue #509).
//
// OnlyIfCached (RFC 9111 §5.2.1.7) is honored before any network I/O:
// a request that forbids network fetches must not pay a peer RPC.
//
//nolint:gocyclo // 16: miss/gate/derive/hit/stale branches mirror TryHit
func (f *FastPathHandler) tryPeerFetch(ctx context.Context, req *api.RawRequest, lookupKey api.Key, now time.Time, reqCC Directives) (*api.FastPathResponse, bool) {
	if f.ownerFn == nil || f.peerFetch == nil || reqCC.OnlyIfCached {
		return nil, false
	}
	owner, isLocal := f.ownerFn(lookupKey)
	if isLocal {
		return nil, false
	}
	// Unstorable-fill memo gate (finding F12): a key whose most recent
	// local fill settled no-store/private within the memo window cannot
	// be served by the owner either — those directives forbid shared
	// storage fleet-wide — so the bare-key ask would 404 every time.
	// Without this gate every request for a remote-owned personalized
	// key pays a wasted peer RPC before its own origin fetch (2/3 of
	// them on a 3-node ring), on the hot keys where it hurts most.
	// Fail-open exactly like the memo's slow-path consumer: if the
	// origin flipped to storable inside the window, this request fills
	// its own once and the window lapses; OwnerMiss keeps the slow path
	// from re-asking. Store-constructed handlers (nil owner) keep the
	// ask — the memo is Handler-owned state.
	if f.owner != nil && f.owner.unstorableMemo.bypass(lookupKey) {
		req.OwnerMiss = true
		return nil, false
	}
	// ADR-0071: on a route whose KeyPolicy alone determines the Vary
	// list (configDerivedVary non-empty), every servable entry is
	// stored under a derived variant key and the primary key only
	// ever holds the metadata-only resolver — so the bare ask below
	// can never return a body. Skip it: the slow path derives the
	// variant key locally and asks the variant's owner directly
	// (handleCacheMiss → serveDerivedPeerVariant), falling back to
	// the bare ask when the derivation proves wrong. No hint is set:
	// the owner was NOT asked, so the slow path must run its own
	// (derived) question.
	if configDerivedVary(f.policy) != "" {
		return nil, false
	}
	peerObj, err := f.peerFetch(ctx, owner, lookupKey, "")
	if err == nil && peerObj != nil && isPeerResolverMetadata(peerObj) {
		// ADR-0068: the owner answered the bare primary-key ask with
		// the metadata-only resolver — the Vary list this node could
		// not compute locally. Not servable here and not a rejection
		// either. Hand the resolver to the slow path
		// (RawRequest.OwnerResolver, transferred by the h1parser under
		// OwnerResolverContextKey) so its two-step variant resolution
		// (handleCacheMiss → serveResolverPeerVariant) runs WITHOUT
		// repeating this identical bare ask — the duplicate-ask the
		// OwnerMiss/OwnerGateReject hints exist to prevent. No boolean
		// hint: the object itself is the hint, and its Key is the
		// identity proof the slow path verifies.
		req.OwnerResolver = peerObj
		return nil, false
	}
	if err != nil || peerObj == nil {
		if err == nil {
			// Definitive owner miss: the owner answered (no error) with no
			// object for the plain key. Flag the request so the slow path
			// skips its duplicate owner lookup + peer RPC and goes straight
			// to origin. Errors keep the slow-path retry.
			req.OwnerMiss = true
		} else if errors.Is(err, api.ErrPeerFetchShed) {
			// Peer fetch shed (concurrency saturation): flag the request so
			// the slow path skips its peer retry, avoiding cascading queue
			// contention and timeout amplification, and goes straight to origin.
			req.OwnerShed = true
		}
		return nil, false
	}
	if !f.peerGateMatchesVary(req, peerObj) {
		// Variant gate rejection: the owner HAS content for the key,
		// just not this variant's. Flag the request so the slow path can
		// skip its retry — for the same rebuilt wire bytes the two
		// paths' gates are byte-identical (parity pinned by
		// TestPeerVaryGateHeaderParity), so on a nil-policy route the
		// identical question is deterministically rejected twice.
		// handleCacheMiss honors the hint only without a KeyPolicy (and
		// with no stored object): a policied route's slow-path gate
		// computes a different VaryKey and may legitimately accept.
		req.OwnerGateReject = true
		return nil, false
	}
	// Peer-fetch responses arrive as fully materialized api.Object
	// encodings (issue #187 codec): restore the transient fields the
	// wire codec does not carry for pre-v6 blobs — decodeObject already
	// backfills v6-restored values and v5 gate flags (ADR-0053), so these
	// fallbacks only run when the decoded object came in without them
	// (legacy build in a mixed-version fleet during a rolling deploy).
	// OriginAge is left to its header-parse fallback in
	// effectiveOriginAge — so evaluate and serializeResponse see the
	// same state they would for a local hit.
	if peerObj.CacheControl == "" {
		peerObj.CacheControl = peerObj.Header.Get(header.CacheControl)
		cc := ParseCacheControl(peerObj.CacheControl)
		peerObj.RespNoCache = cc.NoCache
		peerObj.RespMustRevalidate = cc.MustRevalidate || cc.ProxyRevalidate
	}
	if !peerObj.HasDate {
		peerObj.HasDate = peerObj.Header.Has(header.Date)
	}
	if isStoredPartial(peerObj) {
		return nil, false
	}
	disp := evaluate(peerObj, reqCC, respGateFromObject(peerObj), now)
	switch disp.Decision {
	case Hit:
		resp := f.serializeResponse(req, peerObj, api.SourcePeer, now, "HIT")
		if resp == nil {
			return nil, false
		}
		return resp, true
	case StaleHit:
		resp := f.serializeResponse(req, peerObj, api.SourcePeer, now, "STALE")
		if resp == nil {
			return nil, false
		}
		// The owner never learns that its copy was served stale: refresh
		// it from here (issue #857, slow-path twin in servePeerHit).
		if f.onPeerStale != nil && peerObj.StaleWhileRevalidate > 0 {
			f.onPeerStale(req, peerStaleKey(peerObj, lookupKey), peerObj)
		}
		return resp, true
	default:
		return nil, false
	}
}

// reqHeaderMapFromRaw copies a RawRequest's headers into a header.Map —
// the input format BuildVaryKey (and therefore the wire VaryKey peers
// compute) is defined over. Keys are interned via header.InternKey, the
// canonicalizing path headerFromCtx uses, so a wire-typed "x-region:"
// looks up the same as the slow path's fasthttp-normalized entry. Values
// are right-trimmed of OWS because fasthttp's headerScanner trims both
// ends while parseHeaders only skips leading — without this, a value
// like "US\t" would gate-mismatch the owner's view (parity pinned by
// TestPeerVaryGateHeaderParity).
// Allocates the entries/values slices per call (~120 B, 7 allocs); the
// peer variant gate only builds it on varyAssertionHash's overflow
// fallback (varyAssertSrc reads the RawRequest as this map directly).
func reqHeaderMapFromRaw(req *api.RawRequest) header.Map {
	hm := header.NewMap(req.NHeaders)
	for i := 0; i < req.NHeaders; i++ {
		hm.AppendEntryCanonical(header.InternKey(req.Headers[i].Key),
			strings.TrimRight(req.Headers[i].Value, " \t"))
	}
	hm.SortEntries()
	return hm
}

// peerGateMatchesVary reports whether a peer-fetched object's VaryKey
// matches the variant dimension THIS request selects. Identical
// comparison to servePeerHit (BuildVaryKey over the request headers) —
// a mismatch means the peer answered with another variant's body or
// with the primary-key resolver (blank VaryKey by protocol) — treat as
// a miss.
//
// Note: the production fast path is built per route from that route's
// Handler (NewFastPathHandler), so the gate runs under the route's
// KeyPolicy — the same policy the slow path's gate uses. Only a
// store-constructed handler (tests, deployments wiring
// NewFastPathHandlerFromStore directly) runs with policy nil; on
// routes with key.exclude_headers that gate may mismatch a
// legitimately-stored variant, falls through, and the slow path's
// gate decides. Fail-safe direction: never serves a foreign variant,
// only falls back.
func (f *FastPathHandler) peerGateMatchesVary(req *api.RawRequest, peerObj *api.Object) bool {
	vary := peerObj.VaryValue
	if vary == "" {
		return true
	}
	return varyKeyMatches(vary, varyAssertSrc{r: req}, f.policy, peerObj.VaryKey)
}

// qualifiesForFastPath checks request-level conditions that must be met
// before attempting a cache lookup. This avoids the store.Get call
// entirely for requests that can never be served from cache.
// Returns the parsed request Cache-Control directives so the caller can
// pass them to evaluate without re-parsing.
//
// The h1parser's fused header scan already derived the facts
// (conditional/precondition/TE/CL presence in DisqualifyFastPath,
// Cache-Control raw value, Pragma: no-cache) — this reads them instead
// of re-scanning the header array. Hand-built RawRequests that set
// Headers directly must call req.RecomputeScanFlags() first.
func qualifiesForFastPath(req *api.RawRequest) (Directives, bool) {
	if req.Method != "GET" && req.Method != "HEAD" {
		return Directives{}, false
	}
	if req.ScanFlags&api.DisqualifyFastPath != 0 {
		return Directives{}, false
	}
	// The fast path hashes the raw path; the slow path hashes fasthttp's
	// normalized path. A spelling normalization would change (percent
	// escapes, dot segments, fragments, non-origin forms) must take the
	// slow path so both paths compute the same key — and so the origin
	// (which receives the normalized form via canonicalOriginTarget) and
	// the key can never claim two different identities (issue #847,
	// audit AUD-04). Such spellings can never fast-path-hit anyway: the
	// slow path stores under the normalized key, so this only removes a
	// lookup that was doomed to miss. Zero allocations: one
	// short-circuiting scan.
	if pathNeedsNormalization(req.Path) {
		return Directives{}, false
	}
	var reqCC Directives
	if ccRaw := req.CacheControlRaw; ccRaw != "" {
		reqCC = ParseCacheControl(ccRaw)
		if reqCC.NoCache || reqCC.NoStore {
			return Directives{}, false
		}
	}
	if req.ScanFlags&api.FlagPragmaNoCache != 0 {
		return Directives{}, false
	}
	return reqCC, true
}

// getCachedDate returns the HTTP-formatted Date string for the current
// second, using a lock-free cache to avoid the expensive
// time.Time.AppendFormat call on every FastPath hit. The cache is
// per-FastPathHandler and valid for one second; concurrent goroutines
// may compute the same string simultaneously (benign race — the result
// is deterministic for a given unix second).
func (f *FastPathHandler) getCachedDate(now time.Time) string {
	unix := now.Unix()
	if unix == f.cachedDateUnix.Load() {
		if p := f.cachedDate.Load(); p != nil {
			return *p
		}
	}
	ds := now.UTC().AppendFormat(nil, httpTimeFormat)
	s := string(ds)
	f.cachedDateUnix.Store(unix)
	f.cachedDate.Store(&s)
	return s
}

// serializeResponse builds a FastPathResponse from a cached object.
// The composed head — status line + static headers + dynamic headers
// (Age, X-Cache, Warning, Date) for the current second and this
// cacheResult/close-conn combination — is cached on the object: every
// input is constant within one wall-clock second, so hits inside a
// cached second reuse the exact bytes and skip per-hit header appends
// entirely. The served source rides the XBouineSource UserValue, set by
// the serving layer after TryHit, so it costs no wire bytes here.
//
// When the request asked for Connection: close (RFC 9112 §9.6), the
// composed head ends with "Connection: close" and the response
// carries CloseConn so the writer closes the connection after the
// flush instead of reusing it.
func (f *FastPathHandler) serializeResponse(req *api.RawRequest, obj *api.Object, src api.Source, now time.Time, cacheResult string) *api.FastPathResponse {
	closeConn := req.ConnectionClose
	if head, statusEnd := obj.ComposedHeadFor(now, cacheResult, closeConn); head != nil {
		return responseFromComposedHead(obj, head, statusEnd, req, cacheResult, src, f.poolName, closeConn)
	}

	resp := f.composeResponse(req, obj, src, now, cacheResult, closeConn)
	if resp == nil {
		return nil
	}

	// Cache the composed bytes for the rest of this second. The bytes
	// are copied out of the pooled buffer: the composed head must
	// outlive the pool round-trip (it stays aliased by the object while
	// the pooled buffer is reused for the next miss compose).
	composed := make([]byte, len(resp.HeaderBuf))
	copy(composed, resp.HeaderBuf)
	obj.StoreComposedHead(now, cacheResult, closeConn, resp.StatusEnd, composed)
	return resp
}

// composeResponse serializes the full response head into a pooled
// buffer: status line + static headers (from serializedHead, falling
// back to on-the-fly serialization) + dynamic headers. Returns nil
// when the head exceeds maxFastPathHeaderBytes (the pool buffer is
// already returned then).
func (f *FastPathHandler) composeResponse(req *api.RawRequest, obj *api.Object, src api.Source, now time.Time, cacheResult string, closeConn bool) *api.FastPathResponse {
	bufPtr := fastPathHeaderPool.Get().(*[]byte)
	hbuf := (*bufPtr)[:0]

	hbuf = appendStatusLine(hbuf, obj.StatusCode)

	// Use lazily-computed pre-serialized static headers if available.
	// On the first fast-path hit, getOrComputeSerializedHead computes
	// and caches the header block. Subsequent hits reuse the cached bytes.
	if head := f.getOrComputeSerializedHead(obj); head != nil {
		hbuf = append(hbuf, head...)
	} else {
		// Fallback: serialize headers on-the-fly (serialization failed
		// or headers exceed maxFastPathHeaderBytes).
		hbuf = appendResponseHeaders(hbuf, obj, now, cacheResult, f.getCachedDate(now), closeConn, f.syncCDC)
	}

	dateStr := f.getCachedDate(now)
	hbuf = appendDynamicHeaders(hbuf, obj, now, cacheResult, dateStr, closeConn, f.syncCDC)

	if cap(hbuf) > maxFastPathHeaderBytes {
		*bufPtr = hbuf
		fastPathHeaderPool.Put(bufPtr)
		return nil
	}

	return buildFastPathResponse(hbuf, bufPtr, obj, req, cacheResult, src, f.poolName, closeConn)
}

// getOrComputeSerializedHead returns the lazily-computed serialized
// header block for the object. On the first call, it computes the
// serialized headers via serializeHead and stores them atomically.
// Subsequent calls return the cached bytes. Returns nil if the
// serialized headers exceed maxFastPathHeaderBytes (the fast-path
// falls back to appendResponseHeaders in that case).
func (f *FastPathHandler) getOrComputeSerializedHead(obj *api.Object) []byte {
	if head := obj.LoadSerializedHead(); head != nil {
		return head
	}
	head := serializeHead(obj, f.syncCDC)
	if len(head) > maxFastPathHeaderBytes {
		return nil // too large, don't cache — fall back to per-hit serialization
	}
	obj.StoreSerializedHead(head)
	// Re-load to return the atomically-stored value, not the local.
	// Concurrent callers may have stored a different *[]byte with the
	// same content; returning the stored value ensures consistency.
	return obj.LoadSerializedHead()
}

// appendResponseHeaders serializes the stored object's static headers
// into hbuf, then appends dynamic headers via appendDynamicHeaders.
// Used as a fallback when SerializedHead is not available (warm-tier
// objects loaded from disk without pre-serialization).
func appendResponseHeaders(hbuf []byte, obj *api.Object, now time.Time, cacheResult string, dateStr string, closeConn bool, skipCDC bool) []byte {
	var noCacheFields map[string]bool
	if obj.CacheControl != "" {
		noCacheFields = parseNoCacheFieldNames(obj.CacheControl)
	}
	var connListed map[string]bool
	if obj.HasConnectionList {
		connListed = parseConnectionListedHeaders(obj)
	}
	n := obj.Header.Len()
	for i := 0; i < n; i++ {
		key, value := obj.Header.At(i)
		if skipStaticHeader(key, noCacheFields, connListed, skipCDC) {
			continue
		}
		hbuf = append(hbuf, key...)
		hbuf = append(hbuf, ": "...)
		hbuf = append(hbuf, value...)
		hbuf = append(hbuf, '\r', '\n')
	}

	hbuf = appendDynamicHeaders(hbuf, obj, now, cacheResult, dateStr, closeConn, skipCDC)
	return hbuf
}

// appendDynamicHeaders writes the per-request dynamic headers (Date, Age,
// X-Cache, Warning, Connection) plus the trailing \r\n that terminates
// the HTTP header block. Called after either the pre-serialized static
// headers or the fallback header iteration.
// The Connection trailer reflects the request's own token (RFC 9112 §9.6): "close" when the client requested close, keep-alive otherwise.
// Under downstream_freshness: sync (ADR-0063) the synthesized
// CDN-Cache-Control is appended here — per second, like Age, so the
// composed-head caching stays valid — with zero allocations
// (downstreamcc.go appendServeCDCLine).
// The served source is deliberately not written here: it rides the
// XBouineSource UserValue for the metrics layer instead of the wire.
func appendDynamicHeaders(hbuf []byte, obj *api.Object, now time.Time, cacheResult string, dateStr string, closeConn bool, syncCDC bool) []byte {
	// Date: preserve the origin's Date header (RFC 9110 §6.6.1 — Date
	// represents when the message was originated, not when the cache served
	// it). Only synthesize a Date when the stored object has none. The
	// header-map check is the safety net for objects whose HasDate flag
	// was lost in transit (pre-v6 wire decode, ADR-0053): without it the
	// composed head carried the stored Date AND a synthesized one, and
	// downstream nginx logged "upstream sent duplicate header line" per
	// request. The flag short-circuits the scan in the common case;
	// the fallback runs at most once per composed second, never per hit.
	if !obj.HasDate && !obj.Header.Has(header.Date) {
		hbuf = append(hbuf, header.Date...)
		hbuf = append(hbuf, ": "...)
		hbuf = append(hbuf, dateStr...)
		hbuf = append(hbuf, '\r', '\n')
	}

	age := ComputeAge(obj, now)
	hbuf = append(hbuf, header.Age...)
	hbuf = append(hbuf, ": "...)
	hbuf = strconv.AppendInt(hbuf, int64(age.Seconds()), 10)
	hbuf = append(hbuf, '\r', '\n')

	hbuf = append(hbuf, header.XCache...)
	hbuf = append(hbuf, ": "...)
	hbuf = append(hbuf, cacheResult...)
	hbuf = append(hbuf, '\r', '\n')

	if cacheResult == "STALE" {
		hbuf = append(hbuf, header.Warning...)
		hbuf = append(hbuf, ": 110 - \"Response is Stale\"\r\n"...)
	}

	if syncCDC {
		result := cacheHit
		if cacheResult == "STALE" {
			result = cacheStale
		}
		hbuf = appendServeCDCLine(hbuf, obj, now, result)
	}

	if closeConn {
		hbuf = append(hbuf, "Connection: close\r\n"...)
	} else {
		hbuf = append(hbuf, "Connection: keep-alive\r\n"...)
	}
	hbuf = append(hbuf, '\r', '\n')
	return hbuf
}

// buildFastPathResponse splits hbuf into status line + header block and
// creates the FastPathResponse with net.Buffers for writev. The response
// is obtained from fastPathRespPool with a pre-allocated Buffers slice,
// eliminating per-hit allocations. req is used only for the HEAD body
// elision; it may be nil when the caller handles the body itself (the
// composed-head path).
func buildFastPathResponse(hbuf []byte, bufPtr *[]byte, obj *api.Object, req *api.RawRequest, cacheResult string, src api.Source, poolName string, closeConn bool) *api.FastPathResponse {
	statusEnd := 0
	for statusEnd < len(hbuf)-1 && (hbuf[statusEnd] != '\r' || hbuf[statusEnd+1] != '\n') {
		statusEnd++
	}
	statusEnd += 2

	statusLine := hbuf[:statusEnd]
	headerBlock := hbuf[statusEnd:]

	body := obj.Body
	if req != nil && req.Method == "HEAD" {
		body = nil
	}

	resp := fastPathRespPool.Get().(*api.FastPathResponse)
	resp.HeaderBuf = hbuf
	resp.BufPtr = bufPtr
	resp.StatusCode = obj.StatusCode
	resp.CacheResult = cacheResult
	resp.Source = string(src)
	resp.Pool = poolName
	resp.BytesOut = len(body)
	resp.StatusEnd = statusEnd
	resp.CloseConn = closeConn

	// Rebuild Buffers from the fixed-size backing array. net.Buffers.WriteTo
	// consumes the slice (advancing past the backing array), so we cannot
	// reuse the Buffers slice across hits — we must reset it from buffersArr.
	resp.BuffersArr[0] = statusLine
	resp.BuffersArr[1] = headerBlock
	resp.BuffersArr[2] = body
	resp.Buffers = resp.BuffersArr[:3]
	return resp
}

// responseFromComposedHead builds a response from a cached composed
// head without any per-hit header serialization: the head bytes are
// sliced into status line + header block, the body aliased, and only
// the pooled FastPathResponse wrapper is allocated. No pool header
// buffer is consumed (the composed head owns its bytes).
func responseFromComposedHead(obj *api.Object, head []byte, statusEnd int, req *api.RawRequest, cacheResult string, src api.Source, poolName string, closeConn bool) *api.FastPathResponse {
	body := obj.Body
	if req.Method == "HEAD" {
		body = nil
	}

	resp := fastPathRespPool.Get().(*api.FastPathResponse)
	resp.HeaderBuf = nil
	resp.BufPtr = nil
	resp.StatusCode = obj.StatusCode
	resp.CacheResult = cacheResult
	resp.Source = string(src)
	resp.Pool = poolName
	resp.BytesOut = len(body)
	resp.StatusEnd = statusEnd
	resp.CloseConn = closeConn

	resp.BuffersArr[0] = head[:statusEnd]
	resp.BuffersArr[1] = head[statusEnd:]
	resp.BuffersArr[2] = body
	resp.Buffers = resp.BuffersArr[:3]
	return resp
}

// Release returns a FastPathResponse and its pooled header buffer to their
// sync.Pools. Implements api.FastPathHandler. The caller MUST call Release
// after serveHit has finished writing. After Release, the response is invalid.
func (f *FastPathHandler) Release(resp *api.FastPathResponse) {
	if resp == nil {
		return
	}
	// Return the header buffer using the original pool pointer, avoiding
	// a new *[]byte allocation that would occur with &resp.HeaderBuf[:0].
	if resp.BufPtr != nil {
		if cap(resp.HeaderBuf) <= maxFastPathHeaderBytes {
			*resp.BufPtr = resp.HeaderBuf[:0]
			fastPathHeaderPool.Put(resp.BufPtr)
		}
		// Oversized buffers are discarded (not returned to pool).
		resp.BufPtr = nil
	}
	resp.HeaderBuf = nil
	resp.BuffersArr = [3][]byte{}
	resp.Buffers = nil
	resp.StatusCode = 0
	resp.StatusEnd = 0
	resp.CacheResult = ""
	resp.Source = ""
	resp.Pool = ""
	resp.TrafficClass = ""
	resp.BytesOut = 0
	resp.CloseConn = false
	fastPathRespPool.Put(resp)
}

// appendStatusLine writes the HTTP/1.1 status line into buf.
// Fast paths the most common status codes with pre-formatted constants
// to avoid strconv.AppendInt + statusMessage lookup (~12% of FastPath CPU).
func appendStatusLine(buf []byte, statusCode int) []byte {
	switch statusCode {
	case 200:
		return append(buf, "HTTP/1.1 200 OK\r\n"...)
	case 301:
		return append(buf, "HTTP/1.1 301 Moved Permanently\r\n"...)
	case 302:
		return append(buf, "HTTP/1.1 302 Found\r\n"...)
	case 304:
		return append(buf, "HTTP/1.1 304 Not Modified\r\n"...)
	case 404:
		return append(buf, "HTTP/1.1 404 Not Found\r\n"...)
	case 500:
		return append(buf, "HTTP/1.1 500 Internal Server Error\r\n"...)
	}
	buf = append(buf, "HTTP/1.1 "...)
	buf = strconv.AppendInt(buf, int64(statusCode), 10)
	buf = append(buf, ' ')
	buf = append(buf, statusMessage(statusCode)...)
	buf = append(buf, '\r', '\n')
	return buf
}

// shouldSkipHeader reports whether a header should be excluded from the
// fast-path response. This covers internal bouine headers, hop-by-hop
// headers (RFC 9110 §7.6.1), and no-cache fields from the response
// Cache-Control (RFC 9111 §5.2.2.4).
func shouldSkipHeader(key string, noCacheFields map[string]bool) bool {
	switch key {
	case header.XBouinePath, header.XBouineHost, header.XBouineRoute,
		header.XBouineRange:
		return true
	case header.Connection, header.KeepAlive, header.TransferEncoding,
		header.TE, header.Trailer, header.Upgrade:
		return true
	case header.Age:
		return true
	}
	return noCacheFields[key]
}

// skipStaticHeader reports whether a header should be excluded from the
// pre-serialized static header block (used by both serializeHead and the
// fallback appendResponseHeaders). It combines shouldSkipHeader (internal,
// hop-by-hop, no-cache fields) with dynamic headers that are set
// per-request by appendDynamicHeaders (X-Cache, Warning).
// Date is NOT excluded — the origin's Date header is preserved per
// RFC 9110 §6.6.1; appendDynamicHeaders adds a Date only when the
// stored object has none.
// connListed carries the field names listed in the stored response's
// Connection header (RFC 9110 §7.6.1): a cache must not forward them,
// so they are excluded from the serialized head exactly as the slow
// path's stripConnectionListedHeaders deletes them from its
// fasthttp.ResponseHeader — the two paths must serve identical header
// sets for the same object.
func skipStaticHeader(key string, noCacheFields, connListed map[string]bool, skipCDC bool) bool {
	if shouldSkipHeader(key, noCacheFields) {
		return true
	}
	if connListed[key] {
		return true
	}
	switch key {
	case header.XCache, header.Warning:
		return true
	}
	// Under downstream_freshness: sync (ADR-0063 I3) the origin's
	// RFC 9213-family and Surrogate-Control lines never reach a
	// downstream cache: the synthesized line (appendDynamicHeaders) is
	// authoritative.
	return skipCDC && isCDCFamilyHeader(key)
}

// parseConnectionListedHeaders returns the field names listed in the
// stored response's Connection header (RFC 9110 §7.6.1) as an interned
// set, or nil when the object has no Connection header. The fast path
// consults it when serializing the static header block; the slow path
// deletes the same names from its fasthttp.ResponseHeader
// (stripConnectionListedHeaders). Both must agree or the two paths
// serve different header sets for the same object.
// Only objects with HasConnectionList pay the map — the common case
// returns nil and the hit path stays allocation-free.
func parseConnectionListedHeaders(obj *api.Object) map[string]bool {
	if !obj.HasConnectionList {
		return nil
	}
	conn := obj.Header.Get(header.Connection)
	if conn == "" {
		return nil
	}
	fields := strings.FieldsFunc(conn, func(r rune) bool {
		return r == ',' || r == ' '
	})
	if len(fields) == 0 {
		return nil
	}
	m := make(map[string]bool, len(fields))
	for _, f := range fields {
		if f != "" {
			m[header.InternKey(f)] = true
		}
	}
	return m
}

// parseNoCacheFieldNames extracts the field names from a Cache-Control
// no-cache="..." directive and returns them as a set. Returns nil if
// there are no no-cache fields.
func parseNoCacheFieldNames(ccHeader string) map[string]bool {
	if ccHeader == "" {
		return nil
	}
	cc := ParseCacheControl(ccHeader)
	if cc.NoCacheFields == "" {
		return nil
	}
	fields := strings.FieldsFunc(cc.NoCacheFields, func(r rune) bool {
		return r == ',' || r == ' '
	})
	if len(fields) == 0 {
		return nil
	}
	m := make(map[string]bool, len(fields))
	for _, f := range fields {
		if f != "" {
			m[header.InternKey(f)] = true
		}
	}
	return m
}

// buildKeyFromRaw computes the canonical cache key from a RawRequest.
// It mirrors BuildKey but reads from RawRequest fields instead of
// RawRequest, avoiding the allocation of a full request struct.
//
// Zero-alloc on the hot path: uses a 512-byte stack buffer.
func buildKeyFromRaw(req *api.RawRequest, policy *KeyPolicy) api.Key {
	var buf [512]byte
	n := 0

	// Scheme.
	scheme := req.Scheme
	if scheme == "" {
		scheme = "http"
	}
	n += copyOverflow(buf[:], n, scheme)
	n = appendByte(buf[:], n, '|')

	// Host (canonical), unless the route opts out (include_host: false
	// emits the empty segment — see BuildKey).
	if includeHostKey(policy) {
		n = appendCanonicalHost(buf[:], n, req.Host)
	}
	n = appendByte(buf[:], n, '|')

	// Path (canonical).
	n = appendCanonicalPathString(buf[:], n, req.Path)
	n = appendByte(buf[:], n, '|')

	// Query (canonical sorted, with optional param stripping).
	n = appendCanonicalQueryString(buf[:], n, req.Query, policy)
	n = appendByte(buf[:], n, '|')

	// Method (HEAD→GET).
	method := req.Method
	if method == "HEAD" {
		method = "GET"
	}
	n += copyOverflow(buf[:], n, method)

	if n <= len(buf) {
		return NewKey(buf[:n])
	}

	// Overflow: redo with a heap buffer.
	heap := make([]byte, n)
	n = 0
	n += copyOverflow(heap, n, scheme)
	n = appendByte(heap, n, '|')
	if includeHostKey(policy) {
		n = appendCanonicalHost(heap, n, req.Host)
	}
	n = appendByte(heap, n, '|')
	n = appendCanonicalPathString(heap, n, req.Path)
	n = appendByte(heap, n, '|')
	n = appendCanonicalQueryString(heap, n, req.Query, policy)
	n = appendByte(heap, n, '|')
	n += copyOverflow(heap, n, method)
	return NewKey(heap[:n])
}

// appendCanonicalPathString canonicalizes a path string (collapse
// duplicate slashes, "" → "/"). Mirrors appendCanonicalPath but reads
// from a string instead of *url.URL.
func appendCanonicalPathString(buf []byte, n int, p string) int {
	if p == "" {
		p = "/"
	}
	prev := byte(0)
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '/' && prev == '/' {
			continue
		}
		if n < len(buf) {
			buf[n] = c
		}
		n++
		prev = c
	}
	return n
}

// appendCanonicalQueryString canonicalizes a query string (sorted params,
// optional stripping). Mirrors appendCanonicalQuery but reads from a
// raw query string instead of *url.URL.
func appendCanonicalQueryString(buf []byte, n int, raw string, p *KeyPolicy) int {
	if raw == "" {
		return n
	}

	// No-policy path: identical to existing code, no policy overhead.
	if p == nil {
		return appendCanonicalQueryStringNoPolicy(buf, n, raw)
	}

	var stackPairs [8]kvPair
	var seen stackSeen
	np := 0
	simple := true

	for s := raw; s != ""; {
		var seg string
		if i := strings.IndexByte(s, '&'); i >= 0 {
			seg, s = s[:i], s[i+1:]
		} else {
			seg, s = s, ""
		}
		k, v, _ := strings.Cut(seg, "=")
		if p.shouldStripParam(k, v, &seen) {
			continue
		}
		if strings.IndexByte(k, '%') >= 0 || strings.IndexByte(v, '%') >= 0 {
			simple = false
			break
		}
		if np >= len(stackPairs) {
			simple = false
			break
		}
		p.markSeen(k, &seen)
		stackPairs[np] = kvPair{k, v}
		np++
	}

	if !simple {
		return appendCanonicalQuerySlowString(buf, n, raw, p)
	}

	sortPairs(stackPairs[:np])
	return writeSortedPairs(buf, n, stackPairs[:np])
}

// appendCanonicalQueryStringNoPolicy is the existing fast path with no
// policy checking. Identical to the pre-change code path to ensure
// zero regression for the common case.
func appendCanonicalQueryStringNoPolicy(buf []byte, n int, raw string) int {
	var stackPairs [8]kvPair
	np := 0
	simple := true

	for s := raw; s != ""; {
		var seg string
		if i := strings.IndexByte(s, '&'); i >= 0 {
			seg, s = s[:i], s[i+1:]
		} else {
			seg, s = s, ""
		}
		k, v, _ := strings.Cut(seg, "=")
		if strings.IndexByte(k, '%') >= 0 || strings.IndexByte(v, '%') >= 0 {
			simple = false
			break
		}
		if np >= len(stackPairs) {
			simple = false
			break
		}
		stackPairs[np] = kvPair{k, v}
		np++
	}

	if !simple {
		return appendCanonicalQuerySlowStringNoPolicy(buf, n, raw)
	}

	sortPairs(stackPairs[:np])
	return writeSortedPairs(buf, n, stackPairs[:np])
}

// appendCanonicalQuerySlowStringNoPolicy is the existing slow path with
// no policy checking. Uses url.ParseQuery for percent-decoding to match
// key.go's appendCanonicalQuerySlowNoPolicy canonical encoding.
func appendCanonicalQuerySlowStringNoPolicy(buf []byte, n int, raw string) int {
	params, _ := url.ParseQuery(raw)
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	first := true
	for _, k := range keys {
		vals := params[k]
		sort.Strings(vals)
		for _, v := range vals {
			if !first {
				n = appendByte(buf, n, '&')
			}
			first = false
			n += copyOverflow(buf, n, url.QueryEscape(k))
			n = appendByte(buf, n, '=')
			n += copyOverflow(buf, n, url.QueryEscape(v))
		}
	}
	return n
}

// appendCanonicalQuerySlowString handles complex query strings with policy.
// Uses url.ParseQuery for percent-decoding to match appendCanonicalQuerySlow's
// canonical encoding. Called only with p != nil.
//
//nolint:gocyclo // 23: policy application is inherently branchy
func appendCanonicalQuerySlowString(buf []byte, n int, raw string, p *KeyPolicy) int {
	params, _ := url.ParseQuery(raw)
	keys := make([]string, 0, len(params))
	for k := range params {
		if p.keepParams != nil && !p.keepParams[k] {
			continue
		}
		if p.stripParams != nil && p.stripParams[k] {
			continue
		}
		stripped := false
		for i := range p.stripPrefixes {
			if strings.HasPrefix(k, p.stripPrefixes[i]) {
				stripped = true
				break
			}
		}
		if stripped {
			continue
		}
		if p.stripEmpty && p.keepParams == nil {
			allEmpty := true
			for _, v := range params[k] {
				if v != "" {
					allEmpty = false
					break
				}
			}
			if allEmpty {
				continue
			}
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	first := true
	for _, k := range keys {
		vals := params[k]
		if p.dedup {
			vals = vals[:1]
		} else {
			sort.Strings(vals)
		}
		if p.stripEmpty && p.keepParams == nil {
			filtered := vals[:0]
			for _, v := range vals {
				if v != "" {
					filtered = append(filtered, v)
				}
			}
			vals = filtered
			if len(vals) == 0 {
				continue
			}
		}
		for _, v := range vals {
			if !first {
				n = appendByte(buf, n, '&')
			}
			first = false
			n += copyOverflow(buf, n, url.QueryEscape(k))
			n = appendByte(buf, n, '=')
			n += copyOverflow(buf, n, url.QueryEscape(v))
		}
	}
	return n
}

// evaluateFromRaw and variantKeyFromRaw were the RawRequest mirrors of
// the RFC 9111 state machine and the Vary variant-key computation. Deleted
// (issue #589): the fast-path call sites now use the shared evaluate and
// VariantKeyFromRaw, so the fast path makes the same decisions as the
// header.Map serving path — including the stale-if-error, validator-aware
// no-cache, and heuristic-freshness branches the mirror had drifted to
// lack.

package cache

import (
	"context"
	"errors"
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

// fastPathRespPool pools FastPathResponse objects; the Buffers slice is rebuilt from the
// fixed-size BuffersArr per TryHit, so it is not pre-allocated here.
var fastPathRespPool = sync.Pool{
	New: func() any {
		return &api.FastPathResponse{}
	},
}

// maxFastPathHeaderBytes caps the serialized header block; larger responses take the full handler.
const maxFastPathHeaderBytes = 8 * 1024

// FastPathHandler implements api.FastPathHandler for the cache layer: serves hits without
// constructing a full RequestInfo.
type FastPathHandler struct {
	store storage.Store
	// bodyStore is store when it hands a copied-out body apart from its object (see bodyStore);
	// nil when every object is served as it is.
	bodyStore bodyStore
	// owner: the building Handler (NewFastPathHandler); nil when store-constructed. Lets the
	// engine wire per-route SWR through the owning route handler (Owner).
	owner *Handler
	// ownerFn/peerFetch mirror the slow-path Handler fields: ring owner lookup and peer fetch.
	// Nil in single-node/eventual modes — the peer branch then never runs.
	ownerFn   func(key api.Key) (owner api.PeerInfo, isLocal bool)
	peerFetch func(ctx context.Context, peer api.PeerInfo, key api.Key, varyKey string) (*api.Object, error)
	// near is the owning deployment's experimental peer near-cache
	// (ADR-0088), inherited from the route Handler on construction or
	// wired explicitly via WithNearCache. Nil (default) disables the
	// near branch entirely: every method on *NearCache is nil-safe.
	near    *NearCache
	policy  *KeyPolicy // nil = no query/header policy
	onStale func(req *api.RawRequest, key api.Key, stale *api.Object)
	// onPeerStale: onStale for peer-branch STALE serves (#857). Nil leaves them unrefreshed.
	onPeerStale func(req *api.RawRequest, key api.Key, stale *api.Object)
	// uaBypass mirrors the owner's bypass_on_user_agent patterns (#771, ADR-0055): TryHit declines
	// matches to handleBypass — no lookup, storage, or in-flight sharing. Nil = one bool read.
	uaBypass   *uaBypass
	cachedDate atomic.Pointer[string]
	poolName   string
	// bypassCookieNames mirrors the owner's bypass_on_cookie_names scanner (#768): TryHit declines
	// requests carrying a listed name (RawRequest lines kept individually). Empty = one bool read.
	bypassCookieNames cookieNameScanner
	// syncCDC mirrors the route's downstream_freshness mode (ADR-0063): append the synthesized CDC
	// to the dynamic head, skip origin CDC-family lines. Store-built handlers stay passthrough.
	syncCDC bool
	// bypassOnCookie mirrors the owner's cache.bypass_on_cookie (ADR-0054): TryHit declines cookied
	// requests to handleBypass. False = one bool read; the scan runs only on flag-on routes.
	bypassOnCookie bool
	// cachedDateUnix: the second cachedDate is valid for (after the pointer block: fieldalignment).
	cachedDateUnix atomic.Int64
}

// NewFastPathHandler builds a FastPathHandler from a fully-initialized Handler. The peer wiring
// is deliberately NOT inherited — the engine applies it via WithPeerFetch; inheriting silently
// would put a blocking network call on every h1parser goroutine (#696).
func NewFastPathHandler(h *Handler) *FastPathHandler {
	return &FastPathHandler{
		store:             h.store,
		bodyStore:         bodyStoreOf(h.store),
		owner:             h,
		poolName:          h.poolName,
		policy:            h.policy,
		bypassOnCookie:    h.bypassOnCookie,
		bypassCookieNames: h.bypassCookieNames,
		uaBypass:          h.uaBypass,
		syncCDC:           h.syncCDC,
		near:              h.nearCache,
	}
}

// Owner returns the building Handler (nil when store-constructed); the engine wires per-route
// SWR (WithOnStale) through it.
func (f *FastPathHandler) Owner() *Handler {
	return f.owner
}

// WithOnStale sets the post-StaleHit callback for SWR background revalidation (RFC 5861 §3).
// Runs on the h1parser goroutine: must not block, must not retain the RawRequest (aliases the
// connection read buffer) without copying.
func (f *FastPathHandler) WithOnStale(fn func(req *api.RawRequest, key api.Key, stale *api.Object)) *FastPathHandler {
	f.onStale = fn
	return f
}

// WithOnPeerStale sets the post-STALE callback for peer-branch serves (#857); same contract as
// WithOnStale, separate because the local hook is owner-gated and this must not be.
func (f *FastPathHandler) WithOnPeerStale(fn func(req *api.RawRequest, key api.Key, stale *api.Object)) *FastPathHandler {
	f.onPeerStale = fn
	return f
}

// NewFastPathHandlerFromStore builds directly from a store (no single route handler).
func NewFastPathHandlerFromStore(store storage.Store) *FastPathHandler {
	return &FastPathHandler{
		store:     store,
		bodyStore: bodyStoreOf(store),
	}
}

// bodyStore is implemented by stores that copy some bodies out on Get, because eviction recycles
// the memory those bodies are stored in (a hot store with a slab). Such a store serves the copy
// apart from the object, which stays the same one on every hit.
type bodyStore interface {
	GetWithBody(ctx context.Context, key api.Key) (*api.Object, *[]byte, api.Source, error)
}

// bodyStoreOf returns store as a bodyStore, or nil when it serves every object as it is.
func bodyStoreOf(store storage.Store) bodyStore {
	if bs, ok := store.(bodyStore); ok {
		return bs
	}
	return nil
}

// get fetches key from the store. body is the copy to serve when the store hands it apart from
// obj, whose own Body must then not be read (HotStore.GetWithBody): hand it back with
// storage.ReleaseBody once it is written or dropped. body is nil otherwise.
func (f *FastPathHandler) get(ctx context.Context, key api.Key) (obj *api.Object, body *[]byte, src api.Source) {
	if f.bodyStore != nil {
		obj, body, src, _ := f.bodyStore.GetWithBody(ctx, key)
		return obj, body, src
	}
	obj, src, _ = f.store.Get(ctx, key)
	return obj, nil, src
}

// servedBody returns the body to write for obj: the copy handed apart, or obj.Body.
func servedBody(obj *api.Object, body *[]byte) []byte {
	if body != nil {
		return *body
	}
	return obj.Body
}

// ownedObject returns obj with a body its holder may keep past the hit: a clone over a heap copy
// of the handed-apart body when there is one, obj itself otherwise. The copy the store handed out
// goes back to its pool and is overwritten, so it is never handed to the clone as it is.
func ownedObject(obj *api.Object, body *[]byte) *api.Object {
	if body == nil {
		return obj
	}
	owned := make([]byte, len(*body))
	copy(owned, *body)
	return obj.CloneForReturn(owned)
}

// WithPeerFetch wires ownerFn/peerFetch onto a store-constructed handler (mirrors HandlerConfig).
// Nil in single-node/eventual modes. May block on network I/O (misses fall through), but must not
// retain req without copying.
func (f *FastPathHandler) WithPeerFetch(ownerFn func(key api.Key) (owner api.PeerInfo, isLocal bool), peerFetch func(ctx context.Context, peer api.PeerInfo, key api.Key, varyKey string) (*api.Object, error)) *FastPathHandler {
	f.ownerFn = ownerFn
	f.peerFetch = peerFetch
	return f
}

// WithNearCache wires the experimental peer near-cache (ADR-0088) onto
// a store-constructed handler. Route-constructed handlers inherit the
// owning Handler's near cache at construction. The near branch only
// runs when cluster peer fetch is wired too: near entries exist only
// for keys the node does not own, which is exactly the peer-ask
// population.
func (f *FastPathHandler) WithNearCache(n *NearCache) *FastPathHandler {
	f.near = n
	return f
}

// TryHit attempts a hit from the parsed request (api.FastPathHandler has the full contract).
func (f *FastPathHandler) TryHit(req *api.RawRequest, now time.Time) (*api.FastPathResponse, bool) {
	// Gates before the store Get: cookied requests never read the cache
	// (ADR-0054, #768, #771, ADR-0055).
	gated := (f.bypassOnCookie || !f.bypassCookieNames.empty()) &&
		cookieBypassTriggeredRaw(f.bypassOnCookie, f.bypassCookieNames, req)
	if !gated && f.uaBypass != nil {
		gated = f.uaBypass.matchString(req.Header(header.UserAgent))
	}
	var reqCC Directives
	if req.CacheControlRaw != "" {
		reqCC = ParseCacheControl(req.CacheControlRaw)
	}
	// A gate hit or the request's own no-store is a definite bypass (evaluate's
	// first check on the slow path): the direct path serves it, else the decline
	// runs handleBypass as before.
	if gated || reqCC.NoStore {
		return f.tryBypassDirect(req, reqCC)
	}
	return f.tryHit(req, reqCC, now)
}

// tryHit serves the qualified hit path (TryHit gates the bypasses first; split for gocyclo).
//
//nolint:gocyclo // the hit/stale/revalidate/miss branches mirror tryPeerFetch; each case is a single dispatch
func (f *FastPathHandler) tryHit(req *api.RawRequest, reqCC Directives, now time.Time) (*api.FastPathResponse, bool) {
	if !qualifiesForFastPath(req, reqCC) {
		return nil, false
	}

	// context.Background() directly: a per-hit WithTimeout would allocate a timer + cancelFunc +
	// deadlineCtx, defeating the zero-alloc goal (store.Get has its own timeouts).
	ctx := context.Background()

	key := buildKeyFromRaw(req, f.policy)
	obj, body, src := f.get(ctx, key)
	if obj == nil {
		// A pure single-node miss can be fetched and served on the parser
		// goroutine (the direct-bypass path's fetch twin) before the
		// fall-through; every other shape keeps tryPeerFetch's flow.
		if f.missDirectOwner() && missQualifiesDirect(req, reqCC) {
			return f.tryMissDirect(req, key, now)
		}
		// The HEAD miss's bodyless twin: fetch, serve, never store.
		if f.missDirectOwner() && headMissQualifiesDirect(req, reqCC) {
			return f.tryHeadMissDirect(req, key, now)
		}
		// Local miss: a strong-cluster node asks the owner before falling through.
		return f.tryPeerFetch(ctx, req, key, now, reqCC)
	}

	lookupKey := key
	if vary := obj.VaryValue; vary != "" {
		vk := VariantKeyFromRaw(key, vary, req, f.policy)
		if vk != key {
			vobj, vbody, vsrc := f.get(ctx, vk)
			storage.ReleaseBody(body)
			if vobj == nil {
				// A variant miss fetches on the parser goroutine like
				// a primary miss (the resolver is obj); every other
				// shape keeps the slow path's fetchAndStore.
				if f.missDirectOwner() && missQualifiesDirect(req, reqCC) {
					return f.tryVariantMissDirect(req, key, vk, obj, src, now)
				}
				return nil, false
			}
			obj, body, src = vobj, vbody, vsrc
			lookupKey = vk
		}
	}
	// Range requests never reach the fast path, so a stored partial can never answer here.
	if isStoredPartial(obj) {
		storage.ReleaseBody(body)
		return nil, false
	}

	disp := evaluate(obj, reqCC, respGateFromObject(obj), now)
	switch disp.Decision {
	case Hit:
		resp := f.serializeResponse(req, obj, body, src, now, "HIT")
		if resp == nil {
			storage.ReleaseBody(body)
			return nil, false
		}
		return resp, true
	case StaleHit:
		resp := f.serializeResponse(req, obj, body, src, now, "STALE")
		if resp == nil {
			storage.ReleaseBody(body)
			return nil, false
		}
		// SWR: without this callback the fast path would serve stale objects that never refresh
		// (RFC 5861 §3, handler.go triggerBgRevalidate). The hook may keep the object past this
		// hit, so it gets one that owns its body.
		if f.onStale != nil && obj.StaleWhileRevalidate > 0 {
			f.onStale(req, lookupKey, ownedObject(obj, body))
		}
		return resp, true
	case Revalidate:
		// A stale object with validators revalidates inline on a
		// direct-capable route (the direct miss's fetch twin); every
		// gate decline keeps the slow path's revalidate() and owns
		// the stored body's release.
		return f.tryRevalDirect(req, lookupKey, obj, body, src, now)
	default:
		storage.ReleaseBody(body)
		return nil, false
	}
}

// nearHit serves the fresh local copy of a non-owned key when the request
// may receive it. Fresh-only — Lookup refuses expired entries and
// admission zeroed the grace windows — so a near hit is exactly the
// response the owner would return for this key, served from local
// memory. A non-Hit decision (gate refusal, request directives) reports
// a miss and the caller falls through to the ordinary ask; the near
// entry stays for the next request whose gates do pass.
func (f *FastPathHandler) nearHit(ctx context.Context, req *api.RawRequest, lookupKey api.Key,
	now time.Time, reqCC Directives) (*api.FastPathResponse, bool) {
	if nearObj, fresh := f.near.Lookup(ctx, lookupKey, now); fresh {
		if disp := evaluate(nearObj, reqCC, respGateFromObject(nearObj), now); disp.Decision == Hit {
			resp := f.serializeResponse(req, nearObj, nil, api.SourceNear, now, "HIT")
			if resp != nil {
				f.near.RecordHit()
				return resp, true
			}
		}
	}
	return nil, false
}

// tryPeerFetch serves a local miss by asking the key's owner before falling through, mirroring
// handleCacheMiss's owner-first lookup; the variant-miss case never reaches here. RFC 9111 §4.1
// variant gate (#630): peerGateMatchesVary catches a foreign variant or the blank-VaryKey resolver
// — never cross-variant content; a plain miss asserts "" (accept-any). Runs on the h1parser
// goroutine: peerFetch may block up to the peer-fetch timeout (a miss hits the network either
// way). Source "peer" for log parity; peer objects never stored (fleet redundancy, #509).
// OnlyIfCached (RFC 9111 §5.2.1.7) honored before any network I/O.
//
//nolint:gocyclo // miss/gate/derive/hit/stale branches mirror TryHit, plus the near-cache lookup
func (f *FastPathHandler) tryPeerFetch(ctx context.Context, req *api.RawRequest, lookupKey api.Key, now time.Time, reqCC Directives) (*api.FastPathResponse, bool) {
	if f.ownerFn == nil || f.peerFetch == nil || reqCC.OnlyIfCached {
		return nil, false
	}
	owner, isLocal := f.ownerFn(lookupKey)
	if isLocal {
		return nil, false
	}
	// Unstorable memo (F12): a key whose last fill settled no-store/private cannot be served by the
	// owner either — the bare ask would 404 every time. Fail-open like the slow path; OwnerMiss
	// stops the slow path re-asking. Store-built handlers (nil owner) keep the ask.
	if f.owner != nil && f.owner.unstorableMemo.bypass(lookupKey) {
		req.OwnerMiss = true
		return nil, false
	}
	// ADR-0071: when the KeyPolicy alone determines Vary, the primary key only holds the metadata
	// resolver — the bare ask can never return a body, so skip it (the slow path asks the variant's
	// owner directly; no hint — the owner was NOT asked).
	if configDerivedVary(f.policy) != "" {
		return nil, false
	}
	// Experimental near-cache (ADR-0088): before paying the peer RPC,
	// try the local near copy of a previously peer-fetched object.
	if resp, hit := f.nearHit(ctx, req, lookupKey, now, reqCC); hit {
		return resp, true
	}
	peerObj, err := f.peerFetch(ctx, owner, lookupKey, "")
	if err == nil && peerObj != nil && isPeerResolverMetadata(peerObj) {
		// ADR-0068: the owner answered with the metadata-only resolver — not servable, not a
		// rejection: hand it to the slow path (OwnerResolver) so its two-step resolution runs
		// this identical ask — the object itself is the hint; its Key is the identity proof.
		req.OwnerResolver = peerObj
		return nil, false
	}
	if err != nil || peerObj == nil {
		if err == nil {
			// Definitive owner miss: skip the slow path's duplicate lookup + RPC, go to origin.
			// Errors keep the slow-path retry.
			req.OwnerMiss = true
		} else if errors.Is(err, api.ErrPeerFetchShed) {
			// Peer fetch shed: skip the slow path's peer retry (no queue contention).
			req.OwnerShed = true
		}
		return nil, false
	}
	if !f.peerGateMatchesVary(req, peerObj) {
		// Variant gate rejection: the two paths' gates are byte-identical
		// (TestPeerVaryGateHeaderParity); the hint is honored only without a KeyPolicy —
		req.OwnerGateReject = true
		return nil, false
	}
	// Restore transient fields the wire codec does not carry for pre-v6 blobs (#187 codec; ADR-0053
	// v6 backfill) — legacy-build fallbacks for mixed fleets. OriginAge keeps its header-parse
	// fallback so evaluate sees the same state as a local hit.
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
		// Experimental near-cache (ADR-0088): a fresh owner answer is
		// a candidate for local remembrance — Admit's popularity gate
		// and guards decide. Admit clones; peerObj stays this request's.
		f.near.Admit(ctx, lookupKey, peerObj, now)
		resp := f.serializeResponse(req, peerObj, nil, api.SourcePeer, now, "HIT")
		if resp == nil {
			return nil, false
		}
		return resp, true
	case StaleHit:
		resp := f.serializeResponse(req, peerObj, nil, api.SourcePeer, now, "STALE")
		if resp == nil {
			return nil, false
		}
		// The owner never learns its copy was served stale: refresh from here (#857).
		if f.onPeerStale != nil && peerObj.StaleWhileRevalidate > 0 {
			f.onPeerStale(req, peerStaleKey(peerObj, lookupKey), peerObj)
		}
		return resp, true
	default:
		return nil, false
	}
}

// reqHeaderMapFromRaw copies a RawRequest's headers into the header.Map form BuildVaryKey (the
// wire VaryKey definition) is defined over: keys interned like the slow path, values right-trimmed
// of OWS (fasthttp trims both ends, parseHeaders only leading — without this "US\t" would
// gate-mismatch; TestPeerVaryGateHeaderParity). ~120 B; built only on varyAssertionHash overflow.
func reqHeaderMapFromRaw(req *api.RawRequest) header.Map {
	hm := header.NewMap(req.NHeaders)
	for i := 0; i < req.NHeaders; i++ {
		hm.AppendEntryCanonical(header.InternKey(req.Headers[i].Key),
			strings.TrimRight(req.Headers[i].Value, " \t"))
	}
	hm.SortEntries()
	return hm
}

// peerGateMatchesVary reports whether the peer object's VaryKey matches the variant THIS request
// selects (same comparison as servePeerHit): a mismatch is a foreign variant or the blank-VaryKey
// resolver — treat as a miss. Store-constructed handlers (nil policy) may mismatch a legitimately
// stored variant and fall through — fail-safe: never a foreign variant, only a fallback.
func (f *FastPathHandler) peerGateMatchesVary(req *api.RawRequest, peerObj *api.Object) bool {
	vary := peerObj.VaryValue
	if vary == "" {
		return true
	}
	return varyKeyMatches(vary, varyAssertSrc{r: req}, f.policy, peerObj.VaryKey)
}

// qualifiesForFastPath checks the request-level conditions before any store Get,
// on the pre-parsed reqCC (no-store is a TryHit bypass trigger, never here) and
// the fused-scan flags (hand-built RawRequests must RecomputeScanFlags first).
func qualifiesForFastPath(req *api.RawRequest, reqCC Directives) bool {
	if req.Method != "GET" && req.Method != "HEAD" {
		return false
	}
	if req.ScanFlags&api.DisqualifyFastPath != 0 {
		return false
	}
	// The origin and the key must never claim two identities (#847, AUD-04).
	if pathNeedsNormalization(req.Path) {
		return false
	}
	if reqCC.NoCache || reqCC.NoStore {
		return false
	}
	if req.ScanFlags&api.FlagPragmaNoCache != 0 {
		return false
	}
	return true
}

// getCachedDate returns the per-second HTTP Date, cached lock-free (AppendFormat is expensive);
// concurrent computation of the same second is a benign race — deterministic per unix second.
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

// serializeResponse builds a FastPathResponse: the composed head (status + static + dynamic
// for this second/result/close-conn) is cached on the object — every input is constant within a
// second, so hits reuse the exact bytes. Connection: close (RFC 9112 §9.6) ends the head and
// sets CloseConn. body is the copy to serve when the store handed it apart from obj (see get);
// nil serves obj.Body. A non-nil response owns the copy from then on and Release hands it back; a
// nil response leaves it with the caller.
func (f *FastPathHandler) serializeResponse(req *api.RawRequest, obj *api.Object, body *[]byte, src api.Source, now time.Time, cacheResult string) *api.FastPathResponse {
	closeConn := req.ConnectionClose
	if head, statusEnd := obj.ComposedHeadFor(now, cacheResult, closeConn); head != nil {
		resp := responseFromComposedHead(servedBody(obj, body), obj.StatusCode, head, statusEnd, req, cacheResult, src, f.poolName, closeConn)
		resp.BodyPtr = body
		return resp
	}

	resp := f.composeResponse(req, obj, servedBody(obj, body), src, now, cacheResult, closeConn)
	if resp == nil {
		return nil
	}
	resp.BodyPtr = body

	// Copy out of the pooled buffer: the composed head must outlive the pool round-trip (it stays
	// aliased by the object while the buffer is reused for the next compose).
	composed := make([]byte, len(resp.HeaderBuf))
	copy(composed, resp.HeaderBuf)
	obj.StoreComposedHead(now, cacheResult, closeConn, resp.StatusEnd, composed)
	return resp
}

// composeResponse serializes the full head into a pooled buffer: status line + static
// (serialized or on-the-fly fallback) + dynamic. nil when the head exceeds the cap. body is the
// body to write, nil serving none.
func (f *FastPathHandler) composeResponse(req *api.RawRequest, obj *api.Object, body []byte, src api.Source, now time.Time, cacheResult string, closeConn bool) *api.FastPathResponse {
	bufPtr := fastPathHeaderPool.Get().(*[]byte)
	hbuf := (*bufPtr)[:0]

	hbuf = appendStatusLine(hbuf, obj.StatusCode)

	// Pre-serialized static head when available; first hit computes and caches it.
	if head := f.getOrComputeSerializedHead(obj); head != nil {
		hbuf = append(hbuf, head...)
	} else {
		// Fallback: serialization failed or the head exceeds the cap.
		hbuf = appendResponseHeaders(hbuf, obj, now, cacheResult, f.getCachedDate(now), closeConn, f.syncCDC)
	}

	dateStr := f.getCachedDate(now)
	hbuf = appendDynamicHeaders(hbuf, obj, now, cacheResult, dateStr, closeConn, f.syncCDC)

	if cap(hbuf) > maxFastPathHeaderBytes {
		*bufPtr = hbuf
		fastPathHeaderPool.Put(bufPtr)
		return nil
	}

	return buildFastPathResponse(hbuf, bufPtr, body, obj.StatusCode, req, cacheResult, src, f.poolName, closeConn)
}

// getOrComputeSerializedHead returns the object's lazily-computed static head (first call computes
// and stores atomically); nil when it exceeds the cap — fall back to per-hit serialization.
func (f *FastPathHandler) getOrComputeSerializedHead(obj *api.Object) []byte {
	if head := obj.LoadSerializedHead(); head != nil {
		return head
	}
	head := serializeHead(obj, f.syncCDC)
	if len(head) > maxFastPathHeaderBytes {
		return nil // too large, don't cache — fall back to per-hit serialization
	}
	obj.StoreSerializedHead(head)
	// Re-load: a concurrent store of identical content must be returned consistently.
	return obj.LoadSerializedHead()
}

// appendResponseHeaders serializes static headers then dynamic ones — the fallback when
// SerializedHead is unavailable (warm-tier objects loaded without pre-serialization).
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

// appendDynamicHeaders writes the dynamic headers (Date, Age, X-Cache, Warning, Connection) plus
// the terminating \r\n. Connection reflects the request's own token (RFC 9112 §9.6). Under sync
// (ADR-0063) the synthesized CDN-Cache-Control is appended per second, like Age — keeping the
// composed-head cache valid, zero-alloc. The source rides the XBouineSource UserValue, not wire.
func appendDynamicHeaders(hbuf []byte, obj *api.Object, now time.Time, cacheResult string, dateStr string, closeConn bool, syncCDC bool) []byte {
	// Preserve the origin's Date (RFC 9110 §6.6.1); synthesize only when absent. The map check is
	// the net for a lost HasDate flag (pre-v6 decode, ADR-0053) — without it nginx logged duplicate
	// Date headers. The flag short-circuits; the fallback runs once per composed second at most.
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

// buildFastPathResponse splits hbuf into status line + header block and fills a pooled
// FastPathResponse with net.Buffers for writev — no per-hit allocations. req is only for HEAD
// body elision; nil when the caller handles the body (composed-head path).
func buildFastPathResponse(hbuf []byte, bufPtr *[]byte, body []byte, statusCode int, req *api.RawRequest, cacheResult string, src api.Source, poolName string, closeConn bool) *api.FastPathResponse {
	statusEnd := 0
	for statusEnd < len(hbuf)-1 && (hbuf[statusEnd] != '\r' || hbuf[statusEnd+1] != '\n') {
		statusEnd++
	}
	statusEnd += 2

	statusLine := hbuf[:statusEnd]
	headerBlock := hbuf[statusEnd:]

	if req != nil && req.Method == "HEAD" {
		body = nil
	}

	resp := fastPathRespPool.Get().(*api.FastPathResponse)
	resp.HeaderBuf = hbuf
	resp.BufPtr = bufPtr
	resp.StatusCode = statusCode
	resp.CacheResult = cacheResult
	resp.Source = string(src)
	resp.Pool = poolName
	resp.BytesOut = len(body)
	resp.StatusEnd = statusEnd
	resp.CloseConn = closeConn

	// Rebuild Buffers from the backing array: WriteTo consumes the slice, so it cannot be reused.
	resp.BuffersArr[0] = statusLine
	resp.BuffersArr[1] = headerBlock
	resp.BuffersArr[2] = body
	resp.Buffers = resp.BuffersArr[:3]
	return resp
}

// responseFromComposedHead builds from a cached composed head with no per-hit serialization:
// head sliced, body aliased, only the pooled wrapper allocated; no pool buffer consumed.
func responseFromComposedHead(body []byte, statusCode int, head []byte, statusEnd int, req *api.RawRequest, cacheResult string, src api.Source, poolName string, closeConn bool) *api.FastPathResponse {
	if req.Method == "HEAD" {
		body = nil
	}

	resp := fastPathRespPool.Get().(*api.FastPathResponse)
	resp.HeaderBuf = nil
	resp.BufPtr = nil
	resp.StatusCode = statusCode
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

// Release returns a response, its header buffer and any copied-out body to their pools
// (api.FastPathHandler). MUST be called after serveHit finishes writing; the response is invalid
// afterwards.
func (f *FastPathHandler) Release(resp *api.FastPathResponse) {
	if resp == nil {
		return
	}
	// Return via the original pool pointer, avoiding a new *[]byte allocation.
	if resp.BufPtr != nil {
		if cap(resp.HeaderBuf) <= maxFastPathHeaderBytes {
			*resp.BufPtr = resp.HeaderBuf[:0]
			fastPathHeaderPool.Put(resp.BufPtr)
		}
		// Oversized buffers are discarded (not returned to pool).
		resp.BufPtr = nil
	}
	storage.ReleaseBody(resp.BodyPtr)
	resp.BodyPtr = nil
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

// appendStatusLine writes the status line, fast-pathing the common codes with pre-formatted
// constants (~12% of FastPath CPU was AppendInt + statusMessage).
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

// shouldSkipHeader reports headers excluded from fast-path responses: internal bouine headers,
// hop-by-hop (RFC 9110 §7.6.1), no-cache fields (RFC 9111 §5.2.2.4).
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

// skipStaticHeader excludes a header from the pre-serialized static block: shouldSkipHeader plus
// the per-request dynamic headers (X-Cache, Warning). Date is NOT excluded — the origin's Date is
// preserved (RFC 9110 §6.6.1); dynamic adds one only when absent. connListed (RFC 9110 §7.6.1):
// Connection-listed fields are dropped exactly as the slow path's stripConnectionListedHeaders —
// the two paths must serve identical header sets. Under sync (ADR-0063 I3) CDC-family lines are
// skipped: the synthesized line is authoritative.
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
	// Under sync (ADR-0063 I3) the origin's CDC lines never reach downstream: the synthesized
	// line (appendDynamicHeaders) is authoritative.
	return skipCDC && isCDCFamilyHeader(key)
}

// parseConnectionListedHeaders returns the Connection-listed field names (RFC 9110 §7.6.1) as an
// interned set, nil without a Connection header — the fast path consults it, the slow path deletes
// the same names; both must agree. Only HasConnectionList objects pay the map.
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

// parseNoCacheFieldNames extracts Cache-Control no-cache="..." field names as a set; nil when none.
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

// buildKeyFromRaw computes the canonical key from a RawRequest — buildKey over the same fields;
// the RawRequest is string-native, so no conversion on this hit path.
func buildKeyFromRaw(req *api.RawRequest, policy *KeyPolicy) api.Key {
	return buildKey(schemeOf(req), req.Host, req.Path, req.Query, req.Method, policy)
}

// schemeOf resolves the RawRequest's scheme, defaulting to http.
func schemeOf(req *api.RawRequest) string {
	if v := req.Scheme; v != "" {
		return v
	}
	return "http"
}

// The RawRequest mirrors of evaluate/variantKey were deleted (#589): the fast path uses the shared
// implementations and decides identically to the header.Map path — including SIE, validator
// no-cache, and heuristic-freshness branches the mirror had drifted to lack.

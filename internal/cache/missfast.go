package cache

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"

	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// The direct miss (the direct-bypass path's fetch twin for cold misses): a
// pure single-node GET miss — no stored object, no resolver, no cluster
// machinery, no compression, no sync — is fetched on the parser goroutine
// over the raw pooled client, served through the fast path's pooled writev,
// and, when the response is cacheable, stored exactly as streamMissBuffered
// stores it (same buildObject/storeObject/variant-resolver sequence, same
// unstorable memo, same inflight lifecycle). The flight rule is leader-only:
// the fast path never parks as a follower — an existing flight declines to
// the slow path, which parks and re-enters exactly as today.

// missDirectCapable reports whether the route config keeps a direct miss
// byte-faithful: every excluded feature keeps the slow path unchanged.
func missDirectCapable(h *Handler) bool {
	return h.directFetch != nil &&
		h.fastClient != nil &&
		h.ownerFn == nil &&
		h.peerFetch == nil &&
		h.compression == nil &&
		!h.syncCDC &&
		len(h.stripPrefix) == 0 &&
		h.pathRewrite == nil &&
		h.reqHeaderSet == nil &&
		h.reqHeaderRemove == nil &&
		h.respHeaderSet == nil &&
		h.respHeaderRemove == nil &&
		!h.forwarded.Enabled() &&
		!tracing.Enabled()
}

// missQualifiesDirect gates the request side; the caller has already passed
// qualifiesForFastPath (plain GET/HEAD, no request no-cache/no-store/pragma).
func missQualifiesDirect(req *api.RawRequest, reqCC Directives) bool {
	// Only GET fills: head-led fills collapse in their own flight space and
	// never store a body (the HEAD miss has its own bodyless twin).
	if req.Method != "GET" {
		return false
	}
	// only-if-cached must keep the slow path's 504-only-if-cached surface.
	if reqCC.OnlyIfCached {
		return false
	}
	return req.ScanFlags&api.DisqualifyFastPath == 0
}

// headMissQualifiesDirect gates the direct HEAD miss: same request-side rules
// as the GET miss, HEAD instead. A HEAD never stores (#752), so the direct
// twin fetches and serves bodyless without touching the store or the memo.
func headMissQualifiesDirect(req *api.RawRequest, reqCC Directives) bool {
	if req.Method != "HEAD" {
		return false
	}
	if reqCC.OnlyIfCached {
		return false
	}
	return req.ScanFlags&api.DisqualifyFastPath == 0
}

// missRequestInfoFromRaw builds the direct miss's RequestInfo: every raw
// request header line becomes a Map entry (multi-value lines preserved —
// cacheability and collapse read the same joined values the slow path sees).
// The direct miss is synchronous on the parser goroutine, so no field clones
// here — but anything that RETAINS the RequestInfo beyond the request
// iteration must clone the strings itself (refreshRegistry.Register does):
// the fields alias the h1parser read buffer, which the next keep-alive
// request overwrites.
func missRequestInfoFromRaw(req *api.RawRequest) RequestInfo {
	m := header.NewMap(req.NHeaders)
	for i := 0; i < req.NHeaders; i++ {
		if len(req.Headers[i].Key) == 0 || len(req.Headers[i].Value) == 0 {
			continue
		}
		m.AppendEntry(req.Headers[i].Key, req.Headers[i].Value)
	}
	uri := req.Path
	if req.Query != "" {
		uri += "?" + req.Query
	}
	return RequestInfo{
		Method: req.Method,
		URI:    uri,
		Host:   req.Host,
		Path:   req.Path,
		Header: m,
	}
}

// mapFromRawHead builds a response header.Map from the raw fetch's head
// lines: same entries FromFastHTTP would produce (canonical keys, verbatim
// values, empty values skipped).
func mapFromRawHead(head []byte) header.Map {
	// Pre-count lines so NewMap sizes both backing slices once — a bare
	// Map{} grows entries/values by doubling (several allocs per head).
	n := 1
	for _, c := range head {
		if c == '\n' {
			n++
		}
	}
	m := header.NewMap(n)
	for len(head) > 0 {
		lineEnd := bytes.Index(head, rawLineSep)
		var line []byte
		if lineEnd < 0 {
			line, head = head, nil
		} else {
			line, head = head[:lineEnd], head[lineEnd+2:]
		}
		colon := bytes.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		key := line[:colon]
		val := line[colon+1:]
		for len(val) > 0 && (val[0] == ' ' || val[0] == '\t') {
			val = val[1:]
		}
		val = bytes.TrimRight(val, " \t")
		if len(key) == 0 || len(val) == 0 {
			continue
		}
		// BytesToString aliases the raw head bytes without allocating;
		// AppendEntry interns key and value (unique.Make copies new ones),
		// so the Map never retains the alias — safe and zero-alloc when warm.
		m.AppendEntry(header.BytesToString(key), header.BytesToString(val))
	}
	return m
}

var rawLineSep = []byte("\r\n")

// missDirectOwner reports whether the owning handler both exists and keeps
// a direct miss byte-faithful.
func (f *FastPathHandler) missDirectOwner() bool {
	return f.owner != nil && missDirectCapable(f.owner)
}

// flightPolicy selects the direct fill's flight behavior.
type flightPolicy uint8

const (
	// flightLeaderOnly declines to the slow path when the flight is taken
	// (the slow path parks as the follower) — safe before any fetch is spent.
	flightLeaderOnly flightPolicy = iota
	// flightJoinOrOwn leads the flight when free, else fetches its own
	// uncollapsed — for the refill after a spent RFC 9111 §4.3.1 attempt,
	// where a decline would re-run the attempt through the slow path.
	flightJoinOrOwn
)

// tryMissDirect runs the direct miss for a pure primary-key miss; ok=false
// declines to the slow path's fetchAndStore unchanged.
func (f *FastPathHandler) tryMissDirect(req *api.RawRequest, key api.Key, now time.Time) (*api.FastPathResponse, bool) {
	return f.fetchDirect(req, missRequestInfoFromRaw(req), key, key, nil, now, flightLeaderOnly)
}

// tryVariantMissDirect runs the direct miss for a variant miss: the resolver
// sits at primaryKey, the requested variant (lookupKey) is absent. A
// validator-bearing ADR-0068 resolver first runs the RFC 9111 §4.3.1
// validator-reuse attempt (revalidateResolverMiss's twin); every other shape
// takes the ordinary fill — the flight parks under the lookup key exactly
// like fetchAndStore's, and the fill re-derives the variant store key from
// the primary and re-stores the resolver.
func (f *FastPathHandler) tryVariantMissDirect(req *api.RawRequest, primaryKey, lookupKey api.Key,
	resolver *api.Object, src api.Source, now time.Time) (*api.FastPathResponse, bool) {
	h := f.owner
	ri := missRequestInfoFromRaw(req)
	// Legacy resolvers (pre-ADR-0068 blobs, no PairedKey) keep the slow path:
	// their body was released at the fall-through, and the slow path's
	// ownedObject re-owns it. Client conditionals never reach the fast path,
	// so the §4.3.1 tag union is always the resolver's alone.
	if resolver.ETag != "" && resolver.PairedKey != (api.Key{}) &&
		!collapseDenied(ri) && h.isOwnerOrUnmanaged(lookupKey) {
		return f.tryResolverRevalDirect(req, ri, primaryKey, lookupKey, resolver, src, now)
	}
	return f.fetchDirect(req, ri, primaryKey, lookupKey, resolver, now, flightLeaderOnly)
}

// fetchDirect is the direct-miss core shared by the primary and variant
// misses; ok=false declines to the slow path's fetchAndStore unchanged.
func (f *FastPathHandler) fetchDirect(req *api.RawRequest, ri RequestInfo, primaryKey, lookupKey api.Key,
	obj *api.Object, now time.Time, policy flightPolicy) (*api.FastPathResponse, bool) {
	h := f.owner

	// Flight: leader-only. A personal request (ADR-0052/0054) or a
	// memo-bypassed key fetches without a joinable flight, exactly like
	// fetchAndStore; a variant miss parks the byte-handoff flight under
	// the lookup key (the proven-key rule).
	sfKey, fillFlight := fetchFlightKey(h, primaryKey, lookupKey, obj, ri)
	inflight := newInflightStream()
	shared := false
	if sfKey != (api.Key{}) && (!fillFlight || !h.unstorableMemo.bypass(primaryKey)) {
		if _, loaded := h.inflightStreams.loadOrStore(sfKey, inflight); loaded {
			if policy == flightLeaderOnly {
				return nil, false //nolint:nilerr // the leader owns this fill; the slow path parks as a follower
			}
		} else {
			shared = true
			defer h.inflightStreams.delete(sfKey)
		}
	}

	if err := h.acquireFetchSlot(); err != nil {
		if shared {
			publishInflightErr(inflight, err)
		}
		if errors.Is(err, ErrFetchShed) {
			h.triggerShedRefill(ri, primaryKey)
			return f.composeMissError(fasthttp.StatusServiceUnavailable,
				"origin fetch queue full", api.SourceBouine, true, req.ConnectionClose), true
		}
		return nil, false //nolint:nilerr // unreachable today: acquireFetchSlot only sheds
	}

	deadline := time.Time{}
	if h.fetchTimeout > 0 {
		deadline = time.Now().Add(h.fetchTimeout)
	}
	maxBody := bypassBufferMaxBytes
	if h.maxResponseBytes > 0 && h.maxResponseBytes < int64(maxBody) {
		maxBody = int(h.maxResponseBytes)
	}
	res, err := h.directFetch.DoDirectFetch(api.DirectFetchRequest{
		Head:     h.buildDirectHead(req),
		Host:     req.Host,
		Path:     req.Path,
		Query:    req.Query,
		Method:   req.Method,
		MaxBody:  maxBody,
		Deadline: deadline,
	})
	if err != nil {
		<-h.fetchSem
		return f.missDirectFetchError(req, inflight, shared, err)
	}
	return f.serveMissDirect(h, req, ri, primaryKey, inflight, shared, res, now)
}

// tryHeadMissDirect runs the direct miss for a HEAD: the bodyless twin of
// tryFetchDirect. A HEAD exchange never stores (writeAndMaybeStore's HEAD
// guard, #752) and never arms the unstorable memo, so the fetch is served
// straight through; the flight is fetchAndStore's own — the fill flight on
// include-free routes (fill followers re-enter the pipeline, never receiving
// the leader's bytes), the HEAD-split byte-handoff space on
// declared-dimensions routes.
func (f *FastPathHandler) tryHeadMissDirect(req *api.RawRequest, key api.Key, now time.Time) (*api.FastPathResponse, bool) {
	h := f.owner
	ri := missRequestInfoFromRaw(req)

	sfKey, fillFlight := fetchFlightKey(h, key, key, nil, ri)
	inflight := newInflightStream()
	shared := sfKey != (api.Key{}) && (!fillFlight || !h.unstorableMemo.bypass(key))
	if shared {
		if _, loaded := h.inflightStreams.loadOrStore(sfKey, inflight); loaded {
			return nil, false //nolint:nilerr // the leader owns this fill; the slow path parks as a follower
		}
		defer h.inflightStreams.delete(sfKey)
	}

	if err := h.acquireFetchSlot(); err != nil {
		if shared {
			publishInflightErr(inflight, err)
		}
		if errors.Is(err, ErrFetchShed) {
			h.triggerShedRefill(ri, key)
			return f.composeMissError(fasthttp.StatusServiceUnavailable,
				"origin fetch queue full", api.SourceBouine, true, req.ConnectionClose), true
		}
		return nil, false //nolint:nilerr // unreachable today: acquireFetchSlot only sheds
	}

	deadline := time.Time{}
	if h.fetchTimeout > 0 {
		deadline = time.Now().Add(h.fetchTimeout)
	}
	res, err := h.directFetch.DoDirectFetch(api.DirectFetchRequest{
		Head:     h.buildDirectHead(req),
		Host:     req.Host,
		Path:     req.Path,
		Query:    req.Query,
		Method:   req.Method,
		MaxBody:  bypassBufferMaxBytes,
		Deadline: deadline,
	})
	<-h.fetchSem
	if err != nil {
		return f.missDirectFetchError(req, inflight, shared, err)
	}
	resMap := mapFromRawHead(res.Head)
	if shared {
		fres := fetchResult{
			StatusCode: res.Status,
			Header:     fromHeaderMap(resMap),
			Delay:      res.Delay,
		}
		publishFillVerdict(inflight, fres, fres.Header)
		close(inflight.stored)
	}
	resp := f.composeHeadMissRaw(res, resMap, req, now)
	if resp == nil {
		return nil, false //nolint:nilerr // head over the pool cap: the slow path re-fetches
	}
	return resp, true
}

// tryResolverRevalDirect runs the RFC 9111 §4.3.1 validator-reuse attempt for
// a variant miss, revalidateResolverMiss's ctx-free twin: the fill fetch
// carries the resolver's validators — a client conditional never reaches the
// fast path, so the union is the stored tag alone, exactly the slow path's
// no-client-conditional shape. A 304 that names the resolver's representation
// serves the mirror variant's body as REVALIDATED without re-storing
// (RFC 9111 §4.3.4); a full response fills through the write-through's own
// gates; an ambiguous 304 or an error takes the unconditional fill — the
// slow path's fetchAndStore twin, leading the flight when free.
func (f *FastPathHandler) tryResolverRevalDirect(req *api.RawRequest, ri RequestInfo,
	primaryKey, lookupKey api.Key, resolver *api.Object, src api.Source, now time.Time) (*api.FastPathResponse, bool) {
	h := f.owner
	head := h.buildDirectHead(req)
	head = append(head, header.IfNoneMatch...)
	head = append(head, ": "...)
	head = append(head, quoteETag(resolver.ETag)...)
	head = append(head, '\r', '\n')
	if !resolver.LastModified.IsZero() {
		head = append(head, header.IfModifiedSince...)
		head = append(head, ": "...)
		head = append(head, resolver.LastModified.UTC().Format(httpTimeFormat)...)
		head = append(head, '\r', '\n')
	}
	deadline := time.Time{}
	if h.fetchTimeout > 0 {
		deadline = time.Now().Add(h.fetchTimeout)
	}
	maxBody := bypassBufferMaxBytes
	if h.maxResponseBytes > 0 && h.maxResponseBytes < int64(maxBody) {
		maxBody = int(h.maxResponseBytes)
	}
	// Unslotted, exactly the slow path's doFetchBg: the attempt is bounded by
	// its caller, not the foreground fetch queue.
	res, err := h.directFetch.DoDirectFetch(api.DirectFetchRequest{
		Head:     head,
		Host:     req.Host,
		Path:     req.Path,
		Query:    req.Query,
		Method:   req.Method,
		MaxBody:  maxBody,
		Deadline: deadline,
	})
	if err != nil {
		return f.fetchDirect(req, ri, primaryKey, lookupKey, resolver, now, flightJoinOrOwn)
	}
	if res.Status == fasthttp.StatusNotModified {
		resp, served := f.serveResolver304Direct(req, ri, resolver, res, src, now)
		if served {
			return resp, true
		}
		// An ambiguous 304 proves nothing about the stored body: the
		// unconditional fill (the validators were an optimization, never a
		// requirement).
		return f.fetchDirect(req, ri, primaryKey, lookupKey, resolver, now, flightJoinOrOwn)
	}
	// A full response: the ordinary fill, writeAndMaybeStore's own gates —
	// uncollapsed, no second fetch; stale is nil (the resolver was never
	// usable for this request).
	resMap := mapFromRawHead(res.Head)
	fres := fetchResult{
		StatusCode: res.Status,
		Header:     fromHeaderMap(resMap),
		Body:       res.Body,
		Delay:      res.Delay,
		bodyOwned:  true,
	}
	return f.serveRevalWriteThrough(req, primaryKey, nil, nil, ri, fres, res, now)
}

// serveResolver304Direct serves the 304 answer to the validator-reuse attempt
// (serveResolver304's fast-path shape): the 304 names the resolver's
// representation — or names none, the resolver's tag being the only condition
// sent — so the mirror variant's body serves under the merged metadata as
// REVALIDATED, never re-stored (RFC 9111 §4.3.4: freshening is limited to
// responses that could have been chosen for the request, and the resolver
// could not). served=false when the 304 proves nothing servable (a foreign
// tag, a missing or partial mirror): the caller takes the unconditional fill.
func (f *FastPathHandler) serveResolver304Direct(req *api.RawRequest, ri RequestInfo,
	resolver *api.Object, res *api.DirectFetchResult, src api.Source, now time.Time) (*api.FastPathResponse, bool) {
	h := f.owner
	resMap := mapFromRawHead(res.Head)
	tag304 := resMap.Get(header.ETag)
	if tag304 != "" && tag304 != "*" && !etagMatch(tag304, resolver.ETag) {
		return nil, false //nolint:nilerr // the 304 names another representation: nothing is proven
	}
	mirror, mbody, _ := f.get(context.Background(), resolver.PairedKey)
	if mirror == nil || isStoredPartial(mirror) {
		storage.ReleaseBody(mbody)
		return nil, false //nolint:nilerr // no servable stored body for the proven representation
	}
	refreshed := h.refreshFrom304(resolver, fetchResult{
		StatusCode: res.Status,
		Header:     fromHeaderMap(resMap),
	}, ri, now)
	// Belt: serve what the mirror holds so the head never advertises bytes it
	// cannot back — the same CL restamp the slow path applies. The handed-apart
	// body covers slab-backed mirrors; an owned (heap) body rides the object.
	refreshed.Body = servedBody(mirror, mbody)
	if refreshed.Body != nil {
		var clBuf [16]byte
		refreshed.Header.Set(header.ContentLength, string(strconv.AppendInt(clBuf[:0], int64(len(refreshed.Body)), 10)))
	}
	refreshed.BodySize = mirror.BodySize
	// Drift check (ADR-0058): a declaration change in the 304 purges the
	// resolver and variants — they are keyed under the retired declaration.
	h.detectVaryDrift(context.Background(), resolver, ri, res.Status, refreshed.VaryValue)
	resp := f.serializeResponse(req, refreshed, mbody, src, now, "REVALIDATED")
	if resp == nil {
		storage.ReleaseBody(mbody)
		return nil, false //nolint:nilerr // head over the pool cap: the slow path re-serves idempotently
	}
	return resp, true
}

// missDirectFetchError settles a failed direct-miss fetch: declines hand the
// slow path the shape; dispatched errors surface the writeUpstreamError
// shapes with X-Cache: MISS.
func (f *FastPathHandler) missDirectFetchError(req *api.RawRequest, inflight *inflightStream, shared bool, err error) (*api.FastPathResponse, bool) {
	if errors.Is(err, api.ErrDirectFetchUnsupported) || errors.Is(err, api.ErrDirectFetchShape) ||
		errors.Is(err, api.ErrDirectFetchExotic) {
		// Not an error verdict: the slow path re-fetches this shape, so
		// parked followers release to their own fetch (unshareable
		// sentinel), never a 502.
		if shared {
			publishStreamUnshareable(inflight)
		}
		return nil, false //nolint:nilerr // shape decline: the slow path re-fetches
	}
	if shared {
		publishInflightErr(inflight, err)
	}
	// A fetch was dispatched: attribution is the origin's (writeUpstreamError parity).
	if isUpstreamTimeout(err) {
		return f.composeMissError(fasthttp.StatusGatewayTimeout,
			"upstream timeout", api.SourceOrigin, false, req.ConnectionClose), true
	}
	return f.composeMissError(fasthttp.StatusBadGateway,
		"upstream error", api.SourceOrigin, false, req.ConnectionClose), true
}

// serveMissDirect decides the fetched response's cacheability and dispatches
// to the uncacheable serve or the ordinary fill sequence.
func (f *FastPathHandler) serveMissDirect(h *Handler, req *api.RawRequest, ri RequestInfo, key api.Key, inflight *inflightStream, shared bool, res *api.DirectFetchResult, now time.Time) (*api.FastPathResponse, bool) {
	resMap := mapFromRawHead(res.Head)
	parsed := newParsedResponse(res.Status, ri.Header, resMap)
	cacheable := missDirectCacheable(h, resMap, parsed)

	// The published Map must not alias the storage map: buildObject mutates
	// resMap after the verdict (streamMissBuffered's ownership split).
	published := resMap
	if shared && inflight.followers.Load() > 0 {
		published = resMap.Clone()
	}
	fres := fetchResult{
		StatusCode: res.Status,
		Header:     fromHeaderMap(published),
		Body:       res.Body,
		Delay:      res.Delay,
		bodyOwned:  true,
	}
	if !cacheable {
		return f.serveMissUncacheable(h, req, ri, key, inflight, shared, res, resMap, parsed, fres, now)
	}
	return f.fillMissDirect(h, req, ri, key, inflight, shared, res, resMap, fres, now)
}

// missDirectCacheable is isResponseCacheable's verdict over the raw fetch's
// parsed response.
func missDirectCacheable(h *Handler, resMap header.Map, parsed parsedResponse) bool {
	cacheable := parsed.isCacheableWithDefault(h.fp.neg, h.fp.defaultTTL)
	if cacheable && !h.allowSetCookie && clientStateInMap(resMap) {
		return false
	}
	if cacheable && h.maxObjectSize > 0 {
		if cl, clErr := strconv.Atoi(resMap.Get(header.ContentLength)); clErr == nil && cl > 0 && int64(cl) > h.maxObjectSize {
			return false
		}
	}
	return cacheable
}

// serveMissUncacheable settles the fill with nothing stored and serves the
// response; a directive refusal arms the unstorable memo (ADR-0066 #2).
func (f *FastPathHandler) serveMissUncacheable(h *Handler, req *api.RawRequest, ri RequestInfo, key api.Key, inflight *inflightStream, shared bool, res *api.DirectFetchResult, resMap header.Map, parsed parsedResponse, fres fetchResult, now time.Time) (*api.FastPathResponse, bool) {
	if !collapseDenied(ri) && refusesSharedStorage(parsed.respCC, res.Status) {
		h.unstorableMemo.note(key)
	}
	if shared {
		publishFillVerdict(inflight, fres, fres.Header)
		close(inflight.stored)
	}
	<-h.fetchSem
	resp := f.composeMissDirectRaw(res, resMap, req, now)
	if resp == nil {
		return nil, false //nolint:nilerr // head over the pool cap: the slow path re-fetches
	}
	return resp, true
}

// fillMissDirect runs the ordinary fill sequence on the fetched response: the
// same store/variant-resolver path streamMissBuffered takes, then the serve.
func (f *FastPathHandler) fillMissDirect(h *Handler, req *api.RawRequest, ri RequestInfo, key api.Key, inflight *inflightStream, shared bool, res *api.DirectFetchResult, resMap header.Map, fres fetchResult, now time.Time) (*api.FastPathResponse, bool) {
	// The fetch slot goes back before the store admission — shard-lock work
	// must not extend the fetch-queue wait.
	<-h.fetchSem
	if shared {
		publishFillVerdict(inflight, fres, fres.Header)
	}
	storeKey := key
	if h.maxObjectSize <= 0 || int64(len(res.Body)) <= h.maxObjectSize {
		if vary := effectiveVary(resMap, h.policy); vary != "" {
			storeKey = VariantKey(key, vary, ri.Header, h.policy)
		}
		if storeKey == key || h.reserveVariantSlot(context.Background(), key, storeKey) {
			obj := h.storeStreamedObject(context.Background(), storeKey, key, ri, fres, resMap, nil)
			if storeKey != key {
				primaryObj := buildResolver(obj, key)
				h.storeObject(context.Background(), key, primaryObj, ri, false, 0, false)
			}
		}
	}
	if shared {
		close(inflight.stored)
	}
	resp := f.composeMissDirectRaw(res, resMap, req, now)
	if resp == nil {
		// Head over the pool cap: the fill is stored and the followers
		// released; the slow path re-fetches and serves the byte-faithful
		// shape.
		return nil, false //nolint:nilerr // decline after settle: rare, idempotent refill
	}
	return resp, true
}

// skipMissForwardHeader excludes the bypass skip set plus Age: the
// composed corrected Age is authoritative (setCorrectedAgeHeader's
// overwrite, RFC 9111 §4.2.3) — forwarding the origin's line would emit
// two Age headers.
func skipMissForwardHeader(k []byte) bool {
	return skipBypassForwardHeader(k) || string(k) == header.Age
}

// composeMissDirectRaw serializes the fetched response for the writev: the
// origin head minus the skip set, the corrected Age, the exact
// Content-Length, X-Cache: MISS, and the connection line; nil when the head
// exceeds the pool cap.
func (f *FastPathHandler) composeMissDirectRaw(res *api.DirectFetchResult, resMap header.Map, req *api.RawRequest, now time.Time) *api.FastPathResponse {
	bufPtr := fastPathHeaderPool.Get().(*[]byte)
	hbuf := (*bufPtr)[:0]

	hbuf = appendStatusLine(hbuf, res.Status)
	head := res.Head
	for len(head) > 0 {
		lineEnd := bytes.Index(head, rawLineSep)
		var line []byte
		if lineEnd < 0 {
			line, head = head, nil
		} else {
			line, head = head[:lineEnd], head[lineEnd+2:]
		}
		colon := bytes.IndexByte(line, ':')
		if colon > 0 && skipMissForwardHeader(line[:colon]) {
			continue
		}
		hbuf = append(hbuf, line...)
		hbuf = append(hbuf, '\r', '\n')
	}
	age := correctedInitialAge(parseOriginAge(resMap), res.Delay, resMap.Get(header.Date), now)
	hbuf = append(hbuf, header.Age...)
	hbuf = append(hbuf, ": "...)
	hbuf = strconv.AppendInt(hbuf, int64(age.Seconds()), 10)
	hbuf = append(hbuf, '\r', '\n')
	// RFC 9110 §8.6: no Content-Length on 1xx/204/304 — the ordinary client
	// suppresses it for the same statuses.
	if res.Status >= 200 && res.Status != 204 && res.Status != 304 {
		hbuf = append(hbuf, header.ContentLength...)
		hbuf = append(hbuf, ": "...)
		hbuf = strconv.AppendInt(hbuf, int64(len(res.Body)), 10)
		hbuf = append(hbuf, '\r', '\n')
	}
	hbuf = append(hbuf, header.XCache...)
	hbuf = append(hbuf, ": MISS\r\n"...)

	closeConn := req.ConnectionClose || res.CloseConn
	if closeConn {
		hbuf = append(hbuf, "Connection: close\r\n"...)
	} else {
		hbuf = append(hbuf, "Connection: keep-alive\r\n"...)
	}
	hbuf = append(hbuf, '\r', '\n')

	if cap(hbuf) > maxFastPathHeaderBytes {
		*bufPtr = hbuf
		fastPathHeaderPool.Put(bufPtr)
		return nil
	}
	return buildFastPathResponse(hbuf, bufPtr, res.Body, res.Status, req, "MISS", api.SourceOrigin, f.poolName, closeConn)
}

// composeMissError serializes the miss path's error surfaces with the
// writeUpstreamError / writeShed503 shapes (X-Cache: MISS); retryAfter only
// on the shed 503.
func (f *FastPathHandler) composeMissError(status int, msg string, src api.Source, retryAfter bool, connectionClose bool) *api.FastPathResponse {
	bufPtr := fastPathHeaderPool.Get().(*[]byte)
	hbuf := (*bufPtr)[:0]

	hbuf = appendStatusLine(hbuf, status)
	hbuf = append(hbuf, header.ContentType...)
	hbuf = append(hbuf, ": text/plain; charset=utf-8\r\n"...)
	hbuf = append(hbuf, header.ContentLength...)
	hbuf = append(hbuf, ": "...)
	hbuf = strconv.AppendInt(hbuf, int64(len(msg)), 10)
	hbuf = append(hbuf, '\r', '\n')
	hbuf = append(hbuf, header.XCache...)
	hbuf = append(hbuf, ": MISS\r\n"...)
	if retryAfter {
		hbuf = append(hbuf, header.RetryAfter...)
		hbuf = append(hbuf, ": 1\r\n"...)
	}
	if connectionClose {
		hbuf = append(hbuf, "Connection: close\r\n"...)
	} else {
		hbuf = append(hbuf, "Connection: keep-alive\r\n"...)
	}
	hbuf = append(hbuf, '\r', '\n')

	return buildFastPathResponse(hbuf, bufPtr, header.S2b(msg), status, nil, "MISS", src, f.poolName, connectionClose)
}

// skipHeadForwardHeader is the miss skip set minus Content-Length: a HEAD
// response's Content-Length describes the GET representation (RFC 9110
// §9.3.2) and is forwarded verbatim, exactly as the slow path's head miss
// serves it.
func skipHeadForwardHeader(k []byte) bool {
	if string(k) == header.ContentLength {
		return false
	}
	return skipMissForwardHeader(k)
}

// composeHeadMissRaw serializes a bodyless fetched response for the writev:
// the origin head minus the skip set (Content-Length forwarded verbatim),
// the corrected Age, X-Cache: MISS, and the connection line; nil when the
// head exceeds the pool cap. The body is elided for the HEAD caller.
func (f *FastPathHandler) composeHeadMissRaw(res *api.DirectFetchResult, resMap header.Map, req *api.RawRequest, now time.Time) *api.FastPathResponse {
	bufPtr := fastPathHeaderPool.Get().(*[]byte)
	hbuf := (*bufPtr)[:0]

	hbuf = appendStatusLine(hbuf, res.Status)
	head := res.Head
	for len(head) > 0 {
		lineEnd := bytes.Index(head, rawLineSep)
		var line []byte
		if lineEnd < 0 {
			line, head = head, nil
		} else {
			line, head = head[:lineEnd], head[lineEnd+2:]
		}
		colon := bytes.IndexByte(line, ':')
		if colon > 0 && skipHeadForwardHeader(line[:colon]) {
			continue
		}
		hbuf = append(hbuf, line...)
		hbuf = append(hbuf, '\r', '\n')
	}
	age := correctedInitialAge(parseOriginAge(resMap), res.Delay, resMap.Get(header.Date), now)
	hbuf = append(hbuf, header.Age...)
	hbuf = append(hbuf, ": "...)
	hbuf = strconv.AppendInt(hbuf, int64(age.Seconds()), 10)
	hbuf = append(hbuf, '\r', '\n')
	hbuf = append(hbuf, header.XCache...)
	hbuf = append(hbuf, ": MISS\r\n"...)

	closeConn := req.ConnectionClose || res.CloseConn
	if closeConn {
		hbuf = append(hbuf, "Connection: close\r\n"...)
	} else {
		hbuf = append(hbuf, "Connection: keep-alive\r\n"...)
	}
	hbuf = append(hbuf, '\r', '\n')

	if cap(hbuf) > maxFastPathHeaderBytes {
		*bufPtr = hbuf
		fastPathHeaderPool.Put(bufPtr)
		return nil
	}
	return buildFastPathResponse(hbuf, bufPtr, nil, res.Status, req, "MISS", api.SourceOrigin, f.poolName, closeConn)
}

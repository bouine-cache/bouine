package cache

import (
	"context"
	"errors"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// The synchronous revalidation's direct twin. A stale object with validators
// on a direct-capable route revalidates on the parser goroutine: the
// conditional head serialized from the raw request plus the stored object's
// validators, one raw pooled fetch, and the response served through the fast
// path's pooled writev — skipping the fall-through's RequestCtx construction,
// request re-parse, and second store lookup, and the RequestCtx serve the
// slow path's revalidate() pays. Every revalidation remains one origin fetch,
// exactly the slow path's count.
//
// Outcome routing mirrors revalidate(): a 304 refreshes the stored object
// through the slow path's own merge, drift check, and store, then serves the
// stored body as REVALIDATED; a full fresh response (a 200, or a 5xx past the
// stale-fallback gate) runs the write-through ctx-free — the same store gate
// with the drift check inside it, the same fill sequence and variant
// resolver, the direct miss's compose — as a MISS; errors and 5xx serve
// stale exactly where the slow path serves stale (the stayin-alive override
// and the stale-fallback gate), else keep the ordinary 502/504 MISS surface.
// An unservable fetch shape re-fetches through the ordinary client inside
// the revalidation flight, so joined followers see a real result; the flight
// keying is collapsedRevalidateBg's own, so concurrent revalidations
// collapse across the fast and slow paths.

// revalDirectOwner reports whether the owning handler keeps a direct
// revalidation byte-faithful (the direct miss's route gates — rewrites,
// forwarded, tracing, compression, sync CDC, cluster machinery all change
// the outbound request or the store semantics).
func (f *FastPathHandler) revalDirectOwner() bool {
	return f.owner != nil && missDirectCapable(f.owner)
}

// tryRevalDirect runs the synchronous revalidation inline. It owns the
// stored body: ok=false declines to the slow path unchanged after
// releasing it; ok=true hands it to the composed response.
func (f *FastPathHandler) tryRevalDirect(req *api.RawRequest, lookupKey api.Key,
	stale *api.Object, body *[]byte, src api.Source, now time.Time) (*api.FastPathResponse, bool) {
	h := f.owner
	decline := func() (*api.FastPathResponse, bool) {
		storage.ReleaseBody(body)
		return nil, false
	}
	if req.Method != "GET" || !f.revalDirectOwner() {
		return decline()
	}
	ri := missRequestInfoFromRaw(req)

	// The flight closure folds every outcome into a fetchResult — including
	// the shape declines, which re-fetch through the ordinary client so
	// joined followers see the slow path's own result, never a sentinel.
	// The raw result rides along for the leader's byte-faithful compose.
	fetch := func() (fetchResult, *api.DirectFetchResult) {
		raw, err := h.fetchRevalDirectRaw(req, stale)
		if err == nil {
			return fetchResult{
				StatusCode: raw.Status,
				Header:     fromHeaderMap(mapFromRawHead(raw.Head)),
				Body:       raw.Body,
				Delay:      raw.Delay,
				bodyOwned:  true,
			}, raw
		}
		if !errors.Is(err, api.ErrDirectFetchUnsupported) && !errors.Is(err, api.ErrDirectFetchShape) {
			return fetchResult{Err: err}, nil
		}
		return h.fetchRevalBg(req, stale), nil
	}

	// Same flight keying as collapsedRevalidateBg: concurrent revalidations
	// of the same key collapse across the fast and slow paths; authorized
	// requests never share (ADR-0052).
	var res fetchResult
	var raw *api.DirectFetchResult
	if collapseDenied(ri) {
		res, raw = fetch()
	} else {
		v, _, _ := h.flight.Do(lookupKey.SingleFlightKey(revalKeySuffix), func() (any, error) {
			// The leader's raw compose result escapes the closure; a
			// follower never runs this and composes from the shared
			// fetchResult below.
			r, rr := fetch()
			raw = rr
			return r, nil
		})
		res = v.(fetchResult)
	}
	res.Header = res.Header.ownedClone()
	return f.settleRevalDirect(req, lookupKey, stale, body, src, ri, res, raw, now)
}

// settleRevalDirect routes the fetched result through the slow path's
// outcome order: errors, then the 304 refresh, then the write-through.
func (f *FastPathHandler) settleRevalDirect(req *api.RawRequest, lookupKey api.Key,
	stale *api.Object, body *[]byte, src api.Source, ri RequestInfo,
	res fetchResult, raw *api.DirectFetchResult, now time.Time) (*api.FastPathResponse, bool) {
	h := f.owner

	serveStale := func() (*api.FastPathResponse, bool) {
		resp := f.serializeResponse(req, stale, body, src, now, "STALE")
		if resp == nil {
			storage.ReleaseBody(body)
			return nil, false
		}
		return resp, true
	}

	if res.Err != nil {
		if h.stayinAlive && h.stayinLog.shouldLog() {
			h.logger.Info("stayin-alive: upstream unreachable, serving stale indefinitely",
				"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
				"error", res.Err, "key", stale.Key)
		}
		if h.stayinAlive || staleFallbackAllowed(stale) {
			return serveStale()
		}
		storage.ReleaseBody(body)
		if isUpstreamTimeout(res.Err) {
			return f.composeMissError(fasthttp.StatusGatewayTimeout,
				"upstream timeout", api.SourceOrigin, false, req.ConnectionClose), true
		}
		return f.composeMissError(fasthttp.StatusBadGateway,
			"upstream error", api.SourceOrigin, false, req.ConnectionClose), true
	}

	if res.StatusCode == fasthttp.StatusNotModified {
		refreshed := h.refreshFrom304(stale, res, ri, now)
		// Drift check before the store (ADR-0058), exactly the slow path's order.
		h.detectVaryDrift(context.Background(), stale, ri, res.StatusCode, refreshed.VaryValue)
		// In place when the entry is still the object the lookup read (no
		// body copy). The fallback stores the pooled copy's bytes:
		// refreshed.Body aliases the entry's body, which a concurrent
		// eviction may have recycled — it must never be read.
		h.storeRefreshObject(context.Background(), lookupKey, refreshed, ri, stale, revalSafeBody(stale, body))
		resp := f.serializeResponse(req, refreshed, body, src, now, "REVALIDATED")
		if resp == nil {
			storage.ReleaseBody(body)
			return nil, false // head over the pool cap: the slow path re-serves idempotently
		}
		return resp, true
	}

	if res.StatusCode >= 500 {
		if h.stayinAlive {
			if h.stayinLog.shouldLog() {
				h.logger.Info("stayin-alive: upstream 5xx, serving stale indefinitely",
					"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
					"status", res.StatusCode, "key", stale.Key)
			}
			return serveStale()
		}
		if staleFallbackAllowed(stale) {
			return serveStale()
		}
	}

	// A full fresh response (a 200, or a 5xx past the stale-fallback gate):
	// the write-through, ctx-free.
	return f.serveRevalWriteThrough(req, lookupKey, stale, body, ri, res, raw, now)
}

// serveRevalWriteThrough settles a full fresh response exactly the slow
// path's writeAndMaybeStore would: the store gate with the drift check
// inside it (ADR-0058: only a response that will be stored may purge the
// stored declaration), the fill sequence with the variant resolver, and the
// direct miss's compose — one origin fetch per revalidation, the slow
// path's count.
func (f *FastPathHandler) serveRevalWriteThrough(req *api.RawRequest, lookupKey api.Key,
	stale *api.Object, body *[]byte, ri RequestInfo,
	res fetchResult, raw *api.DirectFetchResult, now time.Time) (*api.FastPathResponse, bool) {
	h := f.owner
	resMap := res.Header.ToMap()
	parsed := newParsedResponse(res.StatusCode, ri.Header, resMap)
	if parsed.isCacheableWithDefault(h.fp.neg, h.fp.defaultTTL) && h.skipStoreReason(resMap, len(res.Body)) == "" {
		h.detectVaryDrift(context.Background(), stale, ri, res.StatusCode, effectiveVary(resMap, h.policy))
		storeKey := lookupKey
		if vary := effectiveVary(resMap, h.policy); vary != "" {
			storeKey = VariantKey(lookupKey, vary, ri.Header, h.policy)
		}
		if storeKey == lookupKey || h.reserveVariantSlot(context.Background(), lookupKey, storeKey) {
			obj := h.storeStreamedObject(context.Background(), storeKey, lookupKey, ri, res, resMap, nil)
			if storeKey != lookupKey {
				primaryObj := buildResolver(obj, lookupKey)
				h.storeObject(context.Background(), lookupKey, primaryObj, ri, false, 0, false)
			}
		}
	}
	storage.ReleaseBody(body) // the stale copy gives way to the fresh body
	if raw == nil {
		raw = fetchResultComposeHead(res) // a follower or a declined shape composes from the result
	}
	resp := f.composeMissDirectRaw(raw, resMap, req, now)
	if resp == nil {
		return nil, false // head over the pool cap: stored; the slow path re-serves idempotently
	}
	return resp, true
}

// revalSafeBody returns the bytes the refresh fallback may read: the pooled
// copy the store handed apart when the stored body is recyclable slab memory,
// the object's own body when it is heap (heap bodies outlive eviction). The
// refreshed object's Body field aliases the entry's body either way and is
// never read on the fallback path.
func revalSafeBody(stale *api.Object, body *[]byte) []byte {
	if body == nil {
		return stale.Body
	}
	return *body
}

// fetchResultComposeHead re-shapes a fetchResult (a flight follower's shared
// result, or the ordinary client's after a declined shape) into the raw
// result the direct compose serializes: the header map's entries rendered
// as head lines through a pooled response header — the same canonical
// normalization the ordinary client's parser applies.
func fetchResultComposeHead(res fetchResult) *api.DirectFetchResult {
	var tmp fasthttp.ResponseHeader
	res.Header.CopyToFastHTTP(&tmp)
	head := make([]byte, 0, 512)
	for k, v := range tmp.All() {
		head = append(head, k...)
		head = append(head, ": "...)
		head = append(head, v...)
		head = append(head, '\r', '\n')
	}
	return &api.DirectFetchResult{
		Status: res.StatusCode,
		Head:   head,
		Body:   res.Body,
		Delay:  res.Delay,
	}
}

// fetchRevalDirectRaw builds the conditional head — the raw outbound head
// plus the stored object's validators — and runs the raw pooled fetch.
func (h *Handler) fetchRevalDirectRaw(req *api.RawRequest, stale *api.Object) (*api.DirectFetchResult, error) {
	head := h.buildDirectHead(req)
	setConditionalHeaders(func(k, v string) {
		head = append(head, k...)
		head = append(head, ": "...)
		head = append(head, v...)
		head = append(head, '\r', '\n')
	}, stale)
	deadline := time.Time{}
	if h.fetchTimeout > 0 {
		deadline = time.Now().Add(h.fetchTimeout)
	}
	return h.directFetch.DoDirectFetch(api.DirectFetchRequest{
		Head:     head,
		Host:     req.Host,
		Path:     req.Path,
		Query:    req.Query,
		Method:   req.Method,
		MaxBody:  int(h.maxResponseBytes),
		Deadline: deadline,
	})
}

// fetchRevalBg re-fetches through the ordinary client on a declined shape:
// the revalidation request rebuilt the slow path's way (pooled, cheap —
// this is the rare path) and doFetchBg's streaming owns every response
// shape.
func (h *Handler) fetchRevalBg(req *api.RawRequest, stale *api.Object) fetchResult {
	revalReq := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(revalReq)
	revalReq.Header.SetMethodBytes([]byte(req.Method))
	uri := revalReq.URI()
	uri.SetPathBytes([]byte(req.Path))
	uri.SetQueryStringBytes([]byte(req.Query))
	revalReq.Header.SetHostBytes([]byte(req.Host))
	for i := 0; i < req.NHeaders; i++ {
		rh := &req.Headers[i]
		switch string(rh.Key) {
		case header.Connection, header.KeepAlive, header.TransferEncoding,
			header.TE, header.Trailer, header.Upgrade, header.ProxyConnection:
			continue
		}
		revalReq.Header.AddBytesKV([]byte(rh.Key), []byte(rh.Value))
	}
	h.rewriteOutboundAE(&revalReq.Header)
	setConditionalHeaders(func(k, v string) { revalReq.Header.Set(k, v) }, stale)
	return h.doFetchBg(context.Background(), revalReq)
}

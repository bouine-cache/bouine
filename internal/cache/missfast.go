package cache

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/valyala/fasthttp"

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
	// HEAD keeps the slow path: head-led fills collapse in their own flight
	// space and never store a body.
	if req.Method != "GET" {
		return false
	}
	// only-if-cached must keep the slow path's 504-only-if-cached surface.
	if reqCC.OnlyIfCached {
		return false
	}
	return req.ScanFlags&api.DisqualifyFastPath == 0
}

// missRequestInfoFromRaw builds the direct miss's RequestInfo: every raw
// request header line becomes a Map entry (multi-value lines preserved —
// cacheability and collapse read the same joined values the slow path sees).
// The direct miss is synchronous on the parser goroutine, so no field clones.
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
	m := header.Map{}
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
		m.AppendEntry(string(key), string(val))
	}
	return m
}

var rawLineSep = []byte("\r\n")

// missDirectOwner reports whether the owning handler both exists and keeps
// a direct miss byte-faithful.
func (f *FastPathHandler) missDirectOwner() bool {
	return f.owner != nil && missDirectCapable(f.owner)
}

// tryMissDirect runs the direct miss for a pure primary-key miss; ok=false
// declines to the slow path's fetchAndStore unchanged.
func (f *FastPathHandler) tryMissDirect(req *api.RawRequest, key api.Key, now time.Time) (*api.FastPathResponse, bool) {
	h := f.owner
	ri := missRequestInfoFromRaw(req)

	// Flight: leader-only. A personal request (ADR-0052/0054) or a
	// memo-bypassed key fetches without a joinable flight, exactly like
	// fetchAndStore.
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
	return f.serveMissDirect(h, req, ri, key, inflight, shared, res, now)
}

// missDirectFetchError settles a failed direct-miss fetch: declines hand the
// slow path the shape; dispatched errors surface the writeUpstreamError
// shapes with X-Cache: MISS.
func (f *FastPathHandler) missDirectFetchError(req *api.RawRequest, inflight *inflightStream, shared bool, err error) (*api.FastPathResponse, bool) {
	if errors.Is(err, api.ErrDirectFetchUnsupported) || errors.Is(err, api.ErrDirectFetchShape) {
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

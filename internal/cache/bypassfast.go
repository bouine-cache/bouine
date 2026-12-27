package cache

import (
	"errors"
	"io"
	"strconv"

	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// The direct bypass path: a request whose bypass is already decided
// request-side — a cookie/UA gate (ADR-0054/#768/#771) or the request's own
// `no-store` (evaluate's first check, reached before any store read) — is
// served by fetching the origin and writing the response through the fast
// path's pooled writev, skipping the fall-through's head rebuild, fasthttp
// re-parse, RequestCtx construction, and SetBodyStreamWriter chunked round
// trip. It rides TryHit: the parser already calls it before the fall-through
// and records whatever CacheResult/Source the response carries (serveFastHit
// validates neither), so BYPASS serves need no parser, router, or engine
// wiring changes.
//
// Parity contract with the slow path (handleBypass → handleBypassFast →
// streamBypass): same origin request (every request header forwarded,
// rewriteOutboundAE applied, originURI for the gate-equivalent route config),
// same X-Cache: BYPASS attribution, same error surfaces (503 + Retry-After on
// fetch-shed with the "bouine" source, 502/504 with the "origin" source when
// a fetch was dispatched, the maxResponseBytes over-cap 502), and the same
// small-known-CL buffered shape (≤ bypassBufferMaxBytes, event-stream
// responses excluded). Everything the direct path cannot serve byte-faithfully
// is declined and the slow path runs it exactly as before — the only
// divergence is that a post-fetch decline (unknown/oversized CL, event-stream
// content type) re-fetches on the slow path: bounded to the fetch the slow
// path would have started anyway, and the shapes are rare on no-store GETs.

// tryBypassDirect serves a definite request-side bypass from the h1parser
// goroutine: qualify, fetch the origin with the route's client, compose the
// response for the fast path's writev. ok=false declines to the slow path
// (which runs handleBypass — the pre-direct behavior); the fetch semaphore is
// only taken once the request has passed every pre-fetch gate, so a decline
// before the fetch never blocks. Runs on the parser goroutine: the fetch is
// bounded by fetchTimeout via the deadline client, the slot wait by
// fetchWaitTimeout — the same bounds a fall-through miss pays on the same
// goroutine.
func (f *FastPathHandler) tryBypassDirect(req *api.RawRequest, reqCC Directives) (*api.FastPathResponse, bool) {
	h := f.owner
	if h == nil || !bypassDirectCapable(h) || !qualifiesBypassDirect(req, reqCC) {
		return nil, false
	}

	// Fetch-slot wait mirrors streamBypass's doFetchStream entry: shed
	// (ErrFetchShed) answers 503 + Retry-After without reaching the origin,
	// keeping the "bouine" source (writeShed503 parity).
	if err := h.acquireFetchSlot(); err != nil {
		if errors.Is(err, ErrFetchShed) {
			return f.composeBypassError(fasthttp.StatusServiceUnavailable,
				"origin fetch queue full", api.SourceBouine, true, req.ConnectionClose), true
		}
		return nil, false //nolint:nilerr // unreachable today: acquireFetchSlot only sheds
	}

	oreq, oresp, errResp, ok := f.directBypassFetch(h, req)
	if errResp != nil {
		// Fetch failure or over-cap: the composed 502/504 already carries the
		// fetch's attribution (streamBypass's writeUpstreamError parity); the
		// pools and slot were released inside.
		return errResp, true
	}
	if !ok {
		// Post-fetch shape decline: unservable framing, released inside —
		// the slow path re-fetches and streams.
		return nil, false //nolint:nilerr // shape decline, not an error
	}

	body := directBypassBody(h, oresp)
	resp := f.composeBypassDirect(oresp, body, req)
	fasthttp.ReleaseRequest(oreq)
	fasthttp.ReleaseResponse(oresp)
	<-h.fetchSem
	if resp == nil {
		// Oversized composed head (a pathological origin header block): the
		// slow path re-fetches and serves it — the pooled writev cannot.
		return nil, false //nolint:nilerr // shape decline, not an error
	}
	return resp, true
}

// directBypassFetch runs the origin fetch and applies the response-shape
// gates. On success it returns the live request/response (the fetch slot
// stays held — the caller releases it) and ok=true. errResp carries an
// already-composed error surface (fetch failure, over-cap) with the slot
// released; ok=false is a shape decline with the slot released.
func (f *FastPathHandler) directBypassFetch(h *Handler, req *api.RawRequest) (oreq *fasthttp.Request, oresp *fasthttp.Response, errResp *api.FastPathResponse, ok bool) {
	oreq = fasthttp.AcquireRequest()
	oresp = fasthttp.AcquireResponse()
	oresp.StreamBody = true

	// Origin-bound request, mirroring doFetchStream's build: method, the
	// route's originURI (identity on this gate set — strip/rewrite are
	// capability-gated off and the path is canonical origin-form), Host, then
	// every request header line verbatim (cookies and UA included — the whole
	// point of bypass is the origin seeing the request-gated identity), then
	// the AE bucket normalization. Qualified GETs never carry body framing
	// (DisqualifyFastPath on CL/TE), so no request body copy is needed.
	oreq.Header.SetMethodBytes(header.S2b(req.Method))
	uri := header.S2b(req.Path)
	if req.Query != "" {
		uri = append(uri, '?')
		uri = append(uri, req.Query...)
	}
	oreq.SetRequestURIBytes(h.originURI(uri))
	oreq.Header.SetHostBytes(header.S2b(req.Host))
	for i := 0; i < req.NHeaders; i++ {
		rh := &req.Headers[i]
		oreq.Header.AddBytesKV(header.S2b(rh.Key), header.S2b(rh.Value))
	}
	h.rewriteOutboundAE(&oreq.Header)

	if err := h.doFastFetch(oreq, oresp); err != nil {
		fasthttp.ReleaseRequest(oreq)
		fasthttp.ReleaseResponse(oresp)
		<-h.fetchSem
		// A fetch was dispatched, so the attribution is the origin's
		// (streamBypass's writeUpstreamError parity): 504 on timeout, 502
		// otherwise, X-Cache: BYPASS.
		if isUpstreamTimeout(err) {
			return nil, nil, f.composeBypassError(fasthttp.StatusGatewayTimeout,
				"upstream timeout", api.SourceOrigin, false, req.ConnectionClose), true
		}
		return nil, nil, f.composeBypassError(fasthttp.StatusBadGateway,
			"upstream error", api.SourceOrigin, false, req.ConnectionClose), true
	}

	// The over-cap 502 mirrors doFetchStream's maxResponseBytes gate feeding
	// streamBypass's writeUpstreamError.
	if h.maxResponseBytes > 0 {
		if cl := oresp.Header.ContentLength(); cl > 0 && int64(cl) > h.maxResponseBytes {
			fasthttp.ReleaseRequest(oreq)
			fasthttp.ReleaseResponse(oresp)
			<-h.fetchSem
			return nil, nil, f.composeBypassError(fasthttp.StatusBadGateway,
				"upstream error", api.SourceOrigin, false, req.ConnectionClose), true
		}
	}

	cl := oresp.Header.ContentLength()
	if cl < 0 || cl > bypassBufferMaxBytes ||
		header.IsEventStreamContentType(oresp.Header.Peek(header.ContentType)) {
		// Shapes the writev contract cannot serve: unknown length (chunked),
		// over-threshold bodies, and event-stream responses need the slow
		// path's live streaming. The fetch above is wasted — the slow path
		// re-fetches — but these shapes are rare on no-store GETs (the
		// event-stream intent itself is already declined pre-fetch via
		// Accept), and the alternative, streaming on the parser goroutine,
		// needs the parser write path the direct path exists to avoid.
		fasthttp.ReleaseRequest(oreq)
		fasthttp.ReleaseResponse(oresp)
		<-h.fetchSem
		return nil, nil, nil, false
	}
	return oreq, oresp, nil, true
}

// directBypassBody materializes the fetched body, mirroring streamBypass's
// buffered branches. The production client streams (StreamBody=true): read
// exactly the declared length once — a truncated stream delivers what
// arrived and the composed Content-Length is the bytes actually held, so the
// identity framing is always self-consistent (streamBypass's truncated-CL
// reset). Non-streaming (test) clients hand over the already-materialized
// body. The caller checked the length gates, so the read is bounded by
// bypassBufferMaxBytes.
func directBypassBody(h *Handler, oresp *fasthttp.Response) []byte {
	if !oresp.IsBodyStream() {
		return takeResponseBody(oresp)
	}
	cl := oresp.Header.ContentLength()
	body := make([]byte, cl)
	n, readErr := io.ReadFull(oresp.BodyStream(), body)
	body = body[:n]
	if readErr != nil && readErr != io.ErrUnexpectedEOF && readErr != io.EOF {
		h.logger.Debug("direct bypass: buffered body read error",
			"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
			"error", readErr)
	}
	return body
}

// bypassDirectCapable reports whether the owning Handler's route config lets
// the direct path compose a byte-faithful response: request/response rewrites
// and the client-identity forwarded policy are slow-path-only (decline keeps
// them applied), and a tracing-enabled deployment keeps the slow path so the
// origin span stays parented on the client's trace context — the h1parser
// never runs the middleware that extracts it. Static upstream fallbacks
// (fastClient nil) have no fetch to run here.
func bypassDirectCapable(h *Handler) bool {
	return h.fastClient != nil &&
		len(h.stripPrefix) == 0 &&
		h.pathRewrite == nil &&
		h.reqHeaderSet == nil &&
		h.reqHeaderRemove == nil &&
		h.respHeaderSet == nil &&
		h.respHeaderRemove == nil &&
		!h.forwarded.Enabled() &&
		!tracing.Enabled()
}

// qualifiesBypassDirect checks the request-side conditions the direct path
// can serve: GET only (HEAD's body elision and any other method's semantics
// stay on the slow path), no disqualifying scan flags (conditionals, body
// framing, pragma), a canonical origin-form path (absolute-form needs the
// slow path's URI/host rebuild), no SSE intent (handleSSE owns live event
// streams, from serveCacheBypass), and no only-if-cached (handleBypass's 504).
// The cookie/UA/no-store trigger itself is the caller's — this gate is
// trigger-independent, matching the slow path where handleBypass never
// consults the request directives past only-if-cached.
func qualifiesBypassDirect(req *api.RawRequest, reqCC Directives) bool {
	if req.Method != "GET" {
		return false
	}
	if req.ScanFlags&api.DisqualifyFastPath != 0 {
		return false
	}
	if len(req.Path) == 0 || req.Path[0] != '/' {
		return false
	}
	if pathNeedsNormalization(req.Path) {
		return false
	}
	if header.AcceptsEventStream(header.S2b(req.Header(header.Accept))) {
		return false
	}
	return !reqCC.OnlyIfCached
}

// skipBypassForwardHeader reports whether an origin response header must not
// be forwarded verbatim to the bypass client: bouine's own attribution (an
// origin-supplied X-Cache cannot spoof the cache_result metric — the same skip
// streamBypass applies), and the framing/hop-by-hop set the direct path
// re-emits itself (Content-Length from the bytes actually held, Connection
// from the request's close token ∪ the origin's).
func skipBypassForwardHeader(k []byte) bool {
	switch string(k) {
	case header.ContentLength, header.Connection, "Keep-Alive",
		"Trailer", "Transfer-Encoding", header.XCache, header.XCacheSourceLegacy:
		return true
	}
	return false
}

// composeBypassDirect serializes the fetched origin response for the fast
// path's writev: status line, the origin's headers (minus the skip set),
// the exact Content-Length of the body held, X-Cache: BYPASS, and the
// connection line — the header block the slow path's fasthttp writer
// produces for the same fetch. nil when the composed head exceeds the
// pooled-buffer cap (the caller declines; the slow path re-fetches).
// body must be exactly the bytes to write; oresp supplies the status and
// header lines and stays valid until this returns.
func (f *FastPathHandler) composeBypassDirect(oresp *fasthttp.Response, body []byte, req *api.RawRequest) *api.FastPathResponse {
	bufPtr := fastPathHeaderPool.Get().(*[]byte)
	hbuf := (*bufPtr)[:0]

	hbuf = appendStatusLine(hbuf, oresp.StatusCode())
	for k, v := range oresp.Header.All() {
		if skipBypassForwardHeader(k) {
			continue
		}
		hbuf = append(hbuf, k...)
		hbuf = append(hbuf, ": "...)
		hbuf = append(hbuf, v...)
		hbuf = append(hbuf, '\r', '\n')
	}
	hbuf = append(hbuf, header.ContentLength...)
	hbuf = append(hbuf, ": "...)
	hbuf = strconv.AppendInt(hbuf, int64(len(body)), 10)
	hbuf = append(hbuf, '\r', '\n')
	hbuf = append(hbuf, header.XCache...)
	hbuf = append(hbuf, ": BYPASS\r\n"...)

	closeConn := req.ConnectionClose || oresp.Header.ConnectionClose()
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
	return buildFastPathResponse(hbuf, bufPtr, body, oresp.StatusCode(), req, "BYPASS", api.SourceOrigin, f.poolName, closeConn)
}

// composeBypassError serializes a direct-path error surface with the
// streamBypass/writeUpstreamError/writeShed503 shapes: text/plain body,
// X-Cache: BYPASS, Retry-After on the shed 503. retryAfter is only set for
// the 503; source carries the attribution (bouine when no fetch was
// dispatched, origin otherwise). Never nil: the head is a handful of lines.
func (f *FastPathHandler) composeBypassError(status int, msg string, src api.Source, retryAfter bool, connectionClose bool) *api.FastPathResponse {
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
	hbuf = append(hbuf, ": BYPASS\r\n"...)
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

	// Errors never carry the connection-close propagation from the origin
	// (the fetch failed or was shed), so the request's own token decides.
	return buildFastPathResponse(hbuf, bufPtr, header.S2b(msg), status, nil, "BYPASS", src, f.poolName, connectionClose)
}

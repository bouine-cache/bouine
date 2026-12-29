package cache

import (
	"bytes"
	"errors"
	"io"
	"strconv"
	"time"

	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// tryBypassDirect serves a definite request-side bypass (cookie/UA gate, or the
// request's own no-store — evaluate's first check) by fetching on the parser
// goroutine and composing the writev response; ok=false declines to handleBypass.
func (f *FastPathHandler) tryBypassDirect(req *api.RawRequest, reqCC Directives) (*api.FastPathResponse, bool) {
	h := f.owner
	if h == nil || !bypassDirectCapable(h) || !qualifiesBypassDirect(req, reqCC) {
		return nil, false
	}
	// Shed answers 503 + Retry-After without reaching the origin (writeShed503 parity).
	if err := h.acquireFetchSlot(); err != nil {
		if errors.Is(err, ErrFetchShed) {
			return f.composeBypassError(fasthttp.StatusServiceUnavailable,
				"origin fetch queue full", api.SourceBouine, true, req.ConnectionClose), true
		}
		return nil, false //nolint:nilerr // unreachable today: acquireFetchSlot only sheds
	}

	// Raw fetch flow first (api.DirectFetcher): one connection, one write,
	// one body copy. Unsupported pools keep the fasthttp flow below.
	if h.directFetch != nil {
		resp, ok, unsupported := f.directBypassFetchRaw(h, req)
		if !unsupported {
			return resp, ok
		}
	}

	oreq, oresp, errResp, ok := f.directBypassFetch(h, req)
	if errResp != nil {
		return errResp, true
	}
	if !ok {
		return nil, false //nolint:nilerr // shape decline, not an error
	}
	body := directBypassBody(h, oresp)
	resp := f.composeBypassDirect(oresp, body, req)
	fasthttp.ReleaseRequest(oreq)
	fasthttp.ReleaseResponse(oresp)
	<-h.fetchSem
	if resp == nil {
		return nil, false //nolint:nilerr // shape decline, not an error
	}
	return resp, true
}

// directBypassFetchRaw runs the direct fetch through the raw client and
// composes the writev response. Shape declines and fetch errors release the
// slot; ok=false declines to the slow path's re-fetch. unsupported leaves
// the slot held for the caller's fasthttp flow.
func (f *FastPathHandler) directBypassFetchRaw(h *Handler, req *api.RawRequest) (resp *api.FastPathResponse, ok, unsupported bool) {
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
	if err != nil {
		if errors.Is(err, api.ErrDirectFetchUnsupported) {
			// The slot stays held: the fasthttp flow below owns its release.
			return nil, false, true
		}
		<-h.fetchSem
		if errors.Is(err, api.ErrDirectFetchShape) || errors.Is(err, api.ErrDirectFetchExotic) {
			return nil, false, false //nolint:nilerr // shape/exotic decline, not an error
		}
		// A fetch was dispatched: attribution is the origin's (writeUpstreamError parity).
		if isUpstreamTimeout(err) {
			return f.composeBypassError(fasthttp.StatusGatewayTimeout,
				"upstream timeout", api.SourceOrigin, false, req.ConnectionClose), true, false
		}
		return f.composeBypassError(fasthttp.StatusBadGateway,
			"upstream error", api.SourceOrigin, false, req.ConnectionClose), true, false
	}
	resp = f.composeBypassDirectRaw(res, req)
	<-h.fetchSem
	if resp == nil {
		return nil, false, false //nolint:nilerr // shape decline, not an error
	}
	return resp, true, false
}

// buildDirectHead serializes the origin head lines from the parsed request,
// mirroring doFetchStream's build minus the fasthttp request: every header
// line verbatim except the Host line (the fetch client owns it) and the
// Accept-Encoding/Accept-Language bucket rewrite (rewriteOutboundAE's raw
// twin).
func (h *Handler) buildDirectHead(req *api.RawRequest) []byte {
	head := make([]byte, 0, 1024)
	aeDone := false
	alChecked, alDone := false, false
	for i := 0; i < req.NHeaders; i++ {
		rh := &req.Headers[i]
		key := rh.Key
		switch {
		case api.EqualFold(key, header.Host):
			continue
		case api.EqualFold(key, header.AcceptEncoding):
			if aeDone {
				continue // Set semantics: the rewritten first value replaces all
			}
			aeDone = true
			if !h.policy.verbatimEncoding() {
				if bucket := encodingBucket(rh.Value); bucket != "identity" {
					head = append(head, header.AcceptEncoding...)
					head = append(head, ": "...)
					head = append(head, bucket...)
					head = append(head, '\r', '\n')
				}
				continue
			}
		case api.EqualFold(key, header.AcceptLanguage):
			// Only the first value drives the rewrite (Peek semantics): a
			// bucket replaces all lines, a non-bucket leaves all verbatim.
			if alDone {
				continue
			}
			if !alChecked {
				alChecked = true
				if !h.policy.verbatimEncoding() {
					if lang, okB := langBucket(rh.Value); okB {
						alDone = true
						head = append(head, header.AcceptLanguage...)
						head = append(head, ": "...)
						head = append(head, lang...)
						head = append(head, '\r', '\n')
						continue
					}
				}
			}
		}
		head = append(head, key...)
		head = append(head, ": "...)
		head = append(head, rh.Value...)
		head = append(head, '\r', '\n')
	}
	return head
}

// composeBypassDirectRaw serializes a raw-fetched response for the writev:
// the origin's head lines minus the skip set, the exact Content-Length,
// X-Cache: BYPASS, and the connection line; nil when the head exceeds the
// pool cap.
func (f *FastPathHandler) composeBypassDirectRaw(res *api.DirectFetchResult, req *api.RawRequest) *api.FastPathResponse {
	bufPtr := fastPathHeaderPool.Get().(*[]byte)
	hbuf := (*bufPtr)[:0]

	hbuf = appendStatusLine(hbuf, res.Status)
	for len(res.Head) > 0 {
		lineEnd := bytes.Index(res.Head, []byte("\r\n"))
		var line []byte
		if lineEnd < 0 {
			line, res.Head = res.Head, nil
		} else {
			line, res.Head = res.Head[:lineEnd], res.Head[lineEnd+2:]
		}
		colon := bytes.IndexByte(line, ':')
		if colon > 0 && skipBypassForwardHeader(line[:colon]) {
			continue
		}
		hbuf = append(hbuf, line...)
		hbuf = append(hbuf, '\r', '\n')
	}
	// RFC 9110 §8.6: no Content-Length on 1xx/204/304 — the ordinary client
	// suppresses it for the same statuses.
	if res.Status >= 200 && res.Status != 204 && res.Status != 304 {
		hbuf = append(hbuf, header.ContentLength...)
		hbuf = append(hbuf, ": "...)
		hbuf = strconv.AppendInt(hbuf, int64(len(res.Body)), 10)
		hbuf = append(hbuf, '\r', '\n')
	}
	hbuf = append(hbuf, header.XCache...)
	hbuf = append(hbuf, ": BYPASS\r\n"...)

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
	return buildFastPathResponse(hbuf, bufPtr, res.Body, res.Status, req, "BYPASS", api.SourceOrigin, f.poolName, closeConn)
}

// directBypassFetch builds and runs the origin fetch (doFetchStream's build) and
// applies the response-shape gates; on success the slot stays held. errResp is
// a composed 502/504; ok=false is a shape decline — both release the slot.
func (f *FastPathHandler) directBypassFetch(h *Handler, req *api.RawRequest) (oreq *fasthttp.Request, oresp *fasthttp.Response, errResp *api.FastPathResponse, ok bool) {
	oreq = fasthttp.AcquireRequest()
	oresp = fasthttp.AcquireResponse()
	oresp.StreamBody = true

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
		// A fetch was dispatched: attribution is the origin's (writeUpstreamError parity).
		if isUpstreamTimeout(err) {
			return nil, nil, f.composeBypassError(fasthttp.StatusGatewayTimeout,
				"upstream timeout", api.SourceOrigin, false, req.ConnectionClose), true
		}
		return nil, nil, f.composeBypassError(fasthttp.StatusBadGateway,
			"upstream error", api.SourceOrigin, false, req.ConnectionClose), true
	}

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
		// Hazard: the fetch is wasted — the slow path re-fetches — but these shapes
		// are rare on no-store GETs and need the slow path's live streaming.
		fasthttp.ReleaseRequest(oreq)
		fasthttp.ReleaseResponse(oresp)
		<-h.fetchSem
		return nil, nil, nil, false
	}
	return oreq, oresp, nil, true
}

// directBypassBody materializes the gated body: streamed responses read exactly
// the declared length (truncation delivers what arrived; the composed
// Content-Length matches), buffered ones hand over the materialized body.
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

// bypassDirectCapable reports whether the route config keeps the direct path
// byte-faithful: rewrites and the forwarded policy are slow-path-only, and
// tracing stays there too — the middleware that extracts the span parent never
// runs on the h1parser.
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

// qualifiesBypassDirect checks the request-side gates; the bypass trigger itself
// is the caller's (handleBypass never consults directives past only-if-cached).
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

// skipBypassForwardHeader reports whether an origin header must not reach the
// client: bouine's own attribution (an origin X-Cache cannot spoof the metric
// label) and the framing/hop-by-hop set re-emitted by the compose.
func skipBypassForwardHeader(k []byte) bool {
	switch string(k) {
	case header.ContentLength, header.Connection, "Keep-Alive",
		"Trailer", "Transfer-Encoding", header.XCache, header.XCacheSourceLegacy:
		return true
	}
	return false
}

// composeBypassDirect serializes the fetched response for the writev: status,
// origin headers (minus the skip set), the exact Content-Length, X-Cache:
// BYPASS, and the connection line; nil when the head exceeds the pool cap.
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

// composeBypassError serializes an error surface with the writeUpstreamError /
// writeShed503 shapes; retryAfter only on the shed 503.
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

	return buildFastPathResponse(hbuf, bufPtr, header.S2b(msg), status, nil, "BYPASS", src, f.poolName, connectionClose)
}

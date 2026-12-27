// sse.go: SSE-intent requests (Accept: text/event-stream, WHATWG §9.2.2) are live streams — never
// cached, collapsed, or buffered; non-hinted streams take the unbuffered miss path (ADR-0042).
package cache

import (
	"bufio"
	"bytes"
	"errors"

	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// handleSSE serves an SSE-intent request: like streamBypass but flushing after every chunk, and
// releasing the fetch slot at header time (dozens of live streams would starve the route's slots).
func (h *Handler) handleSSE(ctx *fasthttp.RequestCtx) {
	if h.fastClient == nil {
		// ctx.Error wipes headers: attribution goes after; no fetch, source stays "bouine".
		ctx.Error("upstream error: no fast client configured", fasthttp.StatusBadGateway)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("BYPASS"))
		h.applyResponseRewrites(&ctx.Response.Header)
		return
	}

	sf, err := h.doFetchStream(ctx)
	if err != nil {
		if errors.Is(err, ErrFetchShed) {
			h.writeShed503(ctx, "BYPASS")
			return
		}
		writeUpstreamError(ctx, err)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("BYPASS"))
		ctx.SetUserValue(header.XBouineSource, "origin")
		h.applyResponseRewrites(&ctx.Response.Header)
		return
	}

	// Skip bouine attribution headers (anti-spoofing, same rule as streamBypass).
	dst := &ctx.Response.Header
	for k, v := range sf.resp.Header.All() {
		if bytes.Equal(k, []byte(header.XCache)) || bytes.Equal(k, []byte(header.XCacheSourceLegacy)) {
			continue
		}
		dst.AddBytesKV(k, v)
	}
	// AddBytesKV copies raw lines only and does not parse Transfer-Encoding,
	// so a chunked origin would leave the framing field at the fresh response's
	// unset state instead of the origin's — carry the origin's framing like
	// CopyToFastHTTP does on the miss paths (-2, neither CL nor TE, included:
	// it stays unset and the stream writer keeps its chunked default).
	dst.SetContentLength(sf.resp.Header.ContentLength())
	dst.SetCanonical(header.S2b(header.XCache), header.S2b("BYPASS"))
	ctx.SetUserValue(header.XBouineSource, "origin")
	ctx.SetStatusCode(sf.StatusCode)
	h.applyResponseRewrites(dst)

	// Purge at header time — waiting for an endless body would delay invalidation forever.
	if isInvalidatingBytes(ctx.Method()) && sf.StatusCode >= 200 && sf.StatusCode < 400 {
		h.purgeAfterSSEProxy(ctx, sf)
	}

	isHEAD := bytes.Equal(ctx.Method(), []byte("HEAD"))

	if isHEAD {
		releaseStreamFetch(sf)
		return
	}

	if sf.buffered {
		// Non-streaming fetchers (tests) materialize the body up front; serve it directly.
		ctx.Response.SetBodyRaw(takeResponseBody(sf.resp))
		releaseStreamFetch(sf)
		return
	}

	// Release the fetch slot before streaming: concurrent SSE streams must not exhaust route slots.
	h.releaseFetchSlotEarly(sf)

	// Flush after every chunk so each event crosses the pipe as soon as it arrives.
	bodyStream := sf.resp.BodyStream()
	stageBodyStreamWriter(ctx, func(w *bufio.Writer) {
		err := streamCopyFlush(w, bodyStream)
		if err != nil {
			h.logger.Debug("sse stream: body copy error",
				"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
				"error", err)
		}
		releaseStreamFetch(sf)
	})
}

// purgeAfterSSEProxy invalidates cached entries for an invalidating-method request served via SSE:
// invalidateAfterProxyFast's key purge (RFC 9111 §4.4) minus POST storage — streams aren't stored.
func (h *Handler) purgeAfterSSEProxy(ctx *fasthttp.RequestCtx, sf *streamFetchResult) {
	getRI := requestInfoFromCtx(ctx)
	getRI.Method = "GET"
	key := BuildKey(getRI, h.policy)
	h.invalidateKeys(ctx, sf.resp, key)
}

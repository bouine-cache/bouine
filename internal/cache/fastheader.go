package cache

import (
	"bytes"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// evaluateFast runs the RFC 9111 state machine via the shared evaluate, reading request directives
// via zero-alloc Peek and the response gate from pre-parsed object flags — no hit-path parsing.
func evaluateFast(ctx *fasthttp.RequestCtx, obj *api.Object, now time.Time) Disposition {
	method := ctx.Method()
	if !bytes.Equal(method, []byte("GET")) && !bytes.Equal(method, []byte("HEAD")) {
		return Disposition{Decision: Bypass}
	}

	var reqCC Directives
	if rawCC := ctx.Request.Header.Peek(header.CacheControl); len(rawCC) > 0 {
		reqCC = ParseCacheControlBytes(rawCC)
	}

	if !reqCC.NoCache && bytes.Equal(ctx.Request.Header.Peek(header.Pragma), []byte("no-cache")) {
		reqCC.NoCache = true
	}

	return evaluate(obj, reqCC, respGateFromObject(obj), now)
}

// tryConditional304Fast answers client conditionals via Peek; true when a 304 was sent. xCache
// labels X-Cache; result picks the sync CDC cap (ADR-0063 I4); rw applies rewrites, nil if none.
func (h *Handler) tryConditional304Fast(ctx *fasthttp.RequestCtx, obj *api.Object, src api.Source, xCache string, result cacheResult, now time.Time, rw func(*fasthttp.ResponseHeader)) bool {
	inm := ctx.Request.Header.Peek(header.IfNoneMatch)
	if len(inm) > 0 {
		if obj.ETag != "" && etagMatch(string(inm), obj.ETag) {
			h.write304Fast(ctx, obj, src, xCache, result, now, rw)
			return true
		}
		return false
	}
	ims := ctx.Request.Header.Peek(header.IfModifiedSince)
	if len(ims) > 0 {
		imsTime := parseHTTPDate(string(ims))
		if imsTime.IsZero() {
			return false
		}
		if !obj.LastModified.IsZero() && !obj.LastModified.After(imsTime) {
			h.write304Fast(ctx, obj, src, xCache, result, now, rw)
			return true
		}
		if obj.LastModified.IsZero() {
			if d := obj.Header.Get(header.Date); d != "" {
				if dt := parseHTTPDate(d); !dt.IsZero() && !dt.After(imsTime) {
					h.write304Fast(ctx, obj, src, xCache, result, now, rw)
					return true
				}
			}
		}
	}
	return false
}

// write304Fast writes the 304 head via SetCanonical. Under sync it carries the same synthesized CDC
// cap as the 200 serve (ADR-0063 I4; RFC 9111 §4.3.4: an uncapped 304 re-freshens downstream).
func (h *Handler) write304Fast(ctx *fasthttp.RequestCtx, obj *api.Object, src api.Source, xCache string, result cacheResult, now time.Time, rw func(*fasthttp.ResponseHeader)) {
	if obj.ETag != "" {
		ctx.Response.Header.SetCanonical(header.S2b(header.ETag), header.S2b(obj.ETag))
	}
	if result == cacheStale {
		ctx.Response.Header.SetCanonical(header.S2b(header.Warning), header.S2b(`110 - "Response is Stale"`))
	}
	if h.syncCDC {
		var cdcBuf [80]byte
		ctx.Response.Header.SetCanonical(header.S2b(header.CDNCacheControl),
			appendServeCDCDirectives(cdcBuf[:0], obj, now, result))
	}
	ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b(xCache))
	setSourceUserValue(ctx, src)
	ctx.SetStatusCode(fasthttp.StatusNotModified)
	if rw != nil {
		rw(&ctx.Response.Header)
	}
}

// hasRangeHeader reports a Range header via zero-alloc Peek.
func hasRangeHeader(ctx *fasthttp.RequestCtx) bool {
	return len(ctx.Request.Header.Peek(header.Range)) > 0
}

// setSourceUserValue records the served source on XBouineSource for metrics, skipping the store
// when empty (bouine-synthesized). String literals box into any for free — hits stay zero-alloc.
func setSourceUserValue(ctx *fasthttp.RequestCtx, src api.Source) {
	switch src {
	case api.SourceHot:
		ctx.SetUserValue(header.XBouineSource, "hot")
	case api.SourceWarm:
		ctx.SetUserValue(header.XBouineSource, "warm")
	case api.SourcePeer:
		ctx.SetUserValue(header.XBouineSource, "peer")
	case api.SourceOrigin:
		ctx.SetUserValue(header.XBouineSource, "origin")
	case api.SourceBouine:
		ctx.SetUserValue(header.XBouineSource, "bouine")
	}
}

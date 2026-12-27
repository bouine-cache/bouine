package cache

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// streamBufPool reuses bytes.Buffers for tee-ing origin bodies to the store; buffers over 1 MiB
// are discarded so the pool never pins oversized ones.
var streamBufPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

const maxStreamBufRetain = 1 << 20

// streamChunkPool recycles the 32 KiB read scratch (fixed-size, fully overwritten per Read — no
// reset needed). One alloc per fill was pure churn on the rc1 5krps profile (10.95 GB/30 min).
var streamChunkPool = sync.Pool{
	New: func() any { return new([streamChunkSize]byte) },
}

// streamFetchResult carries the origin response state needed to stream
// the body to the client while concurrently buffering it for the cache.
// When buffered is true, the body is already in resp.Body() (the client
// doesn't support streaming) and callers should use the buffered path.
type streamFetchResult struct {
	resp       *fasthttp.Response // open stream (or buffered); nil on the upstream-fallback path
	req        *fasthttp.Request  // for release after stream
	sem        chan struct{}      // semaphore to release after stream
	span       tracing.Span       // ended by releaseStreamFetch, the funnel every exit path takes
	body       []byte             // upstream-fallback body; empty on the FastClient paths
	Header     headerLookup
	StatusCode int
	buffered   bool // true when resp.BodyStream() is nil (test clients)
	// Delay: request-send → response-headers (RFC 9111 §4.2.3 response_delay), feeding the
	// corrected initial age. Zero on the upstream-fallback path.
	Delay time.Duration
}

// streamFetchResultPool recycles streamFetchResult structs across miss-path fetches. The struct
// is a transient request-scoped container — never stored in the cache, never key-derived. All
// reference fields are nil'd in releaseStreamFetch before the struct returns to the pool, so a
// reused struct never aliases a released fasthttp response, an ended span, or a stored body.
var streamFetchResultPool = sync.Pool{
	New: func() any { return &streamFetchResult{} },
}

// acquireStreamFetchResult returns a zeroed streamFetchResult from the pool.
func acquireStreamFetchResult() *streamFetchResult {
	return streamFetchResultPool.Get().(*streamFetchResult)
}

// inflightStream tracks an in-progress streaming fetch so singleflight followers wait for the
// leader's buffered result instead of a duplicate origin fetch.
type inflightStream struct {
	done   chan struct{} // closed when the fetch finished or shed
	stored chan struct{} // closed when the fill settled in the store (ADR-0066)
	res    fetchResult   // set by leader before closing done; Err set on failure/shed
	// stored closes when the fill settled in the store (leader's store attempt, or its verdict
	// when nothing is stored — error, shed, SSE, oversize, non-cacheable, incomplete). Fill-flight
	// followers (ADR-0066) wait on stored then re-enter the pipeline; byte-handoff followers keep
	// waiting on done. Every done-closing path closes stored exactly once (pinned by
	// TestFetchAndStore_FillFollowerTerminatesForEachVerdict). followers: parked-follower count,
	// written under the shard lock pre-publication, read atomically by the leader.
	followers atomic.Int32
}

// newInflightStream returns a fresh stream; leader paths close both channels per verdict.
func newInflightStream() *inflightStream {
	return &inflightStream{
		done:   make(chan struct{}),
		stored: make(chan struct{}),
	}
}

// doFetchStream starts an origin fetch with body streaming enabled (StreamBody=true): headers
// read here, the body inside a SetBodyStreamWriter during WriteTo. Non-streaming clients set
// buffered. The semaphore and pools are released inside the stream writer (streaming) or by the
// caller (buffered).
func (h *Handler) doFetchStream(ctx *fasthttp.RequestCtx) (*streamFetchResult, error) {
	if h.fastClient == nil {
		if h.upstream != nil {
			// Upstream fallback (#598): Upstream (the staticfile handler) wired without FastClient.
			// fully buffered in a scratch ctx; resp stays nil, tolerated by the buffered branch.
			res := h.fetchViaUpstream(ctx)
			if res.Err != nil {
				return nil, res.Err
			}
			sf := acquireStreamFetchResult()
			sf.StatusCode = res.StatusCode
			sf.Header = res.Header
			sf.buffered = true
			sf.body = res.Body
			return sf, nil
		}
		return nil, ErrNoFastClient
	}
	// Span context from the middleware, never the RequestCtx; the span ends in releaseStreamFetch.
	spanCtx, span := tracing.StartOriginSpan(
		tracing.SpanContextFromRequest(ctx),
		ctx.Method(), ctx.Path(), h.poolName, h.routeName,
	)

	if err := h.acquireFetchSlot(); err != nil {
		span.End()
		return nil, err
	}

	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	resp.StreamBody = true

	req.Header.SetMethodBytes(ctx.Method())
	req.SetRequestURIBytes(h.originURI(ctx.RequestURI()))
	req.Header.SetHostBytes(ctx.Host())
	for k, v := range ctx.Request.Header.All() {
		req.Header.AddBytesKV(k, v)
	}
	// Normalize AE to the bucket token so the stored variant matches the key's bucket claim
	// (rewriteOutboundAE); harmless on the never-storing SSE-only branch.
	h.rewriteOutboundAE(&req.Header)
	// Client-identity headers (#769) on the outbound copy only — never the ctx, so the keys and the
	// stored RequestInfo stay untouched.
	h.applyForwardedCtx(&req.Header, ctx)
	// The pooled request outlives the handler on streaming paths, so the body is copied into a
	// request-owned slice — the ctx's buffer is reused for the next request on the conn.
	if body := ctx.Request.Body(); len(body) > 0 {
		bodyCopy := make([]byte, len(body))
		copy(bodyCopy, body)
		req.SetBodyRaw(bodyCopy)
	}
	tracing.InjectFastHTTP(spanCtx, req)

	// Deadline fetch (FastClient.DoDeadline): enforced on production transports via kernel
	// via kernel connection deadlines. The old WithCancel + time.AfterFunc never reached production
	// connection deadlines. The old WithCancel path never reached production transports —
	// stream, bounding header + body per the fetch_timeout contract.
	fetchStart := time.Now()
	if err := h.doFastFetch(req, resp); err != nil {
		fasthttp.ReleaseRequest(req)
		fasthttp.ReleaseResponse(resp)
		<-h.fetchSem
		tracing.RecordError(span, err)
		span.End()
		return nil, fmt.Errorf("origin fetch: %w", err)
	}

	if h.maxResponseBytes > 0 {
		if cl := resp.Header.ContentLength(); cl > 0 && int64(cl) > h.maxResponseBytes {
			fasthttp.ReleaseRequest(req)
			fasthttp.ReleaseResponse(resp)
			<-h.fetchSem
			span.End()
			return nil, fmt.Errorf("upstream response exceeds %d bytes", h.maxResponseBytes)
		}
	}

	sf := acquireStreamFetchResult()
	sf.StatusCode = resp.StatusCode()
	sf.Header = fromFastHTTPHeader(&resp.Header)
	sf.resp = resp
	sf.req = req
	sf.sem = h.fetchSem
	sf.span = span
	sf.buffered = !resp.IsBodyStream()
	sf.Delay = time.Since(fetchStart)
	sf.body = nil

	return sf, nil
}

// releaseStreamFetch cleans up pooled resources: after full body consumption (streaming) or
// immediately (buffered). All reference fields are nil'd after release so the struct is idempotent
// to release and safe to recycle through streamFetchResultPool — a reused struct never aliases a
// released fasthttp response, an ended span, or a stored body.
func releaseStreamFetch(sf *streamFetchResult) {
	if sf.resp != nil {
		_ = sf.resp.CloseBodyStream()
		fasthttp.ReleaseRequest(sf.req)
		fasthttp.ReleaseResponse(sf.resp)
		sf.resp = nil
		sf.req = nil
	}
	if sf.sem != nil {
		<-sf.sem
		sf.sem = nil
	}
	// The span ends here for both modes; End is idempotent, the nil guard covers no-span results.
	if sf.span != nil {
		sf.span.End()
		sf.span = nil
	}
	sf.Header = headerLookup{}
	sf.body = nil
	sf.StatusCode = 0
	sf.buffered = false
	sf.Delay = 0
	streamFetchResultPool.Put(sf)
}

// releaseFetchSlotEarly returns the fetch slot while the origin connection stays open (SSE): a live
// stream buffers nothing, so holding the slot (concurrency × maxResponseBytes of memory) would let
// a few dozen streams starve the route. The nil guard makes releaseStreamFetch skip it.
func (h *Handler) releaseFetchSlotEarly(sf *streamFetchResult) {
	if sf.sem != nil {
		<-sf.sem
		sf.sem = nil
	}
}

// streamChunkSize bounds the per-stream scratch; SSE events are small and flush immediately.
const streamChunkSize = 32 * 1024

// stageBodyStreamWriter installs sw as the streamed response body while keeping
// the staged Content-Length. fasthttp's SetBodyStreamWriter resets the response
// to chunked framing (ContentLength -1): for responses whose length the origin
// declared, that silently rewrites the client contract (a Content-Length fill
// becomes Transfer-Encoding: chunked) and pays the chunk framing plus a
// terminator write on every response. Restoring the declared length keeps
// identity framing; genuinely unknown lengths (SSE, compressed fills, chunked
// origins: ContentLength < 0) stay chunked.
func stageBodyStreamWriter(ctx *fasthttp.RequestCtx, sw fasthttp.StreamWriter) {
	cl := ctx.Response.Header.ContentLength()
	ctx.Response.SetBodyStreamWriter(sw)
	if cl >= 0 {
		ctx.Response.Header.SetContentLength(cl)
	}
}

// streamCopyFlush copies r into w, flushing after every write so each event crosses the
// SetBodyStreamWriter pipe immediately — without it the 4 KiB bufio buffer batches them.
func streamCopyFlush(w *bufio.Writer, r io.Reader) error {
	// Pooled as an array pointer: Put would otherwise box (allocate) a slice header per response.
	cp := streamChunkPool.Get().(*[streamChunkSize]byte)
	defer streamChunkPool.Put(cp)
	buf := cp[:]
	for {
		n, readErr := r.Read(buf)
		if n > 0 {
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				return writeErr
			}
			if err := w.Flush(); err != nil {
				return err
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return nil
			}
			return readErr
		}
	}
}

// streamBypass streams the origin response to the client without buffering (BYPASS). A dispatched
// fetch is attributed to the origin; the shed 503 and no-client 502 keep the "bouine" source
func (h *Handler) streamBypass(ctx *fasthttp.RequestCtx, xCacheHeader string) {
	if h.fastClient == nil {
		// Upstream fallback (issue #598): a cached-static-route handler
		// is wired with Upstream (the staticfile handler) and no
		// FastClient. Run the upstream handler in-process: its response
		// is already in ctx.Response, so only the attribution headers
		// and rewrites remain. The origin-bound URI is applied in place
		// first (see handleBypassFast).
		if h.upstream != nil {
			if u := h.originURI(ctx.RequestURI()); !bytes.Equal(u, ctx.RequestURI()) {
				ctx.Request.SetRequestURIBytes(u)
			}
			h.upstream(ctx)
			ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b(xCacheHeader))
			ctx.SetUserValue(header.XBouineSource, "origin")
			h.applyResponseRewrites(&ctx.Response.Header)
			return
		}
		// ctx.Error resets the response — attribution headers after. No fetch dispatched, so the
		// source stays "bouine".
		ctx.Error("upstream error: no fast client configured", fasthttp.StatusBadGateway)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b(xCacheHeader))
		h.applyResponseRewrites(&ctx.Response.Header)
		return
	}
	sf, err := h.doFetchStream(ctx)
	if err != nil {
		if errors.Is(err, ErrFetchShed) {
			h.writeShed503(ctx, xCacheHeader)
			return
		}
		writeUpstreamError(ctx, err)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b(xCacheHeader))
		ctx.SetUserValue(header.XBouineSource, "origin")
		h.applyResponseRewrites(&ctx.Response.Header)
		return
	}

	// Copy origin headers, skipping bouine attribution headers.
	dst := &ctx.Response.Header
	for k, v := range sf.resp.Header.All() {
		if bytes.Equal(k, []byte(header.XCache)) || bytes.Equal(k, []byte(header.XCacheSourceLegacy)) {
			continue
		}
		dst.AddBytesKV(k, v)
	}
	// AddBytesKV copies raw lines only: it parses a Content-Length line but
	// leaves the framing field untouched for chunked/length-unknown origins
	// (Transfer-Encoding is not special-cased), so the fresh response's unset
	// state would survive into the stream staging. Carry the origin's framing
	// like CopyToFastHTTP does for the miss paths (-2, neither CL nor TE,
	// included: it stays unset and the stream writer keeps its chunked
	// default, matching main).
	dst.SetContentLength(sf.resp.Header.ContentLength())
	dst.SetCanonical(header.S2b(header.XCache), header.S2b(xCacheHeader))
	ctx.SetUserValue(header.XBouineSource, "origin")
	ctx.SetStatusCode(sf.StatusCode)
	h.applyResponseRewrites(dst)

	isHEAD := bytes.Equal(ctx.Method(), []byte("HEAD"))

	if isHEAD {
		releaseStreamFetch(sf)
		return
	}

	if sf.buffered {
		// Client doesn't support streaming — take ownership of the body
		// buffer instead of copying it into the ctx's own buffer. BYPASS
		// bodies are never stored, so the pool-slack concern doesn't
		// apply, and the release path drops the response's copy
		// immediately (peak in-flight body memory is halved).
		ctx.Response.SetBodyRaw(takeResponseBody(sf.resp))
		releaseStreamFetch(sf)
		return
	}

	// Small known-length bodies (the dominant bypass shape: tiny no-store
	// API responses): read the stream once and serve buffered with identity
	// framing. This skips the SetBodyStreamWriter + per-chunk flush +
	// chunked-encode/decode round trip (and, on the metrics tail, the
	// stream-consume) per request — one read, one write, exact Content-Length.
	// Event-stream responses keep the streaming shape whatever their length
	// so progressive delivery survives, and larger bodies stream as before;
	// bypass bodies are never stored, so the buffer is purely transient.
	if !header.IsEventStreamContentType(sf.resp.Header.Peek(header.ContentType)) {
		if cl := sf.resp.Header.ContentLength(); cl >= 0 && cl <= bypassBufferMaxBytes {
			body := make([]byte, cl)
			n, readErr := io.ReadFull(sf.resp.BodyStream(), body)
			body = body[:n]
			if readErr != nil && readErr != io.ErrUnexpectedEOF && readErr != io.EOF {
				h.logger.Debug("stream bypass: buffered body read error",
					"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
					"error", readErr)
			}
			// Partial reads deliver what arrived (the same truncated
			// body the streaming path would deliver); the declared
			// Content-Length is reset to the bytes actually held so
			// the framing always matches the body.
			ctx.Response.SetBodyRaw(body)
			ctx.Response.Header.SetContentLength(n)
			releaseStreamFetch(sf)
			return
		}
	}

	// Flush per chunk so events and small bodies deliver immediately instead of batching.
	bodyStream := sf.resp.BodyStream()
	stageBodyStreamWriter(ctx, func(w *bufio.Writer) {
		if writeErr := streamCopyFlush(w, bodyStream); writeErr != nil {
			h.logger.Debug("stream bypass: body copy error",
				"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
				"error", writeErr)
		}
		releaseStreamFetch(sf)
	})
}

// bypassBufferMaxBytes bounds the small-known-length bypass body that is
// served buffered instead of through the stream writer. 256 KiB covers the
// overwhelmingly common no-store response sizes while keeping the transient
// buffer memory bounded (concurrent bypasses × threshold) inside the fetch
// budget; anything larger keeps the streaming path.
const bypassBufferMaxBytes = 256 << 10

// streamMiss fetches the origin response, streaming it to the client while buffering for storage;
// singleflight: the leader streams, followers wait for the buffered result.
//
//nolint:gocyclo,funlen // 16 branches / 51 statements: SSE/unshareable + upstream-fallback cacheability branches mirror the FastClient paths; splitting them would hide the symmetry
func (h *Handler) streamMiss(
	ctx *fasthttp.RequestCtx,
	primaryKey api.Key,
	ri RequestInfo,
	inflight *inflightStream,
) {
	sf, err := h.doFetchStream(ctx)
	if err != nil {
		publishInflightErr(inflight, err)
		if errors.Is(err, ErrFetchShed) {
			h.writeShed503(ctx, "MISS")
			// Not a lost re-warm: schedule the bounded background refill (followers got their 503;
			// their 503; the store still gets the object).
			h.triggerShedRefill(ri, primaryKey)
			return
		}
		writeUpstreamError(ctx, err)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
		ctx.SetUserValue(header.XBouineSource, "origin")
		h.applyResponseRewrites(&ctx.Response.Header)
		return
	}

	dst := &ctx.Response.Header
	sf.Header.CopyToFastHTTP(dst)
	// Under sync the origin's CDC lines never reach downstream (ADR-0063 I3); the synthesized cap
	// cap below is authoritative.
	if h.syncCDC {
		removeCDCFamily(dst)
	}
	dst.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
	ctx.SetUserValue(header.XBouineSource, "origin")
	// RFC 9111 §4.2.3/§5.1: compute Age from the corrected initial age — overwrites any origin Age.
	setCorrectedAgeHeader(dst, sf.Header, sf.Delay)
	ctx.SetStatusCode(sf.StatusCode)
	h.applyResponseRewrites(dst)

	isHEAD := bytes.Equal(ctx.Method(), []byte("HEAD"))

	// Non-hinted SSE: stream unbuffered — the buffered fallback would read an endless body to
	// EOF (stalls until fetch_timeout). Bounded by the pre-armed read deadline (ADR-0042).
	if !sf.buffered && !isHEAD && header.IsEventStreamContentType(sf.resp.Header.Peek(header.ContentType)) {
		// Nothing buffered → nothing shareable: release followers at header time (unshareable
		// sentinel so each fetches its own (see fetchAndStore).
		publishStreamUnshareable(inflight)
		h.streamMissNoCache(ctx, sf)
		return
	}

	// Cacheability before the Map build: the pre-check reads raw fasthttp headers (Peek +
	// ParseCacheControlBytes, zero-alloc), so non-cacheable misses never materialize the Map. The
	// upstream-fallback result (#598) evaluates over the buffered Map path.
	var cacheable bool
	var resMap header.Map
	if sf.resp != nil {
		cacheable = h.isResponseCacheableBytes(sf, ri)
		// Under sync the fill cap needs resMap even when operator gates block storage (ADR-0063,
		// to every RFC-cacheable fill (ADR-0063, Fill/MISS row).
		if cacheable || h.syncCDC {
			resMap = sf.Header.ToMap()
		}
	} else {
		resMap = sf.Header.ToMap()
		cacheable = h.isResponseCacheable(sf, ri, resMap)
	}

	// Fill compression (ADR-0075) implies a per-bucket variant even without origin Vary: stamp
	// Vary on the store map and client HERE, before the variant key is computed, so identity
	// clients resolve to their own variant (RFC 9111 §4.1; nginx gzip_vary parity).
	if h.compression != nil && cacheable {
		stampAEDependentVary(&resMap, dst)
	}

	// Sync (ADR-0063): the fill cap must complete at header time — the final TTL is computed once
	// (fillFinalTTL) and threaded to the store as a preset, so cap and stored clock match.
	// Uncacheable-to-shared fills never synthesize (RFC 9111 §5.2.2.5, §5.2.2.7).
	var fillTTL *time.Duration
	if h.syncCDC {
		parsed := newParsedResponse(sf.StatusCode, ri.Header, resMap)
		if parsed.isCacheableWithDefault(h.fp.neg, h.fp.defaultTTL) {
			ttl := h.fillFinalTTLFor(resMap, sf.Delay, parsed, time.Now())
			var cdcBuf [88]byte
			dst.SetCanonical(header.S2b(header.CDNCacheControl),
				appendFillCDCDirectives(cdcBuf[:0], parsed.respCC, originEffectiveMaxAge(parsed.respCC, resMap), ttl))
			fillTTL = &ttl
		}
	}

	if sf.buffered || isHEAD || !cacheable {
		h.streamMissBuffered(ctx, sf, inflight, primaryKey, ri, resMap, isHEAD, cacheable, fillTTL)
		return
	}

	// Fall back to synchronous buffering when the total streaming buffer exceeds the cap (staggered
	// arrivals). Under a simultaneous burst (slow-origin OOMKill), the in-loop check inside
	// teeStreamToClient is the primary defense; the buffered path reads and releases first.
	if h.maxStreamingBufferBytes > 0 && h.streamingBufferBytes.Load() >= h.maxStreamingBufferBytes {
		if h.StreamingFallbackInc != nil {
			h.StreamingFallbackInc.Inc()
		}
		h.streamMissBuffered(ctx, sf, inflight, primaryKey, ri, resMap, isHEAD, cacheable, fillTTL)
		return
	}

	h.streamMissTee(ctx, sf, inflight, primaryKey, ri, resMap, fillTTL)
}

// isResponseCacheable checks whether the origin response should be cached (Map path).
func (h *Handler) isResponseCacheable(sf *streamFetchResult, ri RequestInfo, resMap header.Map) bool {
	parsed := newParsedResponse(sf.StatusCode, ri.Header, resMap)
	cacheable := parsed.isCacheableWithDefault(h.fp.neg, h.fp.defaultTTL)
	if cacheable && !h.allowSetCookie && clientStateInMap(resMap) {
		return false
	}
	if cacheable && h.maxObjectSize > 0 {
		if cl := sf.resp.Header.ContentLength(); cl > 0 && int64(cl) > h.maxObjectSize {
			return false
		}
	}
	return cacheable
}

// isResponseCacheableBytes is isResponseCacheable over raw fasthttp headers, Map-free: mirrors the
// Map path exactly — CDN-CC (RFC 9213), blocking directives, explicit/heuristic freshness,
// negative caching, default-TTL fallback — all via Peek/ParseCacheControlBytes, zero-alloc. Request
// headers (Authorization) still read ri.Header, already materialized on the miss path.
func (h *Handler) isResponseCacheableBytes(sf *streamFetchResult, ri RequestInfo) bool {
	hdr := &sf.resp.Header
	status := sf.StatusCode

	// A 304 answers a conditional, carries no body (RFC 9110 §15.4.5) — never storable from a miss.
	if status == fasthttp.StatusNotModified {
		return false
	}

	// CDN-CC (RFC 9213) needs the joined value — rare, so the Map build is acceptable.
	if cdn := hdr.Peek(header.CDNCacheControl); len(cdn) > 0 {
		return h.isResponseCacheable(sf, ri, sf.Header.ToMap())
	}

	// Multiple CC lines combine per RFC 9110 §5.2; the joined value lives in a stack buffer.
	var ccBuf [512]byte
	ccVal := joinedCacheControlBytes(hdr, &ccBuf)
	respCC := ParseCacheControlBytes(ccVal)
	if h.isBytesBlocked(hdr, respCC, ri, status) {
		return false
	}
	if !h.hasBytesFreshness(hdr, respCC, status) {
		return false
	}
	// Set-Cookie + explicit freshness is gated by allowSetCookie — handled above.
	if h.maxObjectSize > 0 {
		if cl := hdr.ContentLength(); cl > 0 && int64(cl) > h.maxObjectSize {
			return false
		}
	}
	return true
}

// isBytesBlocked mirrors isCacheBlocked over raw bytes: no-store without must-understand, private,
// Vary:*, client-state gate, request Authorization without opt-in, Pragma without freshness.
func (h *Handler) isBytesBlocked(hdr *fasthttp.ResponseHeader, respCC Directives, ri RequestInfo, status int) bool {
	if h.isBlockedByDirectives(hdr, respCC, status) {
		return true
	}
	// Request Authorization without shared-cache opt-in (mirrors isCacheBlocked).
	if ri.Header.Get(header.Authorization) != "" {
		if !respCC.Public && !respCC.MustRevalidate && !respCC.SMaxAgeSet {
			return true
		}
	}
	return isBlockedByPragmaBytes(hdr, respCC)
}

// isBlockedByDirectives covers response-side blocking: no-store without must-understand, private,
// Vary:*, and the handler's client-state gate (Set-Cookie/Set-Login).
func (h *Handler) isBlockedByDirectives(hdr *fasthttp.ResponseHeader, respCC Directives, status int) bool {
	if respCC.NoStore {
		if !respCC.MustUnderstand || !isUnderstoodStatus(status) {
			return true
		}
	}
	if respCC.Private {
		return true
	}
	// Vary:* "always fails to match" (RFC 9111 §4.1) — refused; lines combine (RFC 9110 §5.2).
	var varyBuf [512]byte
	if varyContainsStarBytes(joinedVaryBytes(hdr, &varyBuf)) {
		return true
	}
	// Client-state: the handler gate is stricter than isBlockedByClientState — allowSetCookie=false
	// (default) refuses ANY such response, even explicitly fresh (ADR-0012 / ADR-0067).
	return !h.allowSetCookie && clientStateInFastHTTP(hdr)
}

// isBlockedByPragmaBytes mirrors isBlockedByPragma over raw bytes: Pragma: no-cache blocks only
// without explicit freshness (skipped under CDN-CC, RFC 9213).
func isBlockedByPragmaBytes(hdr *fasthttp.ResponseHeader, respCC Directives) bool {
	if !bytes.Equal(hdr.Peek(header.Pragma), []byte("no-cache")) {
		return false
	}
	return !respCC.MaxAgeSet && !respCC.SMaxAgeSet &&
		len(hdr.Peek(header.Expires)) == 0 &&
		len(hdr.Peek(header.LastModified)) == 0
}

// hasBytesFreshness mirrors isCacheableWithDefault's freshness half over raw bytes: explicit
// freshness, heuristics (RFC 9111 §4.2.2), no-cache+validator (§5.2.2.4/§3), negative caching,
// and the default-TTL fallback for heuristically-cacheable statuses.
func (h *Handler) hasBytesFreshness(hdr *fasthttp.ResponseHeader, respCC Directives, status int) bool {
	if respCC.MaxAgeSet || respCC.SMaxAgeSet {
		return true
	}
	if exp := hdr.Peek(header.Expires); len(exp) > 0 && !parseHTTPDate(string(exp)).IsZero() {
		return true
	}
	// Heuristic: Last-Modified + cacheable status (or CC public) — RFC 9111 §4.2.2.
	if len(hdr.Peek(header.LastModified)) > 0 &&
		(isHeuristicStatus(status) || respCC.Public) {
		return true
	}
	// Validator-bearing no-cache storable at zero freshness (RFC 9111 §5.2.2.4 reuse, §3 storage).
	if respCC.NoCache && len(hdr.Peek(header.ETag)) > 0 && isHeuristicStatus(status) {
		return true
	}
	if h.fp.neg.Cacheable(status) {
		return true
	}
	// Default-TTL fallback: heuristically-cacheable statuses only (mirrors isCacheableWithDefault).
	return h.fp.defaultTTL > 0 && isHeuristicStatus(status)
}

// joinedCacheControlBytes returns the effective CC value: all lines joined ", " per RFC 9110 §5.2.
// Single line = zero-copy Peek; multi-line appends into the caller's buffer (stack ≤ 512 B).
func joinedCacheControlBytes(hdr *fasthttp.ResponseHeader, buf *[512]byte) []byte {
	all := hdr.PeekAll(header.CacheControl)
	switch len(all) {
	case 0:
		return nil
	case 1:
		return all[0]
	}
	// The first line may be empty and still contributes a list element (RFC 9110 §5.2).
	joined := buf[:0]
	joined = append(joined, all[0]...)
	for _, v := range all[1:] {
		joined = append(joined, ',', ' ')
		joined = append(joined, v...)
	}
	return joined
}

// joinedVaryBytes returns the effective Vary: all lines joined ", " (RFC 9110 §5.2) so a "*"
// any line is visible; single line = Peek, multi-line joins into the caller's buffer.
func joinedVaryBytes(hdr *fasthttp.ResponseHeader, buf *[512]byte) []byte {
	all := hdr.PeekAll(header.Vary)
	switch len(all) {
	case 0:
		return nil
	case 1:
		return all[0]
	}
	// The first line may be empty and must not short-circuit the join (RFC 9110 §5.2).
	joined := buf[:0]
	joined = append(joined, all[0]...)
	for _, v := range all[1:] {
		joined = append(joined, ',', ' ')
		joined = append(joined, v...)
	}
	return joined
}

// varyContainsStarBytes reports a "*" token in a raw Vary value (RFC 9111 §4.1) — byte mirror of
// varyContainsStar: split on commas, trim OWS, compare "*".
func varyContainsStarBytes(vary []byte) bool {
	for len(vary) > 0 {
		// Find the end of this comma-separated field.
		end := 0
		for end < len(vary) && vary[end] != ',' {
			end++
		}
		token := vary[:end]
		// Trim leading and trailing OWS.
		for len(token) > 0 && (token[0] == ' ' || token[0] == '\t') {
			token = token[1:]
		}
		for len(token) > 0 && (token[len(token)-1] == ' ' || token[len(token)-1] == '\t') {
			token = token[:len(token)-1]
		}
		if len(token) == 1 && token[0] == '*' {
			return true
		}
		if end < len(vary) {
			end++ // skip the comma
		}
		vary = vary[end:]
	}
	return false
}

// joinedVary returns the stored Map's joined Vary (RFC 9110 §5.2): list-based, so split lines
// are one value. Get (first line only) once dropped later lines and collapsed distinct variants,
// serving one market's body to another. Single line returns the stored value directly.
func joinedVary(h header.Map) string {
	return h.GetAll(header.Vary)
}

// effectiveVary returns the Vary the variant key is built from: the response's joined Vary unioned
// with the route's include_headers (an include header keys variants exactly as if origin-listed —
// never a replacement). Stored as VaryValue/VaryKey — hit path, fast path, and peer gates need no
// changes. Nil policy / empty list = zero-alloc passthrough. Absent response Vary + non-empty
// include list = the list itself (absent header hashes empty, RFC 9111 Vary semantics). Store
// paths never emit "*" (validation rejects it; isCacheBlocked refuses Vary:*) — except the 304
// path, which runs pre-gate and MergeHeaders304 copies Vary wholesale: a "*" union is fail-safe
// downstream (every constructor returns primary; refreshFrom304 blanks VaryKey) — failed hits
// until re-fetch, never a wrong body. Synthetic cookie fields (#768, #870) union the same way.
func effectiveVary(h header.Map, policy *KeyPolicy) string {
	joined := joinedVary(h)
	if (policy == nil || len(policy.includeHeaders) == 0) && !policy.hasCookieKeying() {
		return joined
	}
	// Sorted/deduped so VaryValue/VaryKey stay byte-identical across store sites and cluster nodes;
	fields := make([]string, 0, strings.Count(joined, ",")+1+len(policy.includeHeaders)+2)
	if joined != "" {
		for f := range strings.SplitSeq(joined, ",") {
			fields = append(fields, strings.TrimSpace(strings.ToLower(f)))
		}
	}
	fields = append(fields, policy.includeHeaders...)
	if policy.hasCookiePresence() {
		fields = append(fields, cookiePresenceField)
	}
	if policy.hasCookieValues() {
		fields = append(fields, cookieValuesField)
	}
	sort.Strings(fields)
	uniq := fields[:0]
	for i, f := range fields {
		if i == 0 || f != fields[i-1] {
			uniq = append(uniq, f)
		}
	}
	return strings.Join(uniq, ", ")
}

// streamMissBuffered handles the non-streaming fallback: no client body streaming, HEAD, or a
// non-cacheable response. The body is already in resp.Body().
//
//nolint:gocyclo,funlen // 16 branches / 85 lines: Vary-variant storage branches mirror the store path; splitting would hide the ownership rules
func (h *Handler) streamMissBuffered(
	ctx *fasthttp.RequestCtx,
	sf *streamFetchResult,
	inflight *inflightStream,
	primaryKey api.Key,
	ri RequestInfo,
	resMap header.Map,
	isHEAD, cacheable bool,
	fillTTL *time.Duration,
) {
	// Check body size against maxResponseBytes (Content-Length may not
	// have been available). The upstream-fallback result (issue #598)
	// has no raw response; its body size was already bounded by
	// fetchViaUpstream's conversion.
	if h.maxResponseBytes > 0 && sf.resp != nil && int64(len(sf.resp.Body())) > h.maxResponseBytes {
		inflight.res = fetchResult{Err: fmt.Errorf("upstream response exceeds %d bytes", h.maxResponseBytes)}
		close(inflight.done)
		close(inflight.stored)
		ctx.Error("upstream error", fasthttp.StatusBadGateway)
		ctx.Response.Header.SetCanonical(header.S2b(header.XCache), header.S2b("MISS"))
		ctx.SetUserValue(header.XBouineSource, "origin")
		h.applyResponseRewrites(&ctx.Response.Header)
		releaseStreamFetch(sf)
		return
	}

	// Body ownership: when the response will be stored, copy into an
	// exact-size slice so the hot tier does not pin fasthttp's doubling
	// slack for the object's lifetime. When it will never be stored
	// (non-cacheable miss), steal the buffer via SwapBody: the body is
	// transient (written to this client and released singleflight
	// followers) and the steal removes a full-body memcpy plus halves
	// peak in-flight body memory. The upstream-fallback result (issue
	// #598) has no raw response; its body is already an exact-size,
	// independently-owned copy produced by upstreamFetchResult, and it
	// travels on the streamFetchResult body field below.
	// The upstream-fallback body and the cacheable copy below are
	// exact-size, cache-owned slices the store may alias (PutOwned); the
	// stolen buffer is neither, so it keeps the cloning Put.
	bodyOwned := sf.resp == nil || cacheable
	var body []byte
	switch {
	case sf.resp == nil:
		body = sf.body
	case cacheable:
		body = make([]byte, len(sf.resp.Body()))
		copy(body, sf.resp.Body())
	default:
		body = takeResponseBody(sf.resp)
	}

	// Owned header.Map: followers read res.Header after close(done),
	// concurrently with releaseStreamFetch returning the pooled response
	// to its sync.Pool (see teeStreamToClient for the same fix), and — on
	// the cacheable path — concurrently with buildObject mutating resMap
	// below (obj.Header = resMap: SetEntryRaw, Del, Set stamp the stored
	// object after close(done)). When at least one follower parked on
	// this stream, publish a detached clone and keep the mutable
	// original for storage — the same ownership split collapsedFetch
	// applies with ownedClone. With no followers there is exactly one
	// reader (this caller, before buildObject runs), so the Map is
	// reused as-is and the benchmark's miss-path alloc budget is
	// unchanged. Non-cacheable misses arrive with a zero Map (streamMiss
	// skipped the build), so build one here: 2 allocs, never-stored
	// path only, and the object-build mutations below never happen for
	// it.
	owned := resMap
	if owned.Len() == 0 {
		owned = sf.Header.ToMap()
	} else if inflight.followers.Load() > 0 {
		owned = owned.Clone()
	}
	res := fetchResult{
		StatusCode: sf.StatusCode,
		Header:     fromHeaderMap(owned),
		Body:       body,
		Delay:      sf.Delay,
		bodyOwned:  bodyOwned,
	}
	publishFillVerdict(inflight, res, res.Header)
	// stored closes at function exit: after the store attempt below on
	// the cacheable path (covering the maxObjectSize early return and
	// the variant-slot-refusal return via this defer), and immediately
	// after the release on the non-cacheable path — nothing will be
	// stored, so the settlement verdict is already final.
	defer close(inflight.stored)

	// A complete, well-formed response that refuses shared storage by
	// its own directives (no-store/private) settles this fill with
	// nothing usable for any follower — now and, unless the origin
	// changes its mind, on every refill. Memoize the key so subsequent
	// anonymous cold include-free misses skip the fill flight and fetch
	// their own immediately instead of parking on fills that provably
	// store nothing (ADR-0066 amendment #2). HEAD-led fills are
	// excluded: they store nothing by method, not by origin policy.
	// Directive-driven only — errors, caps, and client-state responses
	// keep the settle-then-stagger flow (see refusesSharedStorage).
	// Only a request that was itself eligible to share flights may arm
	// the memo (collapseDenied complement): a cookied or authorized
	// request's no-store response is not evidence about the anonymous
	// population's storage policy — origins vary Cache-Control by
	// request state, and anonymous collapse behavior stays driven by
	// anonymous evidence (the same refusal ADR-0052/0054 make for
	// content, applied to the memo's control-plane signal).
	if !cacheable && !isHEAD && !collapseDenied(ri) && h.responseRefusesSharedStorage(sf) {
		h.unstorableMemo.note(primaryKey)
	}

	// Origin fetch complete (body owned above, headers detached into res):
	// the fetch-semaphore slot and the pooled origin response go back now,
	// before the store admission — shard-lock store work must never extend
	// the fetch-queue wait.
	releaseStreamFetch(sf)

	// Fill-path edge compression on the buffered path
	// (docs/plans/edge-compression.md): the body is already fully
	// buffered here, so compression is a one-shot writer pass. The
	// eligibility gates are the same as the streaming path's header-time
	// decision. When active, res.Body is replaced by the compressed
	// bytes, res.Header becomes a detached (mutated) clone of resMap so
	// the published verdict and the stored object both carry
	// Content-Encoding, and the client response mirrors it.
	if cacheable && !isHEAD && h.compression != nil {
		if h.compressBufferedFill(ctx, ri, resMap, &res) {
			resMap = res.Header.hdr
		}
	}

	if !isHEAD {
		ctx.Response.SetBodyRaw(res.Body)
	}

	if cacheable && !isHEAD {
		if h.maxObjectSize > 0 && int64(len(res.Body)) > h.maxObjectSize {
			return
		}
		storeKey := primaryKey
		if vary := effectiveVary(resMap, h.policy); vary != "" {
			storeKey = VariantKey(primaryKey, vary, ri.Header, h.policy)
			if storeKey != primaryKey {
				if !h.reserveVariantSlot(ctx, primaryKey, storeKey) {
					return
				}
			}
		}
		obj := h.storeStreamedObject(ctx, storeKey, primaryKey, ri, res, resMap, fillTTL)
		if storeKey != primaryKey {
			// The primary-key entry is the metadata-only Vary resolver
			// (ADR-0068, #824) — buildResolver blanks the VaryKey the
			// previous ad-hoc clone left set here.
			primaryObj := buildResolver(obj, primaryKey)
			h.storeObject(ctx, primaryKey, primaryObj, ri, false, 0, false)
			h.forwardToOwnerIfRemote(ctx, primaryObj)
		}
	}
}

// takeResponseBody takes ownership of resp's body (SwapBody) leaving resp empty for immediate pool
// release. The returned slice is immutable-shared (client + followers only read) and must NOT be
// stored: SwapBody returns fasthttp's pooled buffer with doubling-growth slack, which the hot tier
// would pin for the object's lifetime (TestFetchStoresRightSizedBody). Halves peak in-flight body
// memory for transient bodies and removes a full-body memcpy; steady-state allocs unchanged.
// Precondition: fasthttp's client read path produced the body (SwapBody drops SetBodyRaw bodies).
func takeResponseBody(resp *fasthttp.Response) []byte {
	if resp == nil {
		return nil
	}
	return resp.SwapBody(nil)
}

// compressBufferedFill applies edge compression on the buffered miss path (edge-compression.md):
// when every gate passes, res.Body becomes compressed, resMap gains Content-Encoding and a
// corrected Content-Length, and the client header mirrors both — serve and store see the same
// compressed variant under the existing variant key. Gates (all before any work): identity-encoded;
// no client-state/Authorization (BREACH, T25); not SSE; allow-listed Content-Type; compressible
// and allowed bucket; size within [minSize, maxSize]; actually shrinks.
func (h *Handler) compressBufferedFill(
	ctx *fasthttp.RequestCtx,
	ri RequestInfo,
	resMap header.Map,
	res *fetchResult,
) bool {
	p := h.compression
	if len(resMap.Get(header.ContentEncoding)) > 0 {
		return false
	}
	if carriesClientState(res.Header) || ri.Header.Has(header.Authorization) {
		return false
	}
	ct := resMap.Get(header.ContentType)
	if header.IsEventStreamContentType([]byte(ct)) {
		return false
	}
	if !p.allowsContentType(ct) {
		return false
	}
	bucket := "identity"
	if h.policy == nil || !h.policy.verbatimEncoding() {
		bucket = encodingBucket(ri.Header.Get(header.AcceptEncoding))
	}
	if bucket == "identity" || !p.allowsCoding(bucket) {
		return false
	}
	raw := int64(len(res.Body))
	if raw < p.minSize || (p.maxSize > 0 && raw > p.maxSize) {
		return false
	}
	compressed, ok := compressBytes(bucket, res.Body)
	if !ok {
		return false
	}
	res.Body = compressed
	res.bodyOwned = true
	// Mutate a DETACHED clone: res.Header wraps resMap by value — in-place insertion would leave it
	// pre-insert lengths (out-of-range reads). The caller adopts the new map from res.Header.
	m := resMap.Clone()
	m.Set(header.ContentEncoding, bucket)
	var clBuf [16]byte
	m.Set(header.ContentLength, string(strconv.AppendInt(clBuf[:0], int64(len(compressed)), 10)))
	res.Header = fromHeaderMap(m)
	dst := &ctx.Response.Header
	dst.SetCanonical(header.S2b(header.ContentEncoding), header.S2b(bucket))
	dst.SetContentLength(len(compressed))
	return true
}

// streamMissTee: the streaming cacheable path — tee the origin body to client + store buffer
// SetBodyStreamWriter.
func (h *Handler) streamMissTee(
	ctx *fasthttp.RequestCtx,
	sf *streamFetchResult,
	inflight *inflightStream,
	primaryKey api.Key,
	ri RequestInfo, resMap header.Map, fillTTL *time.Duration,
) {
	storeKey := primaryKey
	if vary := effectiveVary(resMap, h.policy); vary != "" {
		storeKey = VariantKey(primaryKey, vary, ri.Header, h.policy)
		if storeKey != primaryKey {
			if !h.reserveVariantSlot(ctx, primaryKey, storeKey) {
				// Variant overflow: nothing buffered — release followers at header time.
				publishStreamUnshareable(inflight)
				h.streamMissNoCache(ctx, sf)
				return
			}
		}
	}

	// Fill compression: decided once at header time (identity, route allows, compressible bucket,
	// Content-Type); min/max gates enforce against the running raw total in the loop and at settle.
	// and at settle. When active the client gets Content-Encoding, no Content-Length (chunked).
	var fc *fillCompressor
	if h.compression != nil {
		fc = h.maybeStartFillCompression(&ctx.Response.Header, sf, ri)
	}

	finalStoreKey := storeKey
	bodyStream := sf.resp.BodyStream()
	// With compression the store bytes live in fc.buf (the compressed copy is the only buffered
	// one); the tee is pointed there and buf stays empty for the pool return.
	buf := streamBufPool.Get().(*bytes.Buffer)
	buf.Reset()

	stageBodyStreamWriter(ctx, func(w *bufio.Writer) {
		h.teeStreamToClientCompress(w, bodyStream, buf, sf, inflight, finalStoreKey, primaryKey, ri, resMap, fillTTL, fc)
	})
}

// maybeStartFillCompression decides at header time on a streaming fill; mutates dst to carry
// Content-Encoding and drop Content-Length when active. nil when unconfigured, already encoded,
// client-state/authorized (BREACH, T25), SSE, or ineligible bucket/Content-Type.
func (h *Handler) maybeStartFillCompression(dst *fasthttp.ResponseHeader, sf *streamFetchResult, ri RequestInfo) *fillCompressor {
	p := h.compression
	// Origin already encoded: passthrough stays passthrough.
	if len(sf.resp.Header.Peek(header.ContentEncoding)) > 0 {
		return nil
	}
	// Client-state / authorized responses are never compressed (BREACH-class oracle, T25).
	if carriesClientState(fromFastHTTPHeader(&sf.resp.Header)) || ri.Header.Has(header.Authorization) {
		return nil
	}
	// SSE is never compressed (and streams unbuffered on its own path).
	if header.IsEventStreamContentType(sf.resp.Header.Peek(header.ContentType)) {
		return nil
	}
	ct := string(sf.resp.Header.Peek(header.ContentType))
	if !p.allowsContentType(ct) {
		return nil
	}
	// Bucket via the same function the variant key uses — stored encoding matches the key's claim
	// (ADR-0061 pairing).
	bucket := "identity"
	if h.policy == nil || !h.policy.verbatimEncoding() {
		bucket = encodingBucket(ri.Header.Get(header.AcceptEncoding))
	}
	if bucket == "identity" || !p.allowsCoding(bucket) {
		return nil
	}
	// Encoder scratch and store buffer must be distinct: drain does storeBuf.Write, then Reset().
	out := streamBufPool.Get().(*bytes.Buffer)
	storeBuf := streamBufPool.Get().(*bytes.Buffer)
	sc := acquireCompressor(bucket, out, storeBuf)
	if sc == nil {
		streamBufPool.Put(out)
		streamBufPool.Put(storeBuf)
		return nil
	}
	dst.SetCanonical(header.S2b(header.ContentEncoding), header.S2b(bucket))
	// Negative content-length = chunked framing; the compressed length is unknown up front.
	dst.SetContentLength(-1)
	return &fillCompressor{sc: sc, buf: storeBuf, out: out}
}

// teeStreamToClient reads the origin body, writing to the client (w) and the store buffer (called
// inside SetBodyStreamWriter). Memory safety: streamingBufferBytes is updated incrementally; an
// in-loop check against maxStreamingBufferBytes stops buffering (never streaming) once exceeded —
// bytes.Buffer doubles, so the cap is set at 50% of the theoretical worst case. The fetch slot and
// pooled response are released at body-complete, before the settle/store tail — store admission
// (shard lock, SIEVE, object build) never extends the fetch-queue wait.
func (h *Handler) teeStreamToClient(
	w *bufio.Writer,
	bodyStream io.Reader,
	buf *bytes.Buffer,
	sf *streamFetchResult,
	inflight *inflightStream,
	storeKey, primaryKey api.Key,
	ri RequestInfo, resMap header.Map, fillTTL *time.Duration,
) {
	h.teeStreamToClientCompress(w, bodyStream, buf, sf, inflight, storeKey, primaryKey, ri, resMap, fillTTL, nil)
}

// teeStreamToClientCompress is teeStreamToClient with an optional fill compressor (fc != nil):
// each chunk is fed through the compressor to the client (w) and store buffer; fc == nil is exact
// passthrough — the loop differs only in the write target.
//
//nolint:gocyclo,funlen // the compressed-fill branch duplicates the raw tee's cap checks; a shared helper would hide the fc==nil fast path
func (h *Handler) teeStreamToClientCompress(
	w *bufio.Writer,
	bodyStream io.Reader,
	buf *bytes.Buffer,
	sf *streamFetchResult,
	inflight *inflightStream,
	storeKey, primaryKey api.Key,
	ri RequestInfo, resMap header.Map, fillTTL *time.Duration,
	fc *fillCompressor,
) {
	// With compression the store bytes are fc.buf's output (the raw body never sits beside it):
	// it): buf aliases fc.buf and poolBuf stays empty for the pool return.
	poolBuf := buf
	if fc != nil {
		buf = fc.buf
	}
	var totalBytes int64
	cacheExceeded := false
	// bodyComplete: clean EOF. A client write error (leader hung up) or non-EOF read error (origin
	// broke) leaves it false — the buffered copy is a prefix, not a response (see the publish).
	bodyComplete := false

	bufCap := h.maxResponseBytes
	if bufCap <= 0 {
		bufCap = defaultMaxResponseBytes
	}

	lastReported := 0
	defer func() {
		h.streamingBufferBytes.Add(-int64(lastReported))
	}()

	cp := streamChunkPool.Get().(*[streamChunkSize]byte)
	defer streamChunkPool.Put(cp)
	chunk := cp[:]
	for {
		n, readErr := bodyStream.Read(chunk)
		if n > 0 {
			totalBytes += int64(n)

			if fc != nil {
				// Compressed fill: the chunk goes through the compressor to client + store;
				// write error aborts exactly like the raw path.
				if wErr := fc.writeChunk(w, chunk[:n]); wErr != nil {
					break
				}
				_ = w.Flush()
				// Size gates evaluate the RAW total (min/max describe the identity body);
				// client keeps streaming but storage stops.
				if !cacheExceeded && h.compression.maxSize > 0 && totalBytes > h.compression.maxSize {
					cacheExceeded = true
				}
				if !cacheExceeded {
					// The store buffer holds COMPRESSED bytes — cap accounting tracks real growth.
					cacheExceeded = h.shouldStopBuffering(buf, 0, totalBytes, bufCap)
					if !cacheExceeded && buf.Len() > lastReported {
						h.streamingBufferBytes.Add(int64(buf.Len() - lastReported))
						lastReported = buf.Len()
					}
				}
			} else {
				_, wErr := w.Write(chunk[:n])
				if wErr != nil {
					// Leader hung up mid-body: the partial copy must never reach a sharing
					// the publish below makes it unshareable.
					break
				}
				_ = w.Flush()

				if !cacheExceeded {
					cacheExceeded = h.shouldStopBuffering(buf, int64(n), totalBytes, bufCap)
					if !cacheExceeded {
						buf.Write(chunk[:n])
						if buf.Len() > lastReported {
							h.streamingBufferBytes.Add(int64(buf.Len() - lastReported))
							lastReported = buf.Len()
						}
					}
				}
			}
		}
		if readErr != nil {
			bodyComplete = errors.Is(readErr, io.EOF)
			break
		}
	}

	// Finalize the compressor: trailer/checksum, last bytes to client + store, size reported.
	// reported. Store-vs-skip: raw vs compressed (expansion guard), minSize, clean body.
	// the client already got valid compressed bytes, nothing is stored.
	if fc != nil {
		fc.finalizeTeeFill(w, &resMap, bodyComplete, cacheExceeded, totalBytes, h.compression.minSize, h.compression.maxSize)
		// Account finish()'s drained tail into the global streaming counter (buf aliases fc.buf).
		if buf.Len() > lastReported {
			h.streamingBufferBytes.Add(int64(buf.Len() - lastReported))
			lastReported = buf.Len()
		}
	}

	// Exact-size copy: stealing the backing array would persist doubling-growth slack in the stored
	// object's lifetime (TestFetchStoresRightSizedBody). Cache-owned (bodyOwned) — the store
	// takes it without a second clone.
	bodyCopy := make([]byte, buf.Len())
	copy(bodyCopy, buf.Bytes())

	// Followers read res.Header after close(done), concurrently with releaseStreamFetch
	// pooled response to its sync.Pool — publishing sf.Header (a live pointer into it) raced.
	// Convert to an owned Map before publishing; miss-path cost only. With compression,
	// finalizeTeeFill already stamped Content-Encoding on resMap, so the verdict pairs the
	// a follower serves exactly what the leader streamed.
	res := fetchResult{
		StatusCode: sf.StatusCode,
		Header:     fromHeaderMap(resMap),
		Body:       bodyCopy,
		Delay:      sf.Delay,
		bodyOwned:  true,
	}

	// Release the pooled response/request/slot BEFORE the settle/store tail: holding the slot
	// store admission stretches the fetch-queue wait exactly when TTL waves saturate the semaphore
	// (queued fetches shed to 503 after fetchWaitTimeout). res owns everything the settle needs;
	// header conversion detached the pooled headers, so the early release is race-free.
	releaseStreamFetch(sf)

	if fc != nil {
		// Compressed fill: skipStore means the client got compressed
		// bytes but the cache must not store them (expansion, under
		// minSize, incomplete body, or cap). Emulate the cacheExceeded
		// contract at settle: nothing stored, and followers cannot
		// share the buffered (compressed) copy because their own
		// response headers were never rewritten.
		if fc.skipStore {
			cacheExceeded = true
			bodyComplete = false
		}
	}

	h.settleTeeFill(inflight, res, storeKey, primaryKey, ri, resMap, fillTTL, bodyComplete, cacheExceeded, totalBytes)

	// Return the pooled buffers: with compression fc.buf and fc.out go back (poolBuf empty);
	// otherwise poolBuf returns.
	if fc != nil {
		if fc.buf != nil && fc.buf.Cap() <= maxStreamBufRetain {
			fc.buf.Reset()
			streamBufPool.Put(fc.buf)
		}
		if fc.out != nil && fc.out.Cap() <= maxStreamBufRetain {
			fc.out.Reset()
			streamBufPool.Put(fc.out)
		}
	} else if poolBuf != nil && poolBuf.Cap() <= maxStreamBufRetain {
		poolBuf.Reset()
		streamBufPool.Put(poolBuf)
	}
}

// settleTeeFill publishes the tee fill's verdict and stores on the shareable path. A body that did
// not complete cleanly (leader hung up, origin broke) is a prefix or unconfirmed full body:
// publishing it would hand a follower a truncated 200 (headers claim N, body M<N) and storing it
// would replay the truncation. The leader's own truncation is inherent (head already sent), but no
// follower inherits it, nothing stored: the unshareable sentinel releases every follower
// own fetch (ADR-0042) and closes both channels (ADR-0066). On the shareable path stored closes at
// settle exit — after the store attempt (skipped on cacheExceeded/maxObjectSize: verdict final).
func (h *Handler) settleTeeFill(
	inflight *inflightStream,
	res fetchResult,
	storeKey, primaryKey api.Key,
	ri RequestInfo,
	resMap header.Map,
	fillTTL *time.Duration,
	bodyComplete, cacheExceeded bool,
	totalBytes int64,
) {
	if !bodyComplete {
		publishStreamUnshareable(inflight)
		return
	}
	// res.Header is the owned conversion — the client-state gate must not read pooled state.
	publishFillVerdict(inflight, res, res.Header)
	defer close(inflight.stored)
	if cacheExceeded || (h.maxObjectSize > 0 && totalBytes > h.maxObjectSize) {
		return
	}
	bgCtx := context.Background()
	obj := h.storeStreamedObject(bgCtx, storeKey, primaryKey, ri, res, resMap, fillTTL)
	if storeKey != primaryKey {
		// The primary-key entry is the metadata-only Vary resolver (ADR-0068, #824) — buildResolver
		// blanks the VaryKey the previous ad-hoc clone left set here.
		primaryObj := buildResolver(obj, primaryKey)
		h.storeObject(bgCtx, primaryKey, primaryObj, ri, false, 0, false)
		h.forwardToOwnerIfRemote(bgCtx, primaryObj)
	}
}

// publishStreamUnshareable resolves followers for a response streamed unbuffered (non-hinted SSE,
// variant overflow) or whose body did not complete cleanly: no complete body was ever buffered, so
// there is no result to hand over. Followers release at header time and fetch their own via
// fetchAndStore's ErrStreamUnshareable branch (a live stream is per-connection, ADR-0042); closing
// stored here is the settlement verdict (ADR-0066).
func publishStreamUnshareable(inflight *inflightStream) {
	inflight.res = fetchResult{Err: ErrStreamUnshareable}
	close(inflight.done)
	close(inflight.stored)
}

// publishFillVerdict publishes a completed fill's verdict (ADR-0066/ADR-0067). A client-state
// response (Set-Cookie/Set-Login) is minted for THIS caller's session — never handed to
// another caller: the unshareable sentinel releases byte-handoff followers to their own.
// the verdict changes, never the settlement lifecycle — the CALLER closes stored after its store
// attempt (under the default gate nothing is stored and the follower fetches its own; under
// allow_set_cookie it serves the stripped stored copy). The leader always keeps serving its own
func publishFillVerdict(inflight *inflightStream, res fetchResult, hl headerLookup) {
	if carriesClientState(hl) || res.StatusCode == fasthttp.StatusPartialContent {
		inflight.res = fetchResult{Err: ErrStreamUnshareable}
	} else {
		inflight.res = res
	}
	close(inflight.done)
}

// publishInflightErr resolves the stream with a fetch verdict: error published, channels
// (done for byte-handoff, stored for fill followers, ADR-0066) — nothing will be stored.
func publishInflightErr(inflight *inflightStream, err error) {
	inflight.res = fetchResult{Err: err}
	close(inflight.done)
	close(inflight.stored)
}

// streamMissNoCache streams to the client unbuffered (variant cap exceeded, uncacheable
// Flushes per chunk so events arrive as they come. Nothing buffered: callers must resolve followers
// (publishStreamUnshareable) before calling — no shareable result exists.
func (h *Handler) streamMissNoCache(ctx *fasthttp.RequestCtx, sf *streamFetchResult) {
	bodyStream := sf.resp.BodyStream()
	stageBodyStreamWriter(ctx, func(w *bufio.Writer) {
		if writeErr := streamCopyFlush(w, bodyStream); writeErr != nil {
			h.logger.Debug("stream miss: body copy error (no cache)",
				"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
				"error", writeErr)
		}
		releaseStreamFetch(sf)
	})
}

// shouldStopBuffering checks the per-stream, total-body, and global caps before buffering the next
// chunk; true = stop buffering (still stream to the client). Increments the fallback counter on the
// global cap.
func (h *Handler) shouldStopBuffering(buf *bytes.Buffer, chunkLen int64, totalBytes, bufCap int64) bool {
	switch {
	case int64(buf.Len())+chunkLen > bufCap:
		return true
	case h.maxResponseBytes > 0 && totalBytes > h.maxResponseBytes:
		return true
	case h.maxStreamingBufferBytes > 0 && h.streamingBufferBytes.Load() >= h.maxStreamingBufferBytes:
		if h.StreamingFallbackInc != nil {
			h.StreamingFallbackInc.Inc()
		}
		return true
	}
	return false
}

// storeStreamedObject builds and stores an object from a fetchResult, returning it for
// it for primary-key storage.
func (h *Handler) storeStreamedObject(
	ctx context.Context,
	key api.Key,
	primaryKey api.Key,
	ri RequestInfo,
	res fetchResult,
	resMap header.Map,
	fillTTL *time.Duration,
) *api.Object {
	// fillTTL: preset by the sync-mode fill cap (ADR-0063) — stored clock equals the cap;
	// nil (passthrough) computes the TTL in buildObject as before.
	obj := h.buildObject(key, ri, res, resMap, fillTTL, time.Now())
	if key != primaryKey {
		// ADR-0068: the variant carries its primary key so the write-to-owner RPC registers it
		// primary's variant set (cluster-wide purge reachability). Plain objects: zero PairedKey.
		obj.PairedKey = primaryKey
	}
	h.storeObject(ctx, key, obj, ri, false, 0, res.bodyOwned)
	h.forwardToOwnerIfRemote(ctx, obj)
	return obj
}

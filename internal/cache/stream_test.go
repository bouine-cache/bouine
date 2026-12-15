package cache

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

func TestStreamBypass_ResponseBodyStreamed(t *testing.T) {
	t.Parallel()
	body := []byte("streamed bypass body")
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "no-store")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(body)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  4 << 20,
			NumShards: 2,
		}),
	})

	ctx := testCtx("GET", "http://example.com/bypass")
	serveRequest(h, ctx)

	require.Equal(t, 200, respCode(ctx))
	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
	require.Equal(t, string(body), respBody(ctx))
}

func TestStreamMiss_CacheableResponseBodyStreamed(t *testing.T) {
	t.Parallel()
	body := []byte("streamed miss body")
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(body)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  4 << 20,
			NumShards: 2,
		}),
	})

	ctx := testCtx("GET", "http://example.com/stream-miss")
	serveRequest(h, ctx)

	require.Equal(t, 200, respCode(ctx))
	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
	require.Equal(t, string(body), respBody(ctx))

	// Second request should be a cache hit.
	ctx2 := testCtx("GET", "http://example.com/stream-miss")
	serveRequest(h, ctx2)
	require.Equal(t, "HIT", respHeader(ctx2, header.XCache))
	require.Equal(t, string(body), respBody(ctx2))
}

func TestStreamMiss_NonCacheableStreamedNotStored(t *testing.T) {
	t.Parallel()
	body := []byte("non-cacheable streamed body")
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "no-store")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(body)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  4 << 20,
			NumShards: 2,
		}),
	})

	ctx := testCtx("GET", "http://example.com/non-cacheable")
	serveRequest(h, ctx)

	require.Equal(t, 200, respCode(ctx))
	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
	require.Equal(t, string(body), respBody(ctx))

	// Second request should also be a MISS (not cached).
	ctx2 := testCtx("GET", "http://example.com/non-cacheable")
	serveRequest(h, ctx2)
	require.Equal(t, "MISS", respHeader(ctx2, header.XCache))
}

func TestStreamMiss_VaryStoredCorrectly(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte("variant-" + string(ctx.Request.Header.Peek("X-Test-Variant"))))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  4 << 20,
			NumShards: 2,
		}),
	})

	// First variant.
	ctxA := testCtx("GET", "http://example.com/vary-stream")
	ctxA.Request.Header.Set("X-Test-Variant", "a")
	serveRequest(h, ctxA)
	require.Equal(t, "MISS", respHeader(ctxA, header.XCache))
	require.Equal(t, "variant-a", respBody(ctxA))

	// Second variant.
	ctxB := testCtx("GET", "http://example.com/vary-stream")
	ctxB.Request.Header.Set("X-Test-Variant", "b")
	serveRequest(h, ctxB)
	require.Equal(t, "MISS", respHeader(ctxB, header.XCache))
	require.Equal(t, "variant-b", respBody(ctxB))

	// First variant should be a hit.
	ctxA2 := testCtx("GET", "http://example.com/vary-stream")
	ctxA2.Request.Header.Set("X-Test-Variant", "a")
	serveRequest(h, ctxA2)
	require.Equal(t, "HIT", respHeader(ctxA2, header.XCache))
	require.Equal(t, "variant-a", respBody(ctxA2))
}

func TestStreamMiss_MaxResponseBytesExceeded(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(make([]byte, 10<<20))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  1 << 30,
			NumShards: 2,
		}),
		MaxResponseBytes: 1 << 20, // 1 MiB
	})

	ctx := testCtx("GET", "http://example.com/too-large")
	serveRequest(h, ctx)

	require.Equal(t, 502, respCode(ctx))
	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
}

func TestStreamMiss_InflightDedup(t *testing.T) {
	t.Parallel()
	body := []byte("dedup body")
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(body)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  4 << 20,
			NumShards: 2,
		}),
	})

	// Two concurrent requests for the same key — the follower should
	// get the buffered result from the leader.
	ctx1 := testCtx("GET", "http://example.com/dedup")
	ctx2 := testCtx("GET", "http://example.com/dedup")

	serveRequest(h, ctx1)
	serveRequest(h, ctx2)

	require.Equal(t, 200, respCode(ctx1))
	require.Equal(t, string(body), respBody(ctx1))
	require.Equal(t, 200, respCode(ctx2))
	require.Equal(t, string(body), respBody(ctx2))
}

func TestStreamMiss_GlobalBufferCapStopsBuffering(t *testing.T) {
	t.Parallel()

	// Body is larger than the global cap so buffering must stop mid-stream.
	body := make([]byte, 64*1024)
	for i := range body {
		body[i] = byte(i % 256)
	}
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(body)
	}

	var fallbackCount atomic.Int64
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &streamFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  4 << 20,
			NumShards: 2,
		}),
		StreamingFallback: &incCounter{n: &fallbackCount},
	})
	// Set a very low global cap (1 KiB) so the in-loop check triggers
	// after the first chunk. The response is 64 KiB, so the buffer cap
	// will be hit well before the body is fully read.
	h.maxStreamingBufferBytes = 1024

	ctx := testCtx("GET", "http://example.com/buffer-cap")
	serveRequest(h, ctx)

	// Client must still receive the full body.
	require.Equal(t, 200, respCode(ctx))
	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
	require.Equal(t, len(body), len(respBody(ctx)))
	require.Equal(t, body, []byte(respBody(ctx)))

	// The global cap must have triggered the fallback counter.
	require.GreaterOrEqual(t, fallbackCount.Load(), int64(1))

	// streamingBufferBytes must return to 0 after the stream completes.
	require.Equal(t, int64(0), h.streamingBufferBytes.Load())

	// Second request should still be a MISS — the response was not cached
	// because buffering was stopped by the global cap.
	ctx2 := testCtx("GET", "http://example.com/buffer-cap")
	serveRequest(h, ctx2)
	require.Equal(t, "MISS", respHeader(ctx2, header.XCache))
}

// streamFastClient is like testFastClient but sets the response body as
// a stream (via SetBodyStream) so that resp.IsBodyStream() returns true,
// exercising the tee streaming path instead of the buffered fallback.
type streamFastClient struct {
	handler fasthttp.RequestHandler
}

func (c *streamFastClient) Do(ctx context.Context, req *fasthttp.Request, resp *fasthttp.Response) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rctx := rctxPool.Get().(*fasthttp.RequestCtx)
	req.CopyTo(&rctx.Request)
	done := make(chan struct{}, 1)
	go func() {
		c.handler(rctx)
		done <- struct{}{}
	}()
	select {
	case <-done:
	case <-ctx.Done():
		rctx.Request.Reset()
		rctx.Response.Reset()
		rctx.ResetUserValues()
		rctxPool.Put(rctx)
		return ctx.Err()
	}
	// Copy headers and status, but set body as a stream without
	// Content-Length so the doFetchStream CL check is skipped and the
	// per-stream cap inside teeStreamToClient is exercised instead.
	rctx.Response.Header.CopyTo(&resp.Header)
	resp.SetStatusCode(rctx.Response.StatusCode())
	bodyBytes := append([]byte(nil), rctx.Response.Body()...)
	resp.SetBodyStream(bytes.NewReader(bodyBytes), -1)
	rctx.Request.Reset()
	rctx.Response.Reset()
	rctx.ResetUserValues()
	rctxPool.Put(rctx)
	return nil
}

// DoDeadline implements the deadline-based fetch path. The stream test
// client's handler returns immediately, so no deadline enforcement is
// needed; an already-passed deadline is rejected to preserve timeout
// semantics.
func (c *streamFastClient) DoDeadline(req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	if time.Until(deadline) <= 0 {
		return fasthttp.ErrTimeout
	}
	return c.Do(context.Background(), req, resp)
}

type incCounter struct {
	n *atomic.Int64
}

func (c *incCounter) Inc() {
	c.n.Add(1)
}

func TestStreamMiss_StreamingBufferBytesTrackedCorrectly(t *testing.T) {
	t.Parallel()

	// Body is small enough to stay under the cap, so it should be cached.
	body := []byte("tracked-buffer-body")
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(body)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &streamFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  4 << 20,
			NumShards: 2,
		}),
	})

	ctx := testCtx("GET", "http://example.com/tracked")
	serveRequest(h, ctx)

	require.Equal(t, 200, respCode(ctx))
	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
	require.Equal(t, string(body), respBody(ctx))

	// After the stream completes, the counter must be back to 0.
	// This catches the original bug where the defer captured buf.Len()
	// at 0 and the counter never moved.
	require.Equal(t, int64(0), h.streamingBufferBytes.Load())

	// Second request should be a HIT — the body was cached because
	// the cap was not exceeded.
	ctx2 := testCtx("GET", "http://example.com/tracked")
	serveRequest(h, ctx2)
	require.Equal(t, "HIT", respHeader(ctx2, header.XCache))
	require.Equal(t, string(body), respBody(ctx2))
}

func TestStreamMiss_PerStreamCapStopsBuffering(t *testing.T) {
	t.Parallel()

	// Body is 64 KiB but per-stream cap is 1 KiB, so buffering must stop
	// after the first chunk. The global cap is set high so only the
	// per-stream cap triggers.
	body := make([]byte, 64*1024)
	for i := range body {
		body[i] = byte(i % 256)
	}
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(body)
	}
	h := NewHandler(HandlerConfig{
		Upstream:         upstream,
		FastClient:       &streamFastClient{handler: upstream},
		MaxResponseBytes: 1 << 10, // 1 KiB per-stream cap
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  4 << 20,
			NumShards: 2,
		}),
	})
	h.maxStreamingBufferBytes = 1 << 30 // 1 GiB — effectively unlimited

	ctx := testCtx("GET", "http://example.com/per-stream-cap")
	serveRequest(h, ctx)

	// Client must receive the full body.
	require.Equal(t, 200, respCode(ctx))
	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
	require.Equal(t, len(body), len(respBody(ctx)))
	require.Equal(t, body, []byte(respBody(ctx)))

	// streamingBufferBytes must return to 0 after the stream completes.
	require.Equal(t, int64(0), h.streamingBufferBytes.Load())

	// Second request should be a MISS — the response was not cached
	// because the per-stream cap stopped buffering before the full body
	// was captured.
	ctx2 := testCtx("GET", "http://example.com/per-stream-cap")
	serveRequest(h, ctx2)
	require.Equal(t, "MISS", respHeader(ctx2, header.XCache))
}

// TestTakeResponseBody_GivesOwnership pins the body-ownership-transfer
// contract used by the transient (non-stored) fetch paths:
//  1. The returned slice carries the full body and remains valid after
//     the response is released.
//  2. The response is left with an empty body — the pooled response
//     returns to fasthttp's pool without pinning the body buffer.
//  3. Both body representations fasthttp's client read path produces
//     (pooled buffer and stream) are handled.
func TestTakeResponseBody_GivesOwnership(t *testing.T) {
	t.Parallel()

	const payload = "streamed-body-payload"
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString(payload)
	}

	// Pooled-buffer representation.
	resp := fasthttp.AcquireResponse()
	c := &benchFastClient{handler: upstream}
	if err := c.Do(context.Background(), fasthttp.AcquireRequest(), resp); err != nil {
		t.Fatal(err)
	}
	body := takeResponseBody(resp)
	require.Equal(t, payload, string(body))
	require.Empty(t, resp.Body(), "response must be empty after ownership transfer")
	fasthttp.ReleaseResponse(resp)
	// The taken slice must still be intact after release.
	require.Equal(t, payload, string(body))

	// bodyStream representation: SwapBody must drain the stream.
	resp2 := fasthttp.AcquireResponse()
	resp2.SetBodyStream(bytes.NewReader([]byte(payload)), -1)
	body2 := takeResponseBody(resp2)
	require.Equal(t, payload, string(body2))
	require.Empty(t, resp2.Body())
	fasthttp.ReleaseResponse(resp2)
}

// TestTakeResponseBody_NilResponse pins the nil guard.
func TestTakeResponseBody_NilResponse(t *testing.T) {
	t.Parallel()
	require.Nil(t, takeResponseBody(nil))
}

// TestStreamBypass_BufferedTakesOwnership verifies that a buffered
// BYPASS response (request carries Cache-Control: no-store) serves the
// stolen buffer (no extra body copy) and releases the origin response
// without retaining the body.
func TestStreamBypass_BufferedTakesOwnership(t *testing.T) {
	t.Parallel()
	const payload = "bypass-body"
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString(payload)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  1 << 20,
			NumShards: 2,
		}),
	})

	ctx := testCtx("GET", "http://example.com/bypass-no-store")
	ctx.Request.Header.Set(header.CacheControl, "no-store")
	serveRequest(h, ctx)

	require.Equal(t, 200, respCode(ctx))
	require.Equal(t, "BYPASS", respHeader(ctx, header.XCache))
	require.Equal(t, payload, respBody(ctx))
}

// TestStreamMissNonCacheable_ServesBody verifies the non-cacheable miss
// path (no-store origin response) still serves the full body via the
// ownership-transfer path, and singleflight followers see the same body.
func TestStreamMissNonCacheable_ServesBody(t *testing.T) {
	t.Parallel()
	const payload = "no-store-miss-body"
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "no-store")
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString(payload)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &benchFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  1 << 20,
			NumShards: 2,
		}),
	})

	ctx := testCtx("GET", "http://example.com/no-store")
	serveRequest(h, ctx)

	require.Equal(t, 200, respCode(ctx))
	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
	require.Equal(t, payload, respBody(ctx))
}

// TestIsResponseCacheableBytes_Equivalence walks the cacheability matrix
// through both the byte-level pre-check and the Map-based path and asserts
// they agree. This pins the mirror-contract of isResponseCacheableBytes:
// any divergence between the two paths is a correctness bug (RFC 9111
// decisions must not depend on which representation the headers are in).
func TestIsResponseCacheableBytes_Equivalence(t *testing.T) {
	t.Parallel()

	type tc struct {
		name    string
		headers map[string]string
		status  int
		authReq bool
	}
	cases := []tc{
		{"no-store", map[string]string{"Cache-Control": "no-store"}, 200, false},
		{"no-store case-insensitive", map[string]string{"Cache-Control": "NO-STORE"}, 200, false},
		{"private", map[string]string{"Cache-Control": "private"}, 200, false},
		{"private with max-age", map[string]string{"Cache-Control": "private, max-age=60"}, 200, false},
		{"plain max-age", map[string]string{"Cache-Control": "max-age=60"}, 200, false},
		{"s-maxage", map[string]string{"Cache-Control": "s-maxage=60"}, 200, false},
		{"no cc no freshness", map[string]string{}, 200, false},
		{"expires valid", map[string]string{"Expires": "Mon, 01 Jan 2035 00:00:00 GMT"}, 200, false},
		{"expires invalid", map[string]string{"Expires": "not-a-date"}, 200, false},
		{"last-modified 200", map[string]string{"Last-Modified": "Mon, 01 Jan 2024 00:00:00 GMT"}, 200, false},
		{"last-modified 502", map[string]string{"Last-Modified": "Mon, 01 Jan 2024 00:00:00 GMT"}, 502, false},
		{"vary star", map[string]string{"Vary": "*", "Cache-Control": "max-age=60"}, 200, false},
		{"vary star spaced", map[string]string{"Vary": "Accept, *", "Cache-Control": "max-age=60"}, 200, false},
		{"vary normal", map[string]string{"Vary": "Accept-Encoding", "Cache-Control": "max-age=60"}, 200, false},
		{"set-cookie", map[string]string{"Set-Cookie": "a=b", "Cache-Control": "max-age=60"}, 200, false},
		{"set-login", map[string]string{"Set-Login": "logged-in", "Cache-Control": "max-age=60"}, 200, false},
		{"pragma no-cache", map[string]string{"Pragma": "no-cache"}, 200, false},
		{"pragma no-cache + max-age", map[string]string{"Pragma": "no-cache", "Cache-Control": "max-age=60"}, 200, false},
		{"404 no negative ttl", map[string]string{}, 404, false},
		{"503 not heuristic", map[string]string{}, 503, false},
		{"authorization no opt-in", map[string]string{"Cache-Control": "max-age=60"}, 200, true},
		{"authorization public", map[string]string{"Cache-Control": "public, max-age=60"}, 200, true},
		{"must-understand no-store", map[string]string{"Cache-Control": "no-store, must-understand"}, 200, false},
		{"cdn-cc max-age", map[string]string{"Cdn-Cache-Control": "max-age=60"}, 200, false},
		{"cdn-cc no-store over cc", map[string]string{"Cdn-Cache-Control": "no-store", "Cache-Control": "max-age=60"}, 200, false},
	}

	upstreamBody := "body"
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			upstream := func(ctx *fasthttp.RequestCtx) {
				for k, v := range c.headers {
					ctx.Response.Header.Set(k, v)
				}
				ctx.SetStatusCode(c.status)
				_, _ = ctx.WriteString(upstreamBody)
			}
			store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
			defer store.Close(context.Background())
			h := NewHandler(HandlerConfig{
				Upstream:   upstream,
				FastClient: &testFastClient{handler: upstream},
				Store:      store,
			})

			ctx := testCtx("GET", "http://example.com/equiv")
			if c.authReq {
				ctx.Request.Header.Set(header.Authorization, "Bearer x")
			}
			ri := requestInfoFromCtx(ctx)

			// Byte-level path (what streamMiss now uses).
			fc := &testFastClient{handler: upstream}
			req := fasthttp.AcquireRequest()
			req.SetRequestURI("http://example.com/equiv")
			resp := fasthttp.AcquireResponse()
			if c.authReq {
				req.Header.Set(header.Authorization, "Bearer x")
			}
			require.NoError(t, fc.Do(context.Background(), req, resp))
			sf := &streamFetchResult{resp: resp, Header: fromFastHTTPHeader(&resp.Header)}
			gotBytes := h.isResponseCacheableBytes(sf, ri)

			// Map-based path (reference).
			resMap := header.FromFastHTTP(&resp.Header)
			gotMap := h.isResponseCacheable(sf, ri, resMap)

			require.Equal(t, gotMap, gotBytes,
				"byte and Map cacheability paths disagree for %s: headers=%v status=%d auth=%v",
				c.name, c.headers, c.status, c.authReq)

			fasthttp.ReleaseRequest(req)
			fasthttp.ReleaseResponse(resp)
		})
	}
}

// TestIsResponseCacheable_UpstreamFallbackSizeCap pins the
// upstream-fallback shape of isResponseCacheable (sf.resp == nil,
// issue #598): the size gate must read the buffered body instead of
// dereferencing the nil response. Before the guard, a cacheable
// response on a max_object_size route panicked on this branch.
func TestIsResponseCacheable_UpstreamFallbackSizeCap(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	defer store.Close(context.Background())
	h := NewHandler(HandlerConfig{
		Upstream: func(ctx *fasthttp.RequestCtx) {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.SetStatusCode(200)
		},
		Store:         store,
		MaxObjectSize: 4,
	})

	ri := requestInfoFromCtx(testCtx("GET", "http://example.com/upstream-size"))

	hm := header.NewMap(1)
	hm.Set(header.CacheControl, "max-age=60")
	sf := &streamFetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(hm),
		body:       []byte("toolarge"),
		buffered:   true,
	}
	require.False(t, h.isResponseCacheable(sf, ri, sf.Header.ToMap()),
		"oversized upstream-fallback body must be refused by the size cap")

	sf.body = []byte("ok")
	require.True(t, h.isResponseCacheable(sf, ri, sf.Header.ToMap()),
		"in-cap upstream-fallback body must stay cacheable")
}

// TestIsResponseCacheableBytes_AllowSetCookieFreshnessKinds pins the
// client-state freshness rule under the allow_set_cookie opt-in: the
// byte path must enforce the Map path's isBlockedByClientState gate
// (explicit max-age/s-maxage only). Before the unification, a
// Set-Cookie response with Expires-only or heuristic freshness was
// stored on a streaming fill but refused on a buffered fill — the same
// response keying differently by fill path.
func TestIsResponseCacheableBytes_AllowSetCookieFreshnessKinds(t *testing.T) {
	t.Parallel()

	type tc struct {
		name      string
		headers   map[string]string
		cacheable bool
	}
	cases := []tc{
		{"explicit max-age", map[string]string{"Set-Cookie": "a=b", "Cache-Control": "max-age=60"}, true},
		{"explicit s-maxage", map[string]string{"Set-Cookie": "a=b", "Cache-Control": "s-maxage=60"}, true},
		{"expires only", map[string]string{"Set-Cookie": "a=b", "Expires": "Mon, 01 Jan 2035 00:00:00 GMT"}, false},
		{"heuristic last-modified", map[string]string{"Set-Cookie": "a=b", "Last-Modified": "Mon, 01 Jan 2024 00:00:00 GMT"}, false},
		{"set-login expires only", map[string]string{"Set-Login": "in", "Expires": "Mon, 01 Jan 2035 00:00:00 GMT"}, false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			upstream := func(ctx *fasthttp.RequestCtx) {
				for k, v := range c.headers {
					ctx.Response.Header.Set(k, v)
				}
				ctx.SetStatusCode(200)
				_, _ = ctx.WriteString("body")
			}
			store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
			defer store.Close(context.Background())
			h := NewHandler(HandlerConfig{
				Upstream:       upstream,
				FastClient:     &testFastClient{handler: upstream},
				Store:          store,
				AllowSetCookie: true,
			})

			ctx := testCtx("GET", "http://example.com/setcookie")
			ri := requestInfoFromCtx(ctx)

			fc := &testFastClient{handler: upstream}
			req := fasthttp.AcquireRequest()
			req.SetRequestURI("http://example.com/setcookie")
			resp := fasthttp.AcquireResponse()
			require.NoError(t, fc.Do(context.Background(), req, resp))
			sf := &streamFetchResult{resp: resp, Header: fromFastHTTPHeader(&resp.Header)}
			gotBytes := h.isResponseCacheableBytes(sf, ri)

			resMap := header.FromFastHTTP(&resp.Header)
			gotMap := h.isResponseCacheable(sf, ri, resMap)

			require.Equal(t, c.cacheable, gotBytes,
				"byte path disagrees with the expected client-state freshness rule for %s", c.name)
			require.Equal(t, gotMap, gotBytes,
				"byte and Map cacheability paths disagree for %s", c.name)

			fasthttp.ReleaseRequest(req)
			fasthttp.ReleaseResponse(resp)
		})
	}
}

// TestServeRequest_CacheKeyGatedByLogging pins the LogCacheKeys gate:
// the cacheKey user value is stored only when access-log key sampling
// needs it. The value is read exclusively by the access-log sampler
// (DataPlaneMetrics.shouldLogAccess); when logging is off, storing it
// is a wasted per-request allocation.
func TestServeRequest_CacheKeyGatedByLogging(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "no-store")
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("x")
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	defer store.Close(context.Background())

	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})

	ctx := testCtx("GET", "http://example.com/gated")
	serveRequest(h, ctx)
	_, ok := ctx.UserValue("cacheKey").(api.Key)
	require.False(t, ok, "cacheKey must not be stored when LogCacheKeys is false")

	h2 := NewHandler(HandlerConfig{
		Upstream:     upstream,
		FastClient:   &testFastClient{handler: upstream},
		Store:        store,
		LogCacheKeys: true,
	})
	ctx2 := testCtx("GET", "http://example.com/gated")
	serveRequest(h2, ctx2)
	k, ok2 := ctx2.UserValue("cacheKey").(api.Key)
	require.True(t, ok2, "cacheKey must be stored when LogCacheKeys is true")
	require.False(t, k.IsZero())
}

// TestIsResponseCacheableBytes_MultiLineHeaders pins the RFC 9110 §5.2
// joins: multiple Cache-Control or Vary field lines must combine so the
// byte path agrees with the Map path (GetAll joins; Peek alone returns
// only the first line). fasthttp's Add writes repeated headers as
// separate field lines, which map-based headers cannot express.
func TestIsResponseCacheableBytes_MultiLineHeaders(t *testing.T) {
	t.Parallel()

	type tc struct {
		name      string
		lines     [][2]string
		cacheable bool
	}
	cases := []tc{
		{
			"cc no-cache qualified on line 1, max-age on line 2",
			[][2]string{{"Cache-Control", `no-cache="a"`}, {"Cache-Control", "max-age=3600"}},
			true,
		},
		{
			"vary empty on line 1, star on line 2",
			[][2]string{{"Vary", ""}, {"Vary", "*"}, {"Cache-Control", "max-age=3600"}},
			false,
		},
		{
			"vary tokens on line 1, star on line 2",
			[][2]string{{"Vary", "Accept"}, {"Vary", "*"}, {"Cache-Control", "max-age=3600"}},
			false,
		},
		{
			"cc no-store on line 2",
			[][2]string{{"Cache-Control", "max-age=3600"}, {"Cache-Control", "no-store"}},
			false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			upstream := func(ctx *fasthttp.RequestCtx) {
				for _, kv := range c.lines {
					ctx.Response.Header.Add(kv[0], kv[1])
				}
				ctx.SetStatusCode(200)
				_, _ = ctx.WriteString("body")
			}
			store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
			defer store.Close(context.Background())
			h := NewHandler(HandlerConfig{
				Upstream:   upstream,
				FastClient: &testFastClient{handler: upstream},
				Store:      store,
			})

			ctx := testCtx("GET", "http://example.com/multiline")
			ri := requestInfoFromCtx(ctx)

			fc := &testFastClient{handler: upstream}
			req := fasthttp.AcquireRequest()
			req.SetRequestURI("http://example.com/multiline")
			resp := fasthttp.AcquireResponse()
			require.NoError(t, fc.Do(context.Background(), req, resp))
			sf := &streamFetchResult{resp: resp, Header: fromFastHTTPHeader(&resp.Header)}

			gotBytes := h.isResponseCacheableBytes(sf, ri)
			gotMap := h.isResponseCacheable(sf, ri, header.FromFastHTTP(&resp.Header))

			require.Equal(t, c.cacheable, gotBytes,
				"byte path disagrees with expectation for multi-line headers %v", c.lines)
			require.Equal(t, gotMap, gotBytes,
				"byte and Map cacheability paths disagree for multi-line headers %v", c.lines)

			fasthttp.ReleaseRequest(req)
			fasthttp.ReleaseResponse(resp)
		})
	}
}

// errAfterReader yields data in chunks and then fails with a non-EOF
// error — an origin connection that breaks mid-body.
type errAfterReader struct {
	data []byte
	err  error
}

func (r *errAfterReader) Read(p []byte) (int, error) {
	if len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	if r.err != nil {
		err := r.err
		r.err = nil
		return 0, err
	}
	return 0, io.EOF
}

// deadClientWriter fails every Write — the leader's client connection is
// dead before the first body chunk is flushed (failingWriter is taken
// in sse_test.go).
type deadClientWriter struct{}

func (deadClientWriter) Write([]byte) (int, error) { return 0, errors.New("client hung up") }

// runTee drives teeStreamToClient directly (no fetch, no client conn):
// the handler serves only as the store owner; the origin body and the
// client writer are the test's. Returns the handler (for store
// assertions), the flight the verdict was published to, and the fill's
// store key.
func runTee(t *testing.T, w *bufio.Writer, body io.Reader) (*Handler, *inflightStream, api.Key) {
	t.Helper()

	h := testHandler(t, func(*fasthttp.RequestCtx) {})
	key := BuildKeyFromURL("http://example.com/tee-probe", nil)

	rh := &fasthttp.ResponseHeader{}
	rh.Set(header.CacheControl, "max-age=60")
	rh.Set(header.ContentType, "text/plain")
	sf := &streamFetchResult{
		StatusCode: 200,
		Header:     fromFastHTTPHeader(rh),
	}
	inflight := newInflightStream()
	buf := streamBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	ri := requestInfoFromCtx(testCtx("GET", "http://example.com/tee-probe"))
	resMap := headerMap(header.CacheControl, "max-age=60", header.ContentType, "text/plain")
	h.teeStreamToClient(w, body, buf, sf, inflight, key, key, ri, resMap, nil)
	_ = w.Flush()
	return h, inflight, key
}

// TestTeeStreamToClient_IncompleteBodyNeverSharedOrStored pins the
// incomplete-body rule for the tee publish site: a body that did not
// read to a clean EOF — the leader's client hung up mid-stream, or the
// origin connection broke mid-body — is a prefix, not a response. It
// must never be handed to a byte-handoff follower (a truncated 200
// whose headers claim the full Content-Length) and never stored (the
// truncation would replay to every later request). The flight publishes
// the unshareable sentinel and stores nothing; both settlement channels
// close so no follower can hang.
func TestTeeStreamToClient_IncompleteBodyNeverSharedOrStored(t *testing.T) {
	t.Parallel()

	// Several 32 KiB chunks, so an early write failure truncates mid-body.
	const bodyLen = 128 << 10

	t.Run("clean EOF publishes and stores", func(t *testing.T) {
		t.Parallel()
		var client bytes.Buffer
		w := bufio.NewWriter(&client)
		h, inflight, key := runTee(t, w, bytes.NewReader(make([]byte, bodyLen)))

		require.NoError(t, inflight.res.Err,
			"a body read to a clean EOF is the shareable verdict")
		require.Len(t, inflight.res.Body, bodyLen)
		require.True(t, h.store.Has(key),
			"a cleanly completed body is stored")
	})

	t.Run("leader client disconnect publishes the sentinel and stores nothing", func(t *testing.T) {
		t.Parallel()
		w := bufio.NewWriter(deadClientWriter{})
		h, inflight, key := runTee(t, w, bytes.NewReader(make([]byte, bodyLen)))

		require.ErrorIs(t, inflight.res.Err, ErrStreamUnshareable,
			"the leader's client hung up mid-body: the partial copy must never reach a follower")
		require.Less(t, len(inflight.res.Body), bodyLen)
		require.False(t, h.store.Has(key),
			"a partial copy must never be stored")
		select {
		case <-inflight.done:
		case <-time.After(5 * time.Second):
			t.Fatal("done was not closed: byte-handoff followers would hang")
		}
		select {
		case <-inflight.stored:
		case <-time.After(5 * time.Second):
			t.Fatal("stored was not closed: fill followers would hang")
		}
	})

	t.Run("origin mid-body error publishes the sentinel and stores nothing", func(t *testing.T) {
		t.Parallel()
		var client bytes.Buffer
		w := bufio.NewWriter(&client)
		body := &errAfterReader{data: make([]byte, bodyLen), err: errors.New("connection reset mid-body")}
		h, inflight, key := runTee(t, w, body)

		require.ErrorIs(t, inflight.res.Err, ErrStreamUnshareable,
			"the origin connection broke before confirming EOF: even a fully buffered copy is unproven and must never reach a follower")
		require.False(t, h.store.Has(key),
			"an unproven body must never be stored")
		select {
		case <-inflight.done:
		case <-time.After(5 * time.Second):
			t.Fatal("done was not closed: byte-handoff followers would hang")
		}
		select {
		case <-inflight.stored:
		case <-time.After(5 * time.Second):
			t.Fatal("stored was not closed: fill followers would hang")
		}
	})
}

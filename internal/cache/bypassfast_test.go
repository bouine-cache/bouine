package cache

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// The direct bypass path's tests (bypassfast.go): parity with the slow
// path's handleBypass surface, the framing and shape gates, the error
// surfaces, and the exclusion set. The wire shape is asserted by parsing
// the composed Buffers (status line, header block, body) the h1parser
// writev would emit.

// parseDirectHead splits a direct-path response into status code and a
// lower-cased header map (last value wins — order is irrelevant to clients).
func parseDirectHead(t *testing.T, resp *api.FastPathResponse) (int, map[string]string) {
	t.Helper()
	require.NotNil(t, resp)
	require.Equal(t, 3, len(resp.Buffers), "direct responses writev status+head+body")
	statusLine := string(resp.Buffers[0])
	require.True(t, strings.HasPrefix(statusLine, "HTTP/1.1 "), "status line: %q", statusLine)
	var code int
	_, err := fmt.Sscanf(statusLine, "HTTP/1.1 %d", &code)
	require.NoError(t, err)
	hdrs := map[string]string{}
	for _, line := range strings.Split(strings.TrimRight(string(resp.Buffers[1]), "\r\n"), "\r\n") {
		k, v, ok := strings.Cut(line, ": ")
		require.True(t, ok, "header line %q", line)
		hdrs[strings.ToLower(k)] = v
	}
	return code, hdrs
}

// rawNoStore builds a GET RawRequest carrying Cache-Control: no-store.
func rawNoStore(path, query string) *api.RawRequest {
	req := &api.RawRequest{
		Method:      "GET",
		Path:        path,
		Query:       query,
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	req.Headers[0] = api.RawHeader{Key: header.CacheControl, Value: "no-store"}
	req.NHeaders = 1
	req.RecomputeScanFlags()
	return req
}

// TestBypassDirect_NoStoreTriggerServesOrigin pins the no-store trigger:
// TryHit serves a BYPASS-direct response with the origin's content, never
// reading the store — mirroring the slow path where evaluate's first check
// bypasses before any lookup.
func TestBypassDirect_NoStoreTriggerServesOrigin(t *testing.T) {
	t.Parallel()
	// Per-path origin: the store never holds /bypass, so any body other
	// than "origin-bypass" fails the test.
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		if string(ctx.Path()) == "/bypass" {
			ctx.Response.Header.Set("X-Origin-Marker", "yes")
			_, _ = ctx.Write([]byte("origin-bypass"))
			return
		}
		origin200("shared")(ctx)
	})
	fp := NewFastPathHandler(h)

	resp, ok := fp.TryHit(rawNoStore("/bypass", ""), time.Now())
	require.True(t, ok, "no-store request must serve via the direct bypass")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "BYPASS", hdrs["x-cache"])
	assert.Equal(t, "yes", hdrs["x-origin-marker"])
	assert.Equal(t, "13", hdrs["content-length"])
	assert.Equal(t, "origin-bypass", string(resp.Buffers[2]))
	assert.Equal(t, "BYPASS", resp.CacheResult)
	assert.Equal(t, string(api.SourceOrigin), resp.Source)
	assert.False(t, resp.CloseConn)
	fp.Release(resp)
}

// TestBypassDirect_SlowPathParity compares the direct response against what
// the slow path serves for the same no-store GET: same status, same body,
// same X-Cache attribution, and the same origin headers forwarded.
func TestBypassDirect_SlowPathParity(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set("X-Origin-Marker", "yes")
		ctx.Response.Header.Set(header.CacheControl, "private")
		_, _ = ctx.Write([]byte("origin-body"))
	}
	h := testHandler(t, upstream)
	fp := NewFastPathHandler(h)

	// Slow path.
	slow := testCtxWithHeader("GET", "http://example.com/p?k=v", header.CacheControl, "no-store")
	h.ServeRequest(slow)
	require.Equal(t, "BYPASS", respHeader(slow, header.XCache))
	require.Equal(t, "origin-body", string(slow.Response.Body()))
	require.Equal(t, "yes", respHeader(slow, "X-Origin-Marker"))
	require.Equal(t, "private", respHeader(slow, header.CacheControl))

	// Direct path.
	req := rawNoStore("/p", "k=v")
	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, slow.Response.StatusCode(), code)
	assert.Equal(t, string(slow.Response.Body()), string(resp.Buffers[2]))
	assert.Equal(t, "BYPASS", hdrs["x-cache"])
	assert.Equal(t, "yes", hdrs["x-origin-marker"])
	assert.Equal(t, "private", hdrs["cache-control"])
	fp.Release(resp)
}

// TestBypassDirect_OriginSeesRequest pins the origin-bound request build:
// method, path, query, Host, and every request header line (cookies included)
// cross to the origin exactly as the slow path's doFetchStream sends them.
func TestBypassDirect_OriginSeesRequest(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	got := map[string]string{}
	upstream := func(ctx *fasthttp.RequestCtx) {
		mu.Lock()
		defer mu.Unlock()
		got["method"] = string(ctx.Method())
		got["uri"] = string(ctx.RequestURI())
		got["host"] = string(ctx.Host())
		got["cookie"] = string(ctx.Request.Header.Peek(header.Cookie))
		got["x-app"] = string(ctx.Request.Header.Peek("X-App"))
		_, _ = ctx.Write([]byte("ok"))
	}
	h := testHandler(t, upstream)
	fp := NewFastPathHandler(h)

	req := rawNoStore("/p", "k=v&x=1")
	req.Headers[1] = api.RawHeader{Key: header.Cookie, Value: "sid=u"}
	req.Headers[2] = api.RawHeader{Key: "X-App", Value: "test"}
	req.NHeaders = 3
	req.RecomputeScanFlags()

	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	fp.Release(resp)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, "GET", got["method"])
	assert.Equal(t, "/p?k=v&x=1", got["uri"])
	assert.Equal(t, "example.com", got["host"])
	assert.Equal(t, "sid=u", got["cookie"])
	assert.Equal(t, "test", got["x-app"])
}

// TestBypassDirect_OriginXCacheSpoofDropped pins the attribution skip: an
// origin-supplied X-Cache (or legacy X-Cache-Source) must never reach the
// client — bouine's own BYPASS line is authoritative.
func TestBypassDirect_OriginXCacheSpoofDropped(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.XCache, "HIT")
		ctx.Response.Header.Set(header.XCacheSourceLegacy, "memory")
		_, _ = ctx.Write([]byte("x"))
	})
	fp := NewFastPathHandler(h)
	resp, ok := fp.TryHit(rawNoStore("/spoof", ""), time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "BYPASS", hdrs["x-cache"])
	assert.NotContains(t, hdrs, "x-cache-source")
	assert.NotContains(t, resp.Buffers[1], "X-Cache: HIT")
	fp.Release(resp)
}

// TestBypassDirect_ConnectionClose pins the connection-line composition:
// the request's close token and the origin's both propagate, matching
// appendDynamicHeaders' contract on the hit path.
func TestBypassDirect_ConnectionClose(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("x"))
	fp := NewFastPathHandler(h)

	req := rawNoStore("/close", "")
	req.Headers[1] = api.RawHeader{Key: header.Connection, Value: "close"}
	req.NHeaders = 2
	req.RecomputeScanFlags()
	// ConnectionClose is derived by the parser's scan (appendHeader); a
	// hand-built RawRequest sets the field directly.
	req.ConnectionClose = true
	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "close", hdrs["connection"])
	assert.True(t, resp.CloseConn)
	fp.Release(resp)

	req2 := rawNoStore("/keep", "")
	resp2, ok := fp.TryHit(req2, time.Now())
	require.True(t, ok)
	_, hdrs2 := parseDirectHead(t, resp2)
	assert.Equal(t, "keep-alive", hdrs2["connection"])
	assert.False(t, resp2.CloseConn)
	fp.Release(resp2)
}

// TestBypassDirect_TruncatedStreamResetsCL pins the truncated-CL reset: a
// stream shorter than the declared Content-Length serves what arrived with
// the composed Content-Length matching the bytes held (identity framing is
// always self-consistent).
func TestBypassDirect_TruncatedStreamResetsCL(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:   origin200("unused"),
		FastClient: &streamedFastClient{cl: 10, body: "short"},
		Store:      store,
	})
	fp := NewFastPathHandler(h)
	resp, ok := fp.TryHit(rawNoStore("/trunc", ""), time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "5", hdrs["content-length"], "CL must reset to the bytes held")
	assert.Equal(t, "short", string(resp.Buffers[2]))
	fp.Release(resp)
}

// TestBypassDirect_ShapeDeclines pins the post-fetch framing gates: unknown
// length (chunked), over-threshold bodies, and event-stream content types
// decline to the slow path's streaming — never a mis-framed writev.
func TestBypassDirect_ShapeDeclines(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		client FastClient
	}{
		{"chunked unknown length", &streamedFastClient{cl: -1, body: "hello"}},
		{"over-threshold length", &streamedFastClient{cl: bypassBufferMaxBytes + 1, body: "x"}},
		{"event-stream content type", &streamedFastClient{cl: 3, body: "x", ctype: "text/event-stream"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
			h := NewHandler(HandlerConfig{
				Upstream:   origin200("unused"),
				FastClient: tc.client,
				Store:      store,
			})
			fp := NewFastPathHandler(h)
			resp, ok := fp.TryHit(rawNoStore("/shape", ""), time.Now())
			require.False(t, ok, "unservable shape must decline to the slow path")
			require.Nil(t, resp)
		})
	}
}

// errFastClient fails every fetch; timeout controls the error class.
type errFastClient struct {
	timeout bool
}

func (c *errFastClient) Do(_ context.Context, _ *fasthttp.Request, _ *fasthttp.Response) error {
	if c.timeout {
		return fasthttp.ErrTimeout
	}
	return errors.New("boom")
}

func (c *errFastClient) DoDeadline(_ *fasthttp.Request, _ *fasthttp.Response, _ time.Time) error {
	return c.Do(context.Background(), nil, nil)
}

// TestBypassDirect_FetchErrors pins the error surfaces: timeout → 504,
// otherwise 502, both with X-Cache: BYPASS and the origin attribution (a
// fetch was dispatched), mirroring writeUpstreamError parity.
func TestBypassDirect_FetchErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		client *errFastClient
		code   int
		body   string
	}{
		{"timeout", &errFastClient{timeout: true}, 504, "upstream timeout"},
		{"generic", &errFastClient{}, 502, "upstream error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
			h := NewHandler(HandlerConfig{
				Upstream:   origin200("unused"),
				FastClient: tc.client,
				Store:      store,
			})
			fp := NewFastPathHandler(h)
			resp, ok := fp.TryHit(rawNoStore("/err", ""), time.Now())
			require.True(t, ok, "fetch errors serve the composed error, not a decline")
			code, hdrs := parseDirectHead(t, resp)
			assert.Equal(t, tc.code, code)
			assert.Equal(t, "BYPASS", hdrs["x-cache"])
			assert.Equal(t, tc.body, string(resp.Buffers[2]))
			assert.Equal(t, string(api.SourceOrigin), resp.Source)
			assert.Equal(t, fmt.Sprint(len(tc.body)), hdrs["content-length"])
			fp.Release(resp)
		})
	}
}

// TestBypassDirect_OverCap502 pins the maxResponseBytes gate: a declared
// Content-Length over the cap answers the slow path's 502 (writeUpstreamError
// parity), not a buffered serve.
func TestBypassDirect_OverCap502(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:         origin200("unused"),
		FastClient:       &streamedFastClient{cl: 4096, body: "x"},
		Store:            store,
		MaxResponseBytes: 1024,
	})
	fp := NewFastPathHandler(h)
	resp, ok := fp.TryHit(rawNoStore("/cap", ""), time.Now())
	require.True(t, ok)
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 502, code)
	assert.Equal(t, "BYPASS", hdrs["x-cache"])
	assert.Equal(t, string(api.SourceOrigin), resp.Source)
	fp.Release(resp)
}

// blockingFastClient holds every fetch until released; entered signals that
// the fetch (and its semaphore slot) is taken.
type blockingFastClient struct {
	entered chan struct{}
	release chan struct{}
}

func (c *blockingFastClient) Do(_ context.Context, _ *fasthttp.Request, _ *fasthttp.Response) error {
	c.entered <- struct{}{}
	<-c.release
	return errors.New("unblocked")
}

func (c *blockingFastClient) DoDeadline(req *fasthttp.Request, resp *fasthttp.Response, _ time.Time) error {
	return c.Do(context.Background(), req, resp)
}

// TestBypassDirect_ShedServes503 pins the fetch-shed surface: when the
// fetch-semaphore wait exceeds fetchWaitTimeout, the direct path answers
// 503 + Retry-After with the "bouine" source (writeShed503 parity — the
// origin was never reached).
func TestBypassDirect_ShedServes503(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	client := &blockingFastClient{entered: make(chan struct{}, 1), release: make(chan struct{})}
	h := NewHandler(HandlerConfig{
		Upstream:            origin200("unused"),
		FastClient:          client,
		Store:               store,
		MaxFetchConcurrency: 1,
		FetchWaitTimeout:    10 * time.Millisecond,
	})
	fp := NewFastPathHandler(h)

	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, ok := fp.TryHit(rawNoStore("/hold", ""), time.Now())
		require.True(t, ok)
		fp.Release(resp)
	}()
	<-client.entered // slot taken, fetch in flight

	resp, ok := fp.TryHit(rawNoStore("/shed", ""), time.Now())
	require.True(t, ok, "shed serves the composed 503")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 503, code)
	assert.Equal(t, "1", hdrs["retry-after"])
	assert.Equal(t, "BYPASS", hdrs["x-cache"])
	assert.Equal(t, string(api.SourceBouine), resp.Source)
	fp.Release(resp)

	close(client.release)
	<-done
}

// TestBypassDirect_Exclusions pins the pre-fetch decline set: every shape
// the direct path cannot serve byte-faithfully falls to the slow path
// exactly as before the direct path existed.
func TestBypassDirect_Exclusions(t *testing.T) {
	t.Parallel()

	newFP := func(mod func(*HandlerConfig)) *FastPathHandler {
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
		cfg := HandlerConfig{
			Upstream:   origin200("unused"),
			FastClient: &streamedFastClient{cl: 2, body: "ok"},
			Store:      store,
		}
		mod(&cfg)
		h := NewHandler(cfg)
		return NewFastPathHandler(h)
	}

	t.Run("store-constructed handler", func(t *testing.T) {
		t.Parallel()
		fp := NewFastPathHandlerFromStore(storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2}))
		resp, ok := fp.TryHit(rawNoStore("/x", ""), time.Now())
		require.False(t, ok)
		require.Nil(t, resp)
	})
	t.Run("no fast client", func(t *testing.T) {
		t.Parallel()
		fp := newFP(func(c *HandlerConfig) { c.FastClient = nil })
		resp, ok := fp.TryHit(rawNoStore("/x", ""), time.Now())
		require.False(t, ok)
		require.Nil(t, resp)
	})
	t.Run("strip prefix configured", func(t *testing.T) {
		t.Parallel()
		fp := newFP(func(c *HandlerConfig) { c.StripPrefix = "/api" })
		resp, ok := fp.TryHit(rawNoStore("/x", ""), time.Now())
		require.False(t, ok)
		require.Nil(t, resp)
	})
	t.Run("response rewrites configured", func(t *testing.T) {
		t.Parallel()
		fp := newFP(func(c *HandlerConfig) { c.ResponseHeaderSet = map[string]string{"X-R": "1"} })
		resp, ok := fp.TryHit(rawNoStore("/x", ""), time.Now())
		require.False(t, ok)
		require.Nil(t, resp)
	})
	t.Run("request rewrites configured", func(t *testing.T) {
		t.Parallel()
		fp := newFP(func(c *HandlerConfig) { c.RequestHeaderSet = map[string]string{"X-R": "1"} })
		resp, ok := fp.TryHit(rawNoStore("/x", ""), time.Now())
		require.False(t, ok)
		require.Nil(t, resp)
	})

	// Request-shape exclusions on a fully capable handler.
	fp := newFP(func(*HandlerConfig) {})
	declined := func(name string, req *api.RawRequest) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			resp, ok := fp.TryHit(req, time.Now())
			require.False(t, ok)
			require.Nil(t, resp)
		})
	}

	onlyIfCached := rawNoStore("/x", "")
	onlyIfCached.Headers[0].Value = "no-store, only-if-cached"
	onlyIfCached.RecomputeScanFlags()
	declined("only-if-cached 504s on the slow path", onlyIfCached)

	sse := rawNoStore("/x", "")
	sse.Headers[1] = api.RawHeader{Key: header.Accept, Value: "text/event-stream"}
	sse.NHeaders = 2
	sse.RecomputeScanFlags()
	declined("sse intent", sse)

	conditional := rawNoStore("/x", "")
	conditional.Headers[1] = api.RawHeader{Key: "If-None-Match", Value: `"v1"`}
	conditional.NHeaders = 2
	conditional.RecomputeScanFlags()
	declined("conditional", conditional)

	head := rawNoStore("/x", "")
	head.Method = "HEAD"
	declined("HEAD", head)

	post := rawNoStore("/x", "")
	post.Method = "POST"
	declined("POST", post)

	absolute := rawNoStore("/x", "")
	absolute.Path = "http://example.com/x"
	declined("absolute-form target", absolute)

	dots := rawNoStore("/a/../x", "")
	declined("path needing normalization", dots)
}

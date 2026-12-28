package cache

import (
	"context"
	"errors"
	"fmt"
	"os"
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

// parseDirectHead parses the composed Buffers into the status code and a
// lower-cased header map.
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

// TestBypassDirect_NoStoreTriggerServesOrigin pins the no-store trigger: a
// BYPASS-direct serve with the origin's content, never a store read.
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

// TestBypassDirect_SlowPathParity pins direct-vs-slow-path response parity
// (status, body, attribution, origin headers) for the same no-store GET.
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

// TestBypassDirect_OriginSeesRequest pins the origin-bound request build
// (method, path, query, Host, every request header line).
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
// origin-supplied X-Cache must never reach the client.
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

// TestBypassDirect_ConnectionClose pins the connection-line composition
// (request's close token and origin's both propagate).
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

// TestBypassDirect_TruncatedStreamResetsCL pins the truncated-CL reset: the
// composed Content-Length always matches the bytes held.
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

// TestBypassDirect_ShapeDeclines pins the post-fetch framing gates (unknown
// length, over-threshold, event-stream) declining to the slow path.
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

// TestBypassDirect_FetchErrors pins the error surfaces (504 timeout / 502,
// X-Cache BYPASS, origin attribution).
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

// TestBypassDirect_OverCap502 pins the maxResponseBytes over-cap 502.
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

// TestBypassDirect_ShedServes503 pins the shed 503 + Retry-After with the
// bouine source (the origin was never reached).
func TestBypassDirect_ShedServes503(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	client := &blockingFastClient{entered: make(chan struct{}, 1), release: make(chan struct{})}
	h := NewHandler(HandlerConfig{
		Upstream:         origin200("unused"),
		FastClient:       client,
		Store:            store,
		FetchSem:         make(chan struct{}, 1),
		FetchWaitTimeout: 10 * time.Millisecond,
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

// TestBypassDirect_Exclusions pins the decline set: every shape the direct
// path cannot serve byte-faithfully falls to the slow path.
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

// fakeDirectFetcher scripts a raw direct fetch for the cache-side tests.
type fakeDirectFetcher struct {
	res   *api.DirectFetchResult
	err   error
	calls int
	// reqHead captures the last request's head lines.
	reqHead []byte
}

func (f *fakeDirectFetcher) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	f.calls++
	f.reqHead = append([]byte(nil), fr.Head...)
	return f.res, f.err
}

// handlerWithDirect builds a capable handler around a scripted raw fetcher.
func handlerWithDirect(t *testing.T, df api.DirectFetcher) *FastPathHandler {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:    origin200("slow-path-fallback"),
		FastClient:  &testFastClient{handler: origin200("fasthttp-flow")},
		DirectFetch: df,
		Store:       store,
	})
	return NewFastPathHandler(h)
}

func TestBypassDirect_RawFetchServes(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{res: &api.DirectFetchResult{
		Status: 200,
		Head:   []byte("X-Origin-Marker: yes\r\n"),
		Body:   []byte("origin-body"),
	}}
	fp := handlerWithDirect(t, df)

	resp, ok := fp.TryHit(rawNoStore("/raw", ""), time.Now())
	require.True(t, ok, "the raw direct fetch must serve")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "BYPASS", hdrs["x-cache"])
	assert.Equal(t, "yes", hdrs["x-origin-marker"])
	assert.Equal(t, "11", hdrs["content-length"])
	assert.Equal(t, "origin-body", string(resp.Buffers[2]))
	assert.Equal(t, string(api.SourceOrigin), resp.Source)
	assert.False(t, resp.CloseConn)
	fp.Release(resp)
	require.Equal(t, 1, df.calls)
}

func TestBypassDirect_RawOriginClosePropagates(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{res: &api.DirectFetchResult{
		Status:    200,
		Head:      []byte("X-Origin-Marker: yes\r\n"),
		Body:      []byte("x"),
		CloseConn: true,
	}}
	fp := handlerWithDirect(t, df)
	resp, ok := fp.TryHit(rawNoStore("/raw", ""), time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "close", hdrs["connection"])
	assert.True(t, resp.CloseConn)
	fp.Release(resp)
}

func TestBypassDirect_RawShapeDeclines(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{err: api.ErrDirectFetchShape}
	fp := handlerWithDirect(t, df)
	resp, ok := fp.TryHit(rawNoStore("/raw", ""), time.Now())
	require.False(t, ok, "a shape decline must fall to the slow path")
	require.Nil(t, resp)
	require.Equal(t, 1, df.calls, "the raw fetcher must have been consulted")
}

func TestBypassDirect_RawUnsupportedFallsBack(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{err: api.ErrDirectFetchUnsupported}
	fp := handlerWithDirect(t, df)
	resp, ok := fp.TryHit(rawNoStore("/raw", ""), time.Now())
	require.True(t, ok, "unsupported pools keep the direct path via the fasthttp flow")
	require.NotNil(t, resp)
	assert.Equal(t, "fasthttp-flow", string(resp.Buffers[2]), "the fallback origin must have answered")
	fp.Release(resp)
}

func TestBypassDirect_RawFetchErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		code int
		body string
	}{
		{"timeout", os.ErrDeadlineExceeded, 504, "upstream timeout"},
		{"generic", errors.New("boom"), 502, "upstream error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fp := handlerWithDirect(t, &fakeDirectFetcher{err: tc.err})
			resp, ok := fp.TryHit(rawNoStore("/raw", ""), time.Now())
			require.True(t, ok)
			code, hdrs := parseDirectHead(t, resp)
			assert.Equal(t, tc.code, code)
			assert.Equal(t, "BYPASS", hdrs["x-cache"])
			assert.Equal(t, tc.body, string(resp.Buffers[2]))
			assert.Equal(t, string(api.SourceOrigin), resp.Source)
			fp.Release(resp)
		})
	}
}

// TestBuildDirectHead pins the raw head build: Host owned by the fetch client,
// AE/AL bucketed like rewriteOutboundAE, everything else verbatim.
func TestBuildDirectHead(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:   origin200("x"),
		FastClient: &testFastClient{handler: origin200("x")},
		Store:      store,
	})

	req := rawNoStore("/h", "k=v")
	req.Headers[1] = api.RawHeader{Key: header.Host, Value: "example.com:8080"}
	req.Headers[2] = api.RawHeader{Key: header.AcceptEncoding, Value: "br, gzip;q=0.5"}
	req.Headers[3] = api.RawHeader{Key: header.AcceptEncoding, Value: "deflate"}
	req.Headers[4] = api.RawHeader{Key: header.AcceptLanguage, Value: "fr-CA, en;q=0.3"}
	req.Headers[5] = api.RawHeader{Key: header.Cookie, Value: "sid=u"}
	req.NHeaders = 6
	req.RecomputeScanFlags()

	head := string(h.buildDirectHead(req))
	assert.Contains(t, head, "Cache-Control: no-store\r\n")
	assert.Contains(t, head, "Cookie: sid=u\r\n")
	assert.NotContains(t, head, "Host:", "the fetch client owns the Host line")
	assert.Contains(t, head, "Accept-Encoding: br\r\n", "the AE bucket replaces all AE lines")
	assert.NotContains(t, head, "deflate")
	assert.Contains(t, head, "Accept-Language: fr-CA\r\n", "the AL first value buckets")
}

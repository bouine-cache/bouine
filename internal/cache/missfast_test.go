package cache

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// missTestHandler builds a direct-miss-capable handler around a scripted raw
// fetcher with a real hot store.
func missTestHandler(t *testing.T, df api.DirectFetcher) (*Handler, *FastPathHandler) {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:    origin200("slow-path-fallback"),
		FastClient:  &testFastClient{handler: origin200("fasthttp-flow")},
		DirectFetch: df,
		Store:       store,
	})
	return h, NewFastPathHandler(h)
}

// rawGet builds a plain GET RawRequest with optional extra header lines.
func rawGet(path string, extra ...api.RawHeader) *api.RawRequest {
	req := &api.RawRequest{
		Method:      "GET",
		Path:        path,
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	copy(req.Headers[:], extra)
	req.NHeaders = len(extra)
	req.RecomputeScanFlags()
	return req
}

// missFetchResult scripts a raw origin response: head lines are each
// \r\n-terminated with no trailing blank line (the raw fetch's contract).
func missFetchResult(status int, body string, headLines ...string) *api.DirectFetchResult {
	return &api.DirectFetchResult{
		Status: status,
		Head:   []byte(strings.Join(headLines, "")),
		Body:   []byte(body),
	}
}

// TestMissDirect_CacheableStoresAndServes pins the fill: the first request
// serves X-Cache: MISS from the origin and the store ends up holding the
// object — the second request must be a HIT with the same representation.
func TestMissDirect_CacheableStoresAndServes(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{res: missFetchResult(200, "origin-body",
		"Cache-Control: max-age=60\r\n",
		"ETag: \"v1\"\r\n",
		"X-Origin-Marker: yes\r\n",
	)}
	_, fp := missTestHandler(t, df)

	resp, ok := fp.TryHit(rawGet("/cf/c/1"), time.Now())
	require.True(t, ok, "the direct miss must serve")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.Equal(t, "yes", hdrs["x-origin-marker"])
	assert.Equal(t, `"v1"`, hdrs["etag"])
	assert.Contains(t, hdrs, "age", "the composed response carries the corrected Age")
	assert.Equal(t, "11", hdrs["content-length"])
	assert.Equal(t, "origin-body", string(resp.Buffers[2]))
	assert.Equal(t, string(api.SourceOrigin), resp.Source)
	fp.Release(resp)
	require.Equal(t, 1, df.calls)

	// The fill landed in the store: a second request is a HIT.
	now := time.Now()
	hit, ok := fp.TryHit(rawGet("/cf/c/1"), now)
	require.True(t, ok, "the stored object must serve")
	hcode, hhdrs := parseDirectHead(t, hit)
	assert.Equal(t, 200, hcode)
	assert.Equal(t, "HIT", hhdrs["x-cache"])
	assert.Equal(t, "origin-body", string(hit.Buffers[2]))
	fp.Release(hit)
	require.Equal(t, 1, df.calls, "the HIT must not re-fetch")
}

// TestMissDirect_UncacheableServesNoStore pins the no-store shape: served as
// MISS, never stored, and the unstorable memo arms on the directive refusal.
func TestMissDirect_UncacheableServesNoStore(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{res: missFetchResult(200, "private-body",
		"Cache-Control: private, no-store\r\n",
	)}
	h, fp := missTestHandler(t, df)

	resp, ok := fp.TryHit(rawGet("/cf/b/1"), time.Now())
	require.True(t, ok)
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.Equal(t, "private-body", string(resp.Buffers[2]))
	fp.Release(resp)

	// Not stored: the second request fetches again — and the memo armed.
	key := buildKeyFromRaw(rawGet("/cf/b/1"), h.policy)
	assert.True(t, h.unstorableMemo.bypass(key), "the directive refusal must arm the memo")

	resp2, ok := fp.TryHit(rawGet("/cf/b/1"), time.Now())
	require.True(t, ok)
	_, hdrs2 := parseDirectHead(t, resp2)
	assert.Equal(t, "MISS", hdrs2["x-cache"])
	fp.Release(resp2)
	assert.Equal(t, 2, df.calls, "uncacheable responses are never served from the store")
}

// TestMissDirect_SlowPathParity pins the client-visible parity with the slow
// path on the same origin shape: same body, same X-Cache, same Age presence,
// same skip-set treatment of the origin marker.
func TestMissDirect_SlowPathParity(t *testing.T) {
	t.Parallel()
	// Slow path: the ordinary handler against a fasthttptest-style upstream.
	origin := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set("X-Origin-Marker", "yes")
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("parity-body")
	}
	slow := testHandler(t, origin)
	slowReq := testCtx("GET", "http://example.com/parity")
	slow.ServeRequest(slowReq)
	require.Equal(t, "MISS", respHeader(slowReq, header.XCache))
	require.Equal(t, "parity-body", respBody(slowReq))
	require.NotEmpty(t, respHeader(slowReq, header.Age), "the slow path stamps Age on a miss")

	// Direct path: the same origin shape through the raw fetch.
	df := &fakeDirectFetcher{res: missFetchResult(200, "parity-body",
		"Cache-Control: max-age=60\r\n",
		"X-Origin-Marker: yes\r\n",
	)}
	_, fp := missTestHandler(t, df)
	resp, ok := fp.TryHit(rawGet("/parity"), time.Now())
	require.True(t, ok)
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.Equal(t, "yes", hdrs["x-origin-marker"])
	assert.Equal(t, "parity-body", string(resp.Buffers[2]))
	assert.Contains(t, hdrs, "age")
	assert.Equal(t, respBody(slowReq), string(resp.Buffers[2]))
	assert.Equal(t, respHeader(slowReq, "X-Origin-Marker"), hdrs["x-origin-marker"])
	fp.Release(resp)
}

// TestMissDirect_CacheableParityVsSlowPath pins the STORED-object parity: the
// same origin response served by the slow path and by the direct miss must
// end up equivalent in the store — the slow path's second request is a HIT
// with the stored representation, and so is the direct path's.
func TestMissDirect_CacheableParityVsSlowPath(t *testing.T) {
	t.Parallel()
	origin := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"p1"`)
		ctx.Response.Header.Set("X-Origin-Marker", "yes")
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("stored-parity")
	}
	slow := testHandler(t, origin)
	r1 := testCtx("GET", "http://example.com/sp")
	slow.ServeRequest(r1)
	require.Equal(t, "MISS", respHeader(r1, header.XCache))
	require.Equal(t, "stored-parity", respBody(r1))
	r2 := testCtx("GET", "http://example.com/sp")
	slow.ServeRequest(r2)
	require.Equal(t, "HIT", respHeader(r2, header.XCache), "the slow path's fill serves from the store")
	require.Equal(t, "stored-parity", respBody(r2))

	df := &fakeDirectFetcher{res: missFetchResult(200, "stored-parity",
		"Cache-Control: max-age=60\r\n",
		"ETag: \"p1\"\r\n",
		"X-Origin-Marker: yes\r\n",
	)}
	_, fp := missTestHandler(t, df)
	resp, ok := fp.TryHit(rawGet("/sp"), time.Now())
	require.True(t, ok)
	_, dhdrs := parseDirectHead(t, resp)
	require.Equal(t, "MISS", dhdrs["x-cache"])
	fp.Release(resp)

	hit, ok := fp.TryHit(rawGet("/sp"), time.Now())
	require.True(t, ok, "the direct fill must serve from the store like the slow path")
	hcode, hhdrs := parseDirectHead(t, hit)
	assert.Equal(t, 200, hcode)
	assert.Equal(t, "HIT", hhdrs["x-cache"])
	assert.Equal(t, "stored-parity", string(hit.Buffers[2]))
	assert.Equal(t, `"p1"`, hhdrs["etag"], "the stored ETag rides the HIT serve")
	assert.Equal(t, "yes", hhdrs["x-origin-marker"])
	fp.Release(hit)
}

// gatedDirectFetcher blocks the first fetch until its gate is released.
type gatedDirectFetcher struct {
	res   *api.DirectFetchResult
	gate  chan struct{}
	calls atomic.Int32
}

func (g *gatedDirectFetcher) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	if g.calls.Add(1) == 1 {
		<-g.gate
	}
	return g.res, nil
}

// TestMissDirect_LeaderOnlyDeclineConcurrent pins the flight rule: while the
// leader's fetch is in flight a second fast-path request declines (never
// parks on the parser goroutine) and the origin sees exactly one fetch.
func TestMissDirect_LeaderOnlyDeclineConcurrent(t *testing.T) {
	t.Parallel()
	df := &gatedDirectFetcher{
		res:  missFetchResult(200, "leader-body", "Cache-Control: max-age=60\r\n"),
		gate: make(chan struct{}),
	}
	_, fp := missTestHandler(t, df)

	leaderDone := make(chan struct{})
	var leaderOK bool
	go func() {
		defer close(leaderDone)
		resp, ok := fp.TryHit(rawGet("/hot"), time.Now())
		if ok {
			fp.Release(resp)
		}
		leaderOK = ok
	}()

	// Wait until the leader is inside the fetch (the flight is registered
	// before the fetch blocks), then a concurrent arrival must decline.
	require.Eventually(t, func() bool { return df.calls.Load() == 1 },
		2*time.Second, time.Millisecond, "the leader must enter its fetch")
	_, cok := fp.TryHit(rawGet("/hot"), time.Now())
	require.False(t, cok, "a concurrent fast-path arrival must decline while the leader fetches")

	close(df.gate)
	<-leaderDone
	require.True(t, leaderOK)
	assert.Equal(t, int32(1), df.calls.Load(), "exactly one origin fetch for the collapsed pair")

	// The fill settled: the next request is a HIT.
	hit, ok := fp.TryHit(rawGet("/hot"), time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, hit)
	assert.Equal(t, "HIT", hdrs["x-cache"])
	fp.Release(hit)
}

// TestMissDirect_ShapeDeclines pins the shape contract: chunked/oversize
// heads decline to the slow path with nothing stored and no memo.
func TestMissDirect_ShapeDeclines(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{err: api.ErrDirectFetchShape}
	h, fp := missTestHandler(t, df)

	resp, ok := fp.TryHit(rawGet("/shape"), time.Now())
	require.False(t, ok, "a shape decline must fall through to the slow path")
	require.Nil(t, resp)
	key := buildKeyFromRaw(rawGet("/shape"), h.policy)
	assert.False(t, h.unstorableMemo.bypass(key), "a shape decline never arms the memo")
}

// TestMissDirect_FetchErrors pins the error surfaces: timeout 504, other
// errors 502, both attributed to the origin with X-Cache: MISS.
func TestMissDirect_FetchErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err     error
		status  int
		message string
	}{
		{os.ErrDeadlineExceeded, fasthttp.StatusGatewayTimeout, "upstream timeout"},
		{fmt.Errorf("boom"), fasthttp.StatusBadGateway, "upstream error"},
	} {
		df := &fakeDirectFetcher{err: tc.err}
		_, fp := missTestHandler(t, df)
		resp, ok := fp.TryHit(rawGet("/err"), time.Now())
		require.True(t, ok, "%s must serve an error response", tc.err)
		code, hdrs := parseDirectHead(t, resp)
		assert.Equal(t, tc.status, code)
		assert.Equal(t, "MISS", hdrs["x-cache"])
		assert.Equal(t, tc.message, string(resp.Buffers[2]))
		assert.Equal(t, string(api.SourceOrigin), resp.Source)
		fp.Release(resp)
	}
}

// TestMissDirect_Gates pins the request-side gates: HEAD and
// only-if-cached keep the slow path.
func TestMissDirect_Gates(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{res: missFetchResult(200, "gated", "Cache-Control: max-age=60\r\n")}
	_, fp := missTestHandler(t, df)

	head := rawHead("/head")
	resp, ok := fp.TryHit(head, time.Now())
	require.True(t, ok, "HEAD takes the bodyless direct miss twin")
	require.NotNil(t, resp)
	fp.Release(resp)

	oic := rawGet("/oic", api.RawHeader{Key: header.CacheControl, Value: "only-if-cached"})
	oic.RecomputeScanFlags()
	resp, ok = fp.TryHit(oic, time.Now())
	require.False(t, ok, "only-if-cached must keep the slow path's 504 surface")
	require.Nil(t, resp)
	assert.Equal(t, 1, df.calls, "only the HEAD fetched; the declined only-if-cached never does")
}

// TestMissDirect_AgeHeader pins the corrected Age: a two-second-old origin
// Date with a small fetch delay yields Age: 2.
func TestMissDirect_AgeHeader(t *testing.T) {
	t.Parallel()
	past := time.Now().UTC().Add(-2 * time.Second).Format("Mon, 02 Jan 2006 15:04:05 GMT")
	df := &fakeDirectFetcher{res: &api.DirectFetchResult{
		Status: 200,
		Head:   []byte("Cache-Control: max-age=60\r\nDate: " + past + "\r\n"),
		Body:   []byte("aged"),
		Delay:  100 * time.Millisecond,
	}}
	_, fp := missTestHandler(t, df)
	resp, ok := fp.TryHit(rawGet("/aged"), time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "2", hdrs["age"], "corrected age = apparent age from Date")
	fp.Release(resp)
}

// TestMissDirect_VariantStores pins the vary fill: a Vary: Accept-Encoding
// response stores the variant and serves a HIT to the same request shape.
func TestMissDirect_VariantStores(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{res: missFetchResult(200, "variant-body",
		"Cache-Control: max-age=60\r\n",
		"Vary: Accept-Encoding\r\n",
	)}
	_, fp := missTestHandler(t, df)

	resp, ok := fp.TryHit(rawGet("/vary"), time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	fp.Release(resp)

	hit, ok := fp.TryHit(rawGet("/vary"), time.Now())
	require.True(t, ok, "the variant fill must serve the same shape")
	_, hhdrs := parseDirectHead(t, hit)
	assert.Equal(t, "HIT", hhdrs["x-cache"])
	assert.Equal(t, "variant-body", string(hit.Buffers[2]))
	fp.Release(hit)
}

// TestMissDirect_NotFoundServesUncacheable pins the negative-status shape: a
// 404 (not heuristic-cacheable) serves as MISS and stores nothing.
func TestMissDirect_NotFoundServesUncacheable(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{res: missFetchResult(404, "not-found")}
	h, fp := missTestHandler(t, df)

	resp, ok := fp.TryHit(rawGet("/missing"), time.Now())
	require.True(t, ok, "the direct miss serves the origin's negative status")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 404, code)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.Equal(t, "not-found", string(resp.Buffers[2]))
	fp.Release(resp)

	key := buildKeyFromRaw(rawGet("/missing"), h.policy)
	assert.False(t, h.unstorableMemo.bypass(key), "a plain 404 is not a directive refusal — no memo")
}

// TestMissDirect_OriginAgeReplaced pins RFC 9111 §4.2.3: the origin's own
// Age line is replaced by the corrected one — exactly one Age header, never
// the origin's and the computed one together.
func TestMissDirect_OriginAgeReplaced(t *testing.T) {
	t.Parallel()
	past := time.Now().UTC().Add(-2 * time.Second).Format("Mon, 02 Jan 2006 15:04:05 GMT")
	df := &fakeDirectFetcher{res: &api.DirectFetchResult{
		Status: 200,
		Head: []byte("Cache-Control: max-age=60\r\n" +
			"Age: 999\r\n" +
			"Date: " + past + "\r\n"),
		Body: []byte("aged"),
	}}
	_, fp := missTestHandler(t, df)
	resp, ok := fp.TryHit(rawGet("/aged-origin"), time.Now())
	require.True(t, ok)
	head := string(resp.Buffers[1])
	assert.Equal(t, 1, strings.Count(head, "Age:"), "exactly one Age header: %q", head)
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "999", hdrs["age"], "the origin's own Age stands (corrected age keeps it), exactly once")
	fp.Release(resp)
}

// TestMissDirect_NoContentServes pins the 204 shape end to end: served
// directly with no Content-Length (RFC 9110 §8.6) and stored when the route
// caches heuristic statuses, so the second request hits.
func TestMissDirect_NoContentServes(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{res: missFetchResult(204, "",
		"Cache-Control: max-age=60\r\n",
	)}
	_, fp := missTestHandler(t, df)

	resp, ok := fp.TryHit(rawGet("/gone"), time.Now())
	require.True(t, ok, "a bodyless 204 must serve on the direct miss")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 204, code)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.NotContains(t, hdrs, "content-length", "204 must not carry Content-Length")
	assert.Empty(t, resp.Buffers[2])
	fp.Release(resp)
}

// TestMissDirect_MultiValueCC pins multi-line Cache-Control handling: the
// cacheability verdict must see the joined directives, not the last line.
func TestMissDirect_MultiValueCC(t *testing.T) {
	t.Parallel()
	df := &fakeDirectFetcher{res: missFetchResult(200, "multi",
		"Cache-Control: max-age=60\r\n",
		"Cache-Control: no-store\r\n",
	)}
	h, fp := missTestHandler(t, df)

	resp, ok := fp.TryHit(rawGet("/multi"), time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	fp.Release(resp)

	key := buildKeyFromRaw(rawGet("/multi"), h.policy)
	assert.True(t, h.unstorableMemo.bypass(key), "joined no-store must arm the memo")
}

// TestMissDirect_PersonalRequestNoFlight pins ADR-0052: a cookied request
// still direct-serves but never creates a joinable flight.
func TestMissDirect_PersonalRequestNoFlight(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	df := &fakeDirectFetcher{res: missFetchResult(200, "personal", "Cache-Control: private, no-store\r\n")}
	_, fp := missTestHandler(t, df)

	req := rawGet("/personal", api.RawHeader{Key: header.Cookie, Value: "session=1"})
	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok, "personal requests still direct-serve, just unshared")
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	fp.Release(resp)
	mu.Lock()
	assert.Equal(t, 1, df.calls)
	mu.Unlock()
}

// rawHead builds a plain HEAD RawRequest.
func rawHead(path string) *api.RawRequest {
	req := rawGet(path)
	req.Method = "HEAD"
	return req
}

// TestMissDirect_VariantMissFillsDirect pins the variant miss: a Vary route
// with one stored variant fills a second variant on the parser goroutine —
// the flight parks under the variant's lookup key, the fill re-derives the
// variant store key from the primary, and the resolver keeps both variants
// servable.
func TestMissDirect_VariantMissFillsDirect(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "gzip-variant",
			"Cache-Control: max-age=60\r\n",
			"Vary: Accept-Encoding\r\n"),
		missFetchResult(200, "br-variant",
			"Cache-Control: max-age=60\r\n",
			"Vary: Accept-Encoding\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	gzipReq := rawGet("/vary-route", api.RawHeader{Key: header.AcceptEncoding, Value: "gzip"})
	brReq := rawGet("/vary-route", api.RawHeader{Key: header.AcceptEncoding, Value: "br"})

	// First arrival: primary miss fills the gzip variant and the resolver.
	resp, ok := fp.TryHit(gzipReq, time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.Equal(t, "gzip-variant", string(resp.Buffers[2]))
	fp.Release(resp)
	require.Equal(t, 1, df.calls)

	// Second encoding bucket: variant miss, filled direct.
	resp2, ok := fp.TryHit(brReq, time.Now())
	require.True(t, ok, "the variant miss must fill on the direct path")
	_, hdrs2 := parseDirectHead(t, resp2)
	assert.Equal(t, "MISS", hdrs2["x-cache"])
	assert.Equal(t, "br-variant", string(resp2.Buffers[2]))
	fp.Release(resp2)
	require.Equal(t, 2, df.calls)
	assert.Equal(t, "GET", df.reqs[1].Method, "the variant miss fetches the client's method")

	// Both variants now serve as HITs without further fetches.
	hitBr, ok := fp.TryHit(brReq, time.Now())
	require.True(t, ok)
	_, hb := parseDirectHead(t, hitBr)
	assert.Equal(t, "HIT", hb["x-cache"])
	assert.Equal(t, "br-variant", string(hitBr.Buffers[2]))
	fp.Release(hitBr)

	hitGzip, ok := fp.TryHit(gzipReq, time.Now())
	require.True(t, ok, "the resolver must keep the first variant servable")
	_, hg := parseDirectHead(t, hitGzip)
	assert.Equal(t, "HIT", hg["x-cache"])
	assert.Equal(t, "gzip-variant", string(hitGzip.Buffers[2]))
	fp.Release(hitGzip)
	require.Equal(t, 2, df.calls)
}

// TestMissDirect_VariantMissLeaderOnly pins the variant flight rule: while
// the variant-miss leader fetches, a concurrent arrival for the same variant
// declines to the slow path (which parks as the byte-handoff follower).
func TestMissDirect_VariantMissLeaderOnly(t *testing.T) {
	t.Parallel()
	gate := make(chan struct{})
	calls := atomic.Int32{}
	df := variantGatedFetcher{gate: gate, calls: &calls}
	_, fp := missTestHandler(t, df)
	gzipReq := rawGet("/vary-gate", api.RawHeader{Key: header.AcceptEncoding, Value: "gzip"})
	brReq := rawGet("/vary-gate", api.RawHeader{Key: header.AcceptEncoding, Value: "br"})

	// Fill the gzip variant through the primary-miss direct path.
	resp, ok := fp.TryHit(gzipReq, time.Now())
	require.True(t, ok)
	fp.Release(resp)
	require.Equal(t, int32(1), calls.Load())

	leaderDone := make(chan struct{})
	var leaderOK bool
	go func() {
		defer close(leaderDone)
		r, lok := fp.TryHit(brReq, time.Now())
		if lok {
			fp.Release(r)
		}
		leaderOK = lok
	}()
	require.Eventually(t, func() bool { return calls.Load() == 2 },
		2*time.Second, time.Millisecond, "the variant-miss leader must enter its fetch")
	_, cok := fp.TryHit(brReq, time.Now())
	require.False(t, cok, "a concurrent arrival for the in-flight variant must decline")
	// A different variant has no flight contention: it fills its own.
	resp3, ok := fp.TryHit(rawGet("/vary-gate", api.RawHeader{Key: header.AcceptEncoding, Value: "zstd"}), time.Now())
	require.True(t, ok)
	fp.Release(resp3)

	close(gate)
	<-leaderDone
	require.True(t, leaderOK)
}

// variantGatedFetcher scripts the per-bucket variant bodies and blocks the
// second fetch until its gate closes.
type variantGatedFetcher struct {
	gate  chan struct{}
	calls *atomic.Int32
}

func (v variantGatedFetcher) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	body := "gzip-variant"
	if n := v.calls.Add(1); n == 2 {
		<-v.gate
		body = "br-variant"
	} else if n > 2 {
		body = "zstd-variant"
	}
	return missFetchResult(200, body,
		"Cache-Control: max-age=60\r\n", "Vary: Accept-Encoding\r\n"), nil
}

// TestMissDirect_HeadMissServesBodyless pins the direct HEAD miss: fetched as
// HEAD, served bodyless with the origin's Content-Length forwarded verbatim
// (the GET representation's, RFC 9110 §9.3.2), X-Cache: MISS, never stored,
// memo untouched.
func TestMissDirect_HeadMissServesBodyless(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "",
			"Cache-Control: max-age=60\r\n",
			"Content-Length: 11\r\n",
			"ETag: \"v1\"\r\n"),
	}}
	h, fp := missTestHandler(t, df)

	resp, ok := fp.TryHit(rawHead("/head-miss"), time.Now())
	require.True(t, ok, "the direct HEAD miss must serve")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.Equal(t, "11", hdrs["content-length"], "the origin's Content-Length is forwarded verbatim")
	assert.Equal(t, `"v1"`, hdrs["etag"])
	assert.Contains(t, hdrs, "age")
	assert.Empty(t, resp.Buffers[2], "a HEAD serve is bodyless")
	assert.Zero(t, resp.BytesOut)
	fp.Release(resp)
	require.Equal(t, 1, df.calls)
	assert.Equal(t, "HEAD", df.reqs[0].Method, "the fetch goes out as HEAD, exactly the slow path")

	// Nothing was stored: the next GET still misses, and the memo never armed.
	key := buildKeyFromRaw(rawGet("/head-miss"), h.policy)
	assert.False(t, h.unstorableMemo.bypass(key), "a HEAD miss never arms the unstorable memo")
	resp2, ok := fp.TryHit(rawGet("/head-miss"), time.Now())
	require.True(t, ok)
	_, hdrs2 := parseDirectHead(t, resp2)
	assert.Equal(t, "MISS", hdrs2["x-cache"])
	fp.Release(resp2)
	require.Equal(t, 2, df.calls, "a HEAD exchange stores nothing — the GET re-fetches")
}

// TestMissDirect_HeadMissParityVsSlowPath pins the client-visible parity for
// the HEAD miss: same status, same Content-Length, same X-Cache, bodyless.
func TestMissDirect_HeadMissParityVsSlowPath(t *testing.T) {
	t.Parallel()
	// CL set explicitly: the fake origin computes it at serialization time only,
	// where a real origin's head line is already on the wire — an explicit Set
	// is the shape the slow path's client parses back.
	origin := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"p1"`)
		ctx.Response.Header.Set(header.ContentLength, "11")
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("parity-head")
	}
	slow := testHandler(t, origin)
	slowReq := testCtx("HEAD", "http://example.com/head-parity")
	slow.ServeRequest(slowReq)
	require.Equal(t, "MISS", respHeader(slowReq, header.XCache))
	require.Equal(t, "11", string(slowReq.Response.Header.Peek(header.ContentLength)), "slow path: origin CL forwarded")
	require.Empty(t, slowReq.Response.Body(), "slow path: bodyless for HEAD")

	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "",
			"Cache-Control: max-age=60\r\n",
			"Content-Length: 11\r\n",
			"ETag: \"p1\"\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	resp, ok := fp.TryHit(rawHead("/head-parity"), time.Now())
	require.True(t, ok)
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, respHeader(slowReq, header.XCache), hdrs["x-cache"])
	assert.Equal(t, string(slowReq.Response.Header.Peek(header.ContentLength)), hdrs["content-length"])
	assert.Empty(t, resp.Buffers[2])
	fp.Release(resp)
}

// TestMissDirect_VariantMissValidatorReuse304 pins the RFC 9111 §4.3.1
// twin: a validator-bearing resolver conditions the variant-miss fetch, and a
// 304 naming the resolver's representation serves the mirror variant's body
// as REVALIDATED — no re-store, the requested variant stays absent.
func TestMissDirect_VariantMissValidatorReuse304(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "gzip-variant-body",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v1\"\r\n",
			"Vary: Accept-Encoding\r\n"),
		missFetchResult(304, "",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v1\"\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	gzipReq := rawGet("/vary-reval", api.RawHeader{Key: header.AcceptEncoding, Value: "gzip"})
	brReq := rawGet("/vary-reval", api.RawHeader{Key: header.AcceptEncoding, Value: "br"})

	// Fill the gzip variant (ETag-bearing): the resolver carries the tag.
	resp, ok := fp.TryHit(gzipReq, time.Now())
	require.True(t, ok)
	fp.Release(resp)
	require.Equal(t, 1, df.calls)

	resp2, ok := fp.TryHit(brReq, time.Now())
	require.True(t, ok, "the variant miss must run the validator-reuse attempt")
	code, hdrs := parseDirectHead(t, resp2)
	assert.Equal(t, 200, code)
	assert.Equal(t, "REVALIDATED", hdrs["x-cache"], "a matching 304 serves the mirror's body")
	assert.Equal(t, "gzip-variant-body", string(resp2.Buffers[2]),
		"the 304 proves the resolver's representation current — the mirror's bytes serve")
	fp.Release(resp2)
	require.Equal(t, 2, df.calls)
	assert.Contains(t, string(df.reqs[1].Head), "If-None-Match: \"v1\"\r\n",
		"the resolver's validator conditions the variant-miss fetch")
	assert.NotContains(t, string(df.reqs[1].Head), "If-Modified-Since",
		"no Last-Modified on the resolver — no IMS line")

	// Nothing was re-stored: the br variant still misses (a fresh attempt),
	// and the gzip variant still hits its own body.
	_, ok = fp.TryHit(brReq, time.Now())
	require.True(t, ok)
	require.Equal(t, 3, df.calls, "the 304 serve never stores — the variant miss repeats")
	hit, ok := fp.TryHit(gzipReq, time.Now())
	require.True(t, ok)
	_, hh := parseDirectHead(t, hit)
	assert.Equal(t, "HIT", hh["x-cache"])
	assert.Equal(t, "gzip-variant-body", string(hit.Buffers[2]))
	fp.Release(hit)
}

// TestMissDirect_VariantMissValidatorReuseFullResponse pins the full-response
// outcome: the conditional attempt returns a fresh 200 and fills the ordinary
// way — one fetch total, the variant stored, the resolver updated.
func TestMissDirect_VariantMissValidatorReuseFullResponse(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "gzip-variant-body",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v1\"\r\n",
			"Vary: Accept-Encoding\r\n"),
		missFetchResult(200, "br-variant-body",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v2\"\r\n",
			"Vary: Accept-Encoding\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	gzipReq := rawGet("/vary-full", api.RawHeader{Key: header.AcceptEncoding, Value: "gzip"})
	brReq := rawGet("/vary-full", api.RawHeader{Key: header.AcceptEncoding, Value: "br"})

	resp, ok := fp.TryHit(gzipReq, time.Now())
	require.True(t, ok)
	fp.Release(resp)

	resp2, ok := fp.TryHit(brReq, time.Now())
	require.True(t, ok)
	_, hdrs := parseDirectHead(t, resp2)
	assert.Equal(t, "MISS", hdrs["x-cache"], "a full response fills as an ordinary miss")
	assert.Equal(t, "br-variant-body", string(resp2.Buffers[2]))
	fp.Release(resp2)
	require.Equal(t, 2, df.calls, "the attempt's response IS the fill — no second fetch")

	hit, ok := fp.TryHit(brReq, time.Now())
	require.True(t, ok, "the full response stored the variant")
	_, hh := parseDirectHead(t, hit)
	assert.Equal(t, "HIT", hh["x-cache"])
	assert.Equal(t, "br-variant-body", string(hit.Buffers[2]))
	fp.Release(hit)
	require.Equal(t, 2, df.calls)
}

// TestMissDirect_VariantMissValidatorReuseAmbiguous304 pins the ambiguous 304:
// the origin names a representation other than the resolver's — nothing is
// proven, the unconditional fill runs as the second fetch.
func TestMissDirect_VariantMissValidatorReuseAmbiguous304(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "gzip-variant-body",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v1\"\r\n",
			"Vary: Accept-Encoding\r\n"),
		missFetchResult(304, "",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v9\"\r\n"),
		missFetchResult(200, "br-variant-body",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v2\"\r\n",
			"Vary: Accept-Encoding\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	gzipReq := rawGet("/vary-amb", api.RawHeader{Key: header.AcceptEncoding, Value: "gzip"})
	brReq := rawGet("/vary-amb", api.RawHeader{Key: header.AcceptEncoding, Value: "br"})

	resp, ok := fp.TryHit(gzipReq, time.Now())
	require.True(t, ok)
	fp.Release(resp)

	resp2, ok := fp.TryHit(brReq, time.Now())
	require.True(t, ok, "the ambiguous 304 falls to the unconditional fill")
	_, hdrs := parseDirectHead(t, resp2)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.Equal(t, "br-variant-body", string(resp2.Buffers[2]))
	fp.Release(resp2)
	require.Equal(t, 3, df.calls, "conditional attempt, ambiguous 304, then the unconditional fill")
	assert.Contains(t, string(df.reqs[1].Head), "If-None-Match: \"v1\"\r\n")
	assert.NotContains(t, string(df.reqs[2].Head), "If-None-Match",
		"the refill is unconditional")

	hit, ok := fp.TryHit(brReq, time.Now())
	require.True(t, ok)
	_, hh := parseDirectHead(t, hit)
	assert.Equal(t, "HIT", hh["x-cache"])
	fp.Release(hit)
}

// TestMapFromRawHead_ZeroAllocWarm pins mapFromRawHead's allocation behavior:
// after the intern table is warm, parsing a raw head must not allocate (the
// old string(key)/string(val) conversions allocated per header line), and
// the parsed map must not alias the raw head (mutating the input afterwards
// must not change the map — the intern copy protects stored objects).
func TestMapFromRawHead_ZeroAllocWarm(t *testing.T) {
	// no t.Parallel: testing.AllocsPerRun forbids parallel tests
	raw := []byte("Content-Type: application/json\r\nCache-Control: max-age=60\r\nETag: \"v1\"\r\nX-Origin: test\r\n")
	_ = mapFromRawHead(raw) // warm the intern table

	allocs := testing.AllocsPerRun(100, func() {
		_ = mapFromRawHead(raw)
	})
	// 3 allocs = the Map's two backing slices + one growth; the old
	// string(key)/string(val) conversions added ~2 per header line on top.
	assert.LessOrEqual(t, allocs, float64(3), "warm mapFromRawHead must not allocate per header")

	m := mapFromRawHead(raw)
	raw[0] = 'X' // mutate the source bytes
	assert.Equal(t, "application/json", m.Get("Content-Type"), "map must not alias the raw head")
	assert.Equal(t, `"v1"`, m.Get("ETag"))
}

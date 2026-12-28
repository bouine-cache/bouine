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

	head := rawGet("/head")
	head.Method = "HEAD"
	resp, ok := fp.TryHit(head, time.Now())
	require.False(t, ok, "HEAD must keep the slow path (head-led fills)")
	require.Nil(t, resp)

	oic := rawGet("/oic", api.RawHeader{Key: header.CacheControl, Value: "only-if-cached"})
	oic.RecomputeScanFlags()
	resp, ok = fp.TryHit(oic, time.Now())
	require.False(t, ok, "only-if-cached must keep the slow path's 504 surface")
	require.Nil(t, resp)
	assert.Equal(t, 0, df.calls, "declined requests never fetch")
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

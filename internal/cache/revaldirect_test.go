package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// scriptDirectFetcher plays a queue of scripted raw fetches.
type scriptDirectFetcher struct {
	results []*api.DirectFetchResult
	errs    []error
	calls   int
	reqs    []api.DirectFetchRequest
}

func (s *scriptDirectFetcher) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	i := s.calls
	s.calls++
	s.reqs = append(s.reqs, fr)
	if i < len(s.errs) && s.errs[i] != nil {
		return nil, s.errs[i]
	}
	if i < len(s.results) {
		return s.results[i], nil
	}
	return s.results[len(s.results)-1], nil
}

// revalFill stores a fresh object through the direct miss so the test has a
// stale object to revalidate; the TTL is the fill's max-age.
func revalFill(t *testing.T, fp *FastPathHandler, df *scriptDirectFetcher, cc string, t0 time.Time) {
	t.Helper()
	first := df.results[0]
	resp, ok := fp.TryHit(rawGet("/cf/c/1"), t0)
	require.True(t, ok, "the fill must serve")
	fp.Release(resp)
	require.Equal(t, 1, df.calls)
	require.Equal(t, 200, first.Status, "the scripted fill must be the 200")
	require.Contains(t, string(first.Head), cc, "the fill's freshness")
}

// TestRevalDirect_304ServesStoredAndRefreshes pins the money path: a stale
// object revalidates inline, the 304's conditional crosses the wire, the
// stored body serves as REVALIDATED, and the store comes back fresh.
func TestRevalDirect_304ServesStoredAndRefreshes(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "origin-body-v1",
			"Cache-Control: max-age=1\r\n",
			"ETag: \"v1\"\r\n"),
		missFetchResult(304, "",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v1\"\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "max-age=1", t0)

	resp, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok, "the direct revalidation must serve")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "REVALIDATED", hdrs["x-cache"])
	assert.Equal(t, "origin-body-v1", string(resp.Buffers[2]), "a 304 serves the stored body")
	assert.Contains(t, hdrs, "age", "the REVALIDATED response carries Age")
	fp.Release(resp)
	require.Equal(t, 2, df.calls)
	assert.Contains(t, string(df.reqs[1].Head), "If-None-Match: \"v1\"\r\n",
		"the stored validator crosses the wire")

	// The refresh landed in the store: a later request is a HIT without a fetch.
	hit, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(3*time.Second))
	require.True(t, ok, "the refreshed object must serve")
	_, hh := parseDirectHead(t, hit)
	assert.Equal(t, "HIT", hh["x-cache"])
	fp.Release(hit)
	require.Equal(t, 2, df.calls, "the HIT must not re-fetch")
}

// TestRevalDirect_ErrorServesStale pins the fallback: a fetch error serves the
// stale object (X-Cache: STALE) exactly where the slow path serves stale.
func TestRevalDirect_ErrorServesStale(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "stale-body",
			"Cache-Control: max-age=1\r\n",
			"ETag: \"v1\"\r\n"),
	}, errs: []error{nil, errDialFailed}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "max-age=1", t0)

	resp, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok, "a connection error falls back to the stale object")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "STALE", hdrs["x-cache"])
	assert.Equal(t, "stale-body", string(resp.Buffers[2]))
	fp.Release(resp)
}

// TestRevalDirect_MustRevalidateErrorKeeps502 pins the no-stale surface: with
// must-revalidate the error keeps the slow path's 502 MISS, never a stale serve.
func TestRevalDirect_MustRevalidateErrorKeeps502(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "body",
			"Cache-Control: max-age=1, must-revalidate\r\n",
			"ETag: \"v1\"\r\n"),
	}, errs: []error{nil, errDialFailed}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "must-revalidate", t0)

	resp, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok, "the 502 surface must serve from the fast path")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 502, code)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	fp.Release(resp)
}

// TestRevalDirect_200ServesFreshInline pins the write-through rule: a full
// fresh response is one origin fetch — served inline as MISS with the fresh
// body and stored, exactly the slow path's writeAndMaybeStore count.
func TestRevalDirect_200ServesFreshInline(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "v1",
			"Cache-Control: max-age=1\r\n",
			"ETag: \"v1\"\r\n"),
		missFetchResult(200, "v2",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v2\"\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "max-age=1", t0)

	resp, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok, "the 200 write-through serves inline")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.Equal(t, "v2", string(resp.Buffers[2]), "the fresh body serves")
	assert.Equal(t, `"v2"`, hdrs["etag"])
	fp.Release(resp)
	require.Equal(t, 2, df.calls, "exactly one origin fetch for the revalidation")

	// The fresh response was stored: a later request is a HIT with the new body.
	hit, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(3*time.Second))
	require.True(t, ok)
	_, hh := parseDirectHead(t, hit)
	assert.Equal(t, "HIT", hh["x-cache"])
	assert.Equal(t, "v2", string(hit.Buffers[2]))
	fp.Release(hit)
	require.Equal(t, 2, df.calls)
}

// TestRevalDirect_ShapeDeclineFallsBackOrdinary pins the in-flight fallback:
// a declined shape re-fetches through the ordinary client inside the flight
// (one extra fetch, never a sentinel for followers) and the result serves
// inline like any full response.
func TestRevalDirect_ShapeDeclineFallsBackOrdinary(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "v1",
			"Cache-Control: max-age=1\r\n",
			"ETag: \"v1\"\r\n"),
		nil, // second fetch: shape decline
	}, errs: []error{nil, api.ErrDirectFetchShape}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "max-age=1", t0)

	resp, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok, "the ordinary client's result serves inline")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "MISS", hdrs["x-cache"])
	assert.Equal(t, "fasthttp-flow", string(resp.Buffers[2]),
		"the ordinary client's body serves")
	fp.Release(resp)
	require.Equal(t, 2, df.calls, "the direct attempt plus exactly one ordinary fetch")
}

// TestRevalDirect_HeadDeclines pins the method gate: a HEAD revalidation keeps
// the slow path (its own flight suffix and HEAD freshening).
func TestRevalDirect_Head304ServesBodylessAndRefreshes(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "origin-body-v1",
			"Cache-Control: max-age=1\r\n",
			"ETag: \"v1\"\r\n"),
		missFetchResult(304, "",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v1\"\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "max-age=1", t0)

	head := rawHead("/cf/c/1")
	resp, ok := fp.TryHit(head, t0.Add(2*time.Second))
	require.True(t, ok, "the direct HEAD revalidation must serve")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "REVALIDATED", hdrs["x-cache"])
	assert.Equal(t, "14", hdrs["content-length"], "the stored representation's Content-Length serves")
	assert.Contains(t, hdrs, "age")
	assert.Empty(t, resp.Buffers[2], "a HEAD revalidation serves bodyless")
	fp.Release(resp)
	require.Equal(t, 2, df.calls)
	assert.Equal(t, "HEAD", df.reqs[1].Method, "the conditional goes out as HEAD")
	assert.Contains(t, string(df.reqs[1].Head), "If-None-Match: \"v1\"\r\n",
		"the stored validator crosses the wire")

	// The refresh landed in the store: a later GET is a bodyful HIT.
	hit, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(3*time.Second))
	require.True(t, ok, "the refreshed object must serve")
	_, hh := parseDirectHead(t, hit)
	assert.Equal(t, "HIT", hh["x-cache"])
	assert.Equal(t, "origin-body-v1", string(hit.Buffers[2]))
	fp.Release(hit)
	require.Equal(t, 2, df.calls)
}

func TestRevalDirect_Head200FreshensStoredEntry(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "origin-body-v1",
			"Cache-Control: max-age=1\r\n",
			"ETag: \"v1\"\r\n"),
		// A bodyless 200 with matching validators and Content-Length: the
		// RFC 9111 §4.3.5 freshen.
		missFetchResult(200, "",
			"Cache-Control: max-age=120\r\n",
			"ETag: \"v1\"\r\n",
			"Content-Length: 14\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "max-age=1", t0)

	resp, ok := fp.TryHit(rawHead("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok, "the freshenable HEAD must serve")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "REVALIDATED", hdrs["x-cache"])
	assert.Equal(t, "max-age=120", hdrs["cache-control"], "the freshened headers serve")
	assert.Empty(t, resp.Buffers[2])
	fp.Release(resp)
	require.Equal(t, 2, df.calls)

	// The freshen preserved the stored body and refreshed freshness: a GET
	// within the new TTL is a HIT with the original body.
	hit, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(3*time.Second))
	require.True(t, ok)
	_, hh := parseDirectHead(t, hit)
	assert.Equal(t, "HIT", hh["x-cache"])
	assert.Equal(t, "origin-body-v1", string(hit.Buffers[2]), "the stored GET body stays (#752)")
	fp.Release(hit)
	require.Equal(t, 2, df.calls, "the freshen must not re-fetch for the GET")
}

func TestRevalDirect_Head410FreshenServesWriteThroughStatus(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "origin-body-v1",
			"Cache-Control: max-age=1\r\n",
			"ETag: \"v1\"\r\n"),
		missFetchResult(410, "",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v1\"\r\n",
			"Content-Length: 14\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "max-age=1", t0)

	resp, ok := fp.TryHit(rawHead("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok, "the 410 freshen must serve (cache-tests extends §4.3.5 to 410)")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 410, code, "the client gets the HEAD's write-through status")
	assert.Equal(t, "REVALIDATED", hdrs["x-cache"])
	assert.Empty(t, resp.Buffers[2])
	fp.Release(resp)

	// The stored entry keeps its own status and body.
	hit, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(3*time.Second))
	require.True(t, ok)
	hcode, hh := parseDirectHead(t, hit)
	assert.Equal(t, 200, hcode, "the stored entry keeps its 200")
	assert.Equal(t, "origin-body-v1", string(hit.Buffers[2]))
	assert.Equal(t, "HIT", hh["x-cache"])
	fp.Release(hit)
}

func TestRevalDirect_HeadValidatorMismatchWriteThrough(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "origin-body-v1",
			"Cache-Control: max-age=1\r\n",
			"ETag: \"v1\"\r\n"),
		// A bodyless 200 whose ETag no longer matches the stored entry:
		// representations differ — no freshen, the ordinary bodyless
		// write-through, never stored.
		missFetchResult(200, "",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v2\"\r\n",
			"Content-Length: 14\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "max-age=1", t0)

	resp, ok := fp.TryHit(rawHead("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok, "the non-freshenable HEAD serves the write-through")
	code, hdrs := parseDirectHead(t, resp)
	assert.Equal(t, 200, code)
	assert.Equal(t, "MISS", hdrs["x-cache"], "the write-through serves MISS")
	assert.Equal(t, `"v2"`, hdrs["etag"], "the origin's headers serve")
	assert.Empty(t, resp.Buffers[2])
	fp.Release(resp)
	require.Equal(t, 2, df.calls)

	// Nothing was stored: the next GET revalidates against the STORED
	// validator, proving the mismatched response never replaced it.
	_, ok = fp.TryHit(rawGet("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok)
	require.Equal(t, 3, df.calls)
	assert.Contains(t, string(df.reqs[2].Head), "If-None-Match: \"v1\"\r\n",
		"the stored entry kept its own validator")
}

// TestRevalDirect_IncapableRouteDeclines pins the route gate: a handler with
// request rewrites never takes the direct reval.
func TestRevalDirect_IncapableRouteDeclines(t *testing.T) {
	t.Parallel()
	df := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(200, "body",
			"Cache-Control: max-age=1\r\n",
			"ETag: \"v1\"\r\n"),
		missFetchResult(304, "",
			"Cache-Control: max-age=60\r\n",
			"ETag: \"v1\"\r\n"),
	}}
	_, fp := missTestHandler(t, df)
	t0 := time.Now()
	revalFill(t, fp, df, "max-age=1", t0)

	// The rewrite disqualifies the route after the fill.
	fp.owner.reqHeaderSet = map[string]string{"X-Set": "yes"}
	require.False(t, fp.revalDirectOwner())

	resp, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(2*time.Second))
	require.False(t, ok, "an incapable route keeps the slow path revalidate")
	assert.Nil(t, resp)
	require.Equal(t, 1, df.calls)
}

// TestRevalDirect_ShapeDeclineRefetchKeepsPath pins the declined-shape re-fetch's
// request line: the re-fetch through the ordinary client must carry the raw
// path + query — a blank target would send the origin its default page
// (the UI page under cache-tests) and serve foreign content as a MISS.
func TestRevalDirect_ShapeDeclineRefetchKeepsPath(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var paths []string
	origin := func(ctx *fasthttp.RequestCtx) {
		mu.Lock()
		paths = append(paths, string(ctx.Path()))
		mu.Unlock()
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == `"v1"` {
			ctx.SetStatusCode(304)
			return
		}
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("refetched-body")
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:   origin,
		FastClient: &testFastClient{handler: origin},
		DirectFetch: &scriptDirectFetcher{
			results: []*api.DirectFetchResult{
				missFetchResult(200, "origin-body-v1",
					"Cache-Control: max-age=1\r\n",
					"ETag: \"v1\"\r\n"),
			},
			errs: []error{nil, api.ErrDirectFetchShape, api.ErrDirectFetchShape},
		},
		Store: store,
	})
	fp := NewFastPathHandler(h)
	t0 := time.Now()

	// Fill through the direct miss.
	resp, ok := fp.TryHit(rawGet("/cf/c/1"), t0)
	require.True(t, ok)
	fp.Release(resp)

	// Stale: the reval's raw fetch declines by shape; the re-fetch through
	// the ordinary client must hit the same path.
	resp2, ok := fp.TryHit(rawGet("/cf/c/1"), t0.Add(2*time.Second))
	require.True(t, ok, "the declined shape re-fetches and serves")
	code, hdrs := parseDirectHead(t, resp2)
	assert.Equal(t, 200, code)
	assert.Equal(t, "REVALIDATED", hdrs["x-cache"], "the ordinary client's 304 refreshes")
	fp.Release(resp2)

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, paths, "the re-fetch must reach the origin")
	assert.Equal(t, "/cf/c/1", paths[len(paths)-1],
		"the re-fetch carries the request's own path, never a blank target")
}

// TestRevalDirect_ShapeDeclineRefetchKeepsQuery pins the query on the same
// re-fetch line.
func TestRevalDirect_ShapeDeclineRefetchKeepsQuery(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var query string
	origin := func(ctx *fasthttp.RequestCtx) {
		mu.Lock()
		if query == "" {
			query = string(ctx.RequestURI())
		}
		mu.Unlock()
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == `"v1"` {
			ctx.SetStatusCode(304)
			return
		}
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("q-body")
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:   origin,
		FastClient: &testFastClient{handler: origin},
		DirectFetch: &shapeDeclineAfterFill{fill: missFetchResult(200, "q-body-v1",
			"Cache-Control: max-age=1\r\n", "ETag: \"v1\"\r\n")},
		Store: store,
	})
	fp := NewFastPathHandler(h)
	t0 := time.Now()

	resp, ok := fp.TryHit(rawQueryGet("/q/c/1", "a=1&b=2"), t0)
	require.True(t, ok)
	fp.Release(resp)

	resp2, ok := fp.TryHit(rawQueryGet("/q/c/1", "a=1&b=2"), t0.Add(2*time.Second))
	require.True(t, ok)
	fp.Release(resp2)

	mu.Lock()
	defer mu.Unlock()
	assert.Contains(t, query, "a=1&b=2", "the re-fetch carries the query; saw %q", query)
}

// shapeDeclineAfterFill serves the fill result, then declines by shape.
type shapeDeclineAfterFill struct {
	fill  *api.DirectFetchResult
	calls atomic.Int32
}

func (s *shapeDeclineAfterFill) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	if s.calls.Add(1) == 1 {
		return s.fill, nil
	}
	return nil, api.ErrDirectFetchShape
}

// rawQueryGet builds a GET RawRequest with a query string.
func rawQueryGet(path, query string) *api.RawRequest {
	req := rawGet(path)
	req.Query = query
	return req
}

// slabRegionStore fakes a slab-backed store's body contract: the object a
// lookup returns carries a Body aliasing a region the store may recycle
// while a fetch is in flight, and the safe copy is handed apart — the exact
// shape a concurrent eviction turns into a use-after-recycle. PutRefresh is
// deliberately NOT implemented: the fallback Put records what the cache
// tried to store.
type slabRegionStore struct {
	storage.Store

	mu     sync.Mutex
	obj    *api.Object
	region []byte
	puts   []string
}

func newSlabRegionStore(obj *api.Object, region []byte) *slabRegionStore {
	obj.Body = region
	return &slabRegionStore{obj: obj, region: region}
}

func (s *slabRegionStore) GetWithBody(_ context.Context, key api.Key) (*api.Object, *[]byte, api.Source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.obj == nil {
		return nil, nil, "", nil
	}
	s.obj.Key = key
	cp := make([]byte, len(s.region))
	copy(cp, s.region)
	return s.obj, &cp, api.SourceHot, nil
}

func (s *slabRegionStore) Put(_ context.Context, key api.Key, obj *api.Object) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.puts = append(s.puts, string(obj.Body))
	obj.Key = key
	s.obj = obj
	s.region = obj.Body
	return nil
}

// evict simulates the entry's eviction plus the region's reuse: the object is
// gone and the region bytes are overwritten in place.
func (s *slabRegionStore) evict(poison []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.obj = nil
	copy(s.region, poison)
}

// midFlightFetcher wraps a DirectFetcher and runs fn after the fetch
// answers, before the settle — the eviction window a real fetch spans.
type midFlightFetcher struct {
	api.DirectFetcher
	fn func()
}

func (m *midFlightFetcher) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	res, err := m.DirectFetcher.DoDirectFetch(fr)
	m.fn()
	return res, err
}

// slabStaleObject builds a stale primary-key GET entry with validators.
func slabStaleObject(t0 time.Time) *api.Object {
	hm := header.NewMap(4)
	hm.AppendEntryCanonical("content-type", "text/plain")
	hm.AppendEntryCanonical("content-length", "14")
	hm.AppendEntryCanonical("etag", "\"v1\"")
	hm.AppendEntryCanonical("cache-control", "max-age=1")
	return &api.Object{
		StatusCode:   fasthttp.StatusOK,
		Header:       hm,
		BodySize:     14,
		TTL:          1 * time.Second,
		StoredAt:     t0.Add(-2 * time.Second),
		ETag:         "\"v1\"",
		CacheControl: "max-age=1",
	}
}

// TestRevalDirect_304FallbackStoresSafeBodyNotRecycledRegion pins the
// non-PutRefresh store's fallback: the entry's region was recycled during
// the fetch, so the refresh must store the safe copy the lookup handed
// apart — never refreshed.Body, which aliases the overwritten region.
func TestRevalDirect_304FallbackStoresSafeBodyNotRecycledRegion(t *testing.T) {
	t.Parallel()
	t0 := time.Now()
	region := []byte("origin-body-v1")
	scripted := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(fasthttp.StatusNotModified, "",
			"Cache-Control: max-age=120\r\n",
			"ETag: \"v1\"\r\n"),
	}}
	store := newSlabRegionStore(slabStaleObject(t0), region)
	h := NewHandler(HandlerConfig{
		Upstream:   origin200("slow-path-fallback"),
		FastClient: &testFastClient{handler: origin200("fasthttp-flow")},
		DirectFetch: &midFlightFetcher{
			DirectFetcher: scripted,
			fn:            func() { store.evict([]byte("POISONREGION!!")) },
		},
		Store: store,
	})
	fp := NewFastPathHandler(h)

	resp, ok := fp.TryHit(rawGet("/cf/c/1"), t0)
	require.True(t, ok, "the 304 reval must serve")
	assert.Equal(t, "origin-body-v1", string(resp.Buffers[2]), "the safe copy serves")
	fp.Release(resp)

	require.Len(t, store.puts, 1, "the refresh fallback stores exactly once")
	assert.Equal(t, "origin-body-v1", store.puts[0],
		"the fallback must store the safe copy, not the recycled region")
}

// TestRevalDirect_HeadFreshenFallbackStoresSafeBody pins the HEAD freshen's
// store path on a store without PutRefresh: same recycled-region race, same
// rule — the safe copy stores, the entry-aliased refreshed.Body never reads.
func TestRevalDirect_HeadFreshenFallbackStoresSafeBody(t *testing.T) {
	t.Parallel()
	t0 := time.Now()
	region := []byte("origin-body-v1")
	scripted := &scriptDirectFetcher{results: []*api.DirectFetchResult{
		missFetchResult(fasthttp.StatusOK, "",
			"Cache-Control: max-age=120\r\n",
			"ETag: \"v1\"\r\n",
			"Content-Length: 14\r\n"),
	}}
	store := newSlabRegionStore(slabStaleObject(t0), region)
	h := NewHandler(HandlerConfig{
		Upstream:   origin200("slow-path-fallback"),
		FastClient: &testFastClient{handler: origin200("fasthttp-flow")},
		DirectFetch: &midFlightFetcher{
			DirectFetcher: scripted,
			fn:            func() { store.evict([]byte("POISONREGION!!")) },
		},
		Store: store,
	})
	fp := NewFastPathHandler(h)

	resp, ok := fp.TryHit(rawHead("/cf/c/1"), t0)
	require.True(t, ok, "the freshenable HEAD must serve")
	assert.Empty(t, resp.Buffers[2], "the HEAD serves bodyless")
	fp.Release(resp)

	require.Len(t, store.puts, 1, "the freshen stores exactly once")
	assert.Equal(t, "origin-body-v1", store.puts[0],
		"the freshen fallback must store the safe copy, not the recycled region")
}

// TestStoreRefreshObject_NilSafeBodyPutsRefreshedAsIs pins the slow path's
// contract: a nil safeBody means refreshed.Body is an owned copy safe to
// read, and the fallback Put hands the object unchanged.
func TestStoreRefreshObject_NilSafeBodyPutsRefreshedAsIs(t *testing.T) {
	t.Parallel()
	store := &slabRegionStore{obj: &api.Object{StatusCode: fasthttp.StatusOK}}
	h := NewHandler(HandlerConfig{
		Upstream:   origin200("slow-path-fallback"),
		FastClient: &testFastClient{handler: origin200("fasthttp-flow")},
		Store:      store,
	})
	stale := &api.Object{StatusCode: fasthttp.StatusOK, Body: []byte("owned-copy")}
	refreshed := stale.CloneForRefresh()
	h.storeRefreshObject(context.Background(), api.Key{}, refreshed, RequestInfo{}, stale, nil)
	require.Len(t, store.puts, 1)
	assert.Equal(t, "owned-copy", store.puts[0])
}

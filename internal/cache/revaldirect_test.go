package cache

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/api"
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
func TestRevalDirect_HeadDeclines(t *testing.T) {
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

	head := rawGet("/cf/c/1")
	head.Method = "HEAD"
	resp, ok := fp.TryHit(head, t0.Add(2*time.Second))
	require.False(t, ok, "a HEAD revalidation keeps the slow path")
	assert.Nil(t, resp)
	require.Equal(t, 1, df.calls, "the fast path never fetched for the HEAD")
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

package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// shedCounter is a nil-safe stand-in for the injected shed counter.
type shedCounter struct{ n atomic.Int64 }

func (c *shedCounter) Inc() { c.n.Add(1) }

// shedTestHandler builds a handler with a single-slot fetchSem and the
// given shed counter, mirroring the production wiring.
func shedTestHandler(t *testing.T, upstream fasthttp.RequestHandler) (*Handler, *shedCounter) {
	t.Helper()
	c := &shedCounter{}
	h := testHandler(t, upstream)
	h.FetchShedInc = c
	h.fetchWaitTimeout = 50 * time.Millisecond
	h.fetchSem = make(chan struct{}, 1)
	return h, c
}

// staleNoValidator warms the cache for url and mutates the stored object
// into a stale one without validators, so a later request dispatches as
// Miss → handleCacheMiss → fetchAndStoreStayinAlive (the slotted
// foreground path) rather than Revalidate (unslotted doFetchBg).
func staleNoValidator(t *testing.T, h *Handler, url, body string) {
	t.Helper()
	rr := testCtx("GET", url)
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))

	key := BuildKeyFromURL(url, nil)
	ctx := context.Background()
	obj, _, err := h.store.Get(ctx, key)
	require.NoError(t, err)
	require.NotNil(t, obj)
	require.Equal(t, body, string(obj.Body))
	obj.TTL = -time.Minute // force stale
	obj.ETag = ""
	obj.Header.Del(header.ETag)
	obj.Header.Del(header.LastModified)
	obj.CacheControl = obj.Header.Get(header.CacheControl)
	require.NoError(t, h.store.Put(ctx, key, obj))
}

// TestDoFetchShedsWhenSemaphoreFull proves the foreground fetch wait is
// bounded: with the only slot held and fetchWaitTimeout elapsed, the
// fetch returns ErrFetchShed instead of parking forever.
func TestDoFetchShedsWhenSemaphoreFull(t *testing.T) {
	t.Parallel()
	h, counter := shedTestHandler(t, origin200("body"))
	h.fetchSem <- struct{}{} // hold the only slot
	defer func() { <-h.fetchSem }()

	start := time.Now()
	res := h.doFetch(testCtx("GET", "http://example.com/"))
	elapsed := time.Since(start)

	require.Error(t, res.Err)
	require.ErrorIs(t, res.Err, ErrFetchShed)
	require.Less(t, elapsed, 5*time.Second, "fetch must not park unboundedly")
	require.Equal(t, int64(1), counter.n.Load(), "shed counter must increment exactly once")
}

// TestDoFetchFastPathAcquiresWithoutWaiting pins the two-stage acquire:
// when a slot is free, the fetch succeeds (never takes the slow-path
// timer arm).
func TestDoFetchFastPathAcquiresWithoutWaiting(t *testing.T) {
	t.Parallel()
	h, counter := shedTestHandler(t, origin200("body"))

	res := h.doFetch(testCtx("GET", "http://example.com/"))

	require.NoError(t, res.Err)
	require.Equal(t, 200, res.StatusCode)
	require.Equal(t, int64(0), counter.n.Load())
}

// TestDoFetchBgTakesNoFetchSlot pins that background and synchronous-
// revalidation fetches never hold fetchSem (see doFetchBg): taking the
// last free slot parks a concurrent miss for fetch_wait_timeout. The
// check must observe the semaphore mid-fetch, since after the return
// take-and-release is indistinguishable from never-taking.
func TestDoFetchBgTakesNoFetchSlot(t *testing.T) {
	t.Parallel()

	originReached := make(chan struct{})
	releaseOrigin := make(chan struct{})
	h, counter := shedTestHandler(t, func(ctx *fasthttp.RequestCtx) {
		close(originReached)
		<-releaseOrigin
		ctx.SetStatusCode(200)
	})

	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.Header.SetMethod(fasthttp.MethodGet)
	req.SetRequestURI("http://example.com/")

	done := make(chan fetchResult, 1)
	go func() { done <- h.doFetchBg(context.Background(), req) }()
	<-originReached
	require.Zero(t, len(h.fetchSem), "doFetchBg holds a fetch slot while fetching — it must stay unslotted")
	close(releaseOrigin)
	res := <-done
	require.NoError(t, res.Err)
	require.Equal(t, 200, res.StatusCode)
	require.Zero(t, len(h.fetchSem), "doFetchBg leaked a fetch slot")
	require.Equal(t, int64(0), counter.n.Load())

	// Under saturation the fetch must still proceed without the slot: no
	// park, no shed. The old acquire granted that only when full.
	h2, counter2 := shedTestHandler(t, origin200("body"))
	h2.fetchSem <- struct{}{} // hold the only slot
	defer func() { <-h2.fetchSem }()
	res = h2.doFetchBg(context.Background(), req)
	require.NoError(t, res.Err)
	require.Equal(t, 200, res.StatusCode)
	require.Equal(t, int64(0), counter2.n.Load())
}

// TestDoFetchWaitsBrieflyThenAcquires pins that the wait bound does not
// fire under brief contention: the fetch waits for the slot and proceeds
// once it is freed well within the bound.
func TestDoFetchWaitsBrieflyThenAcquires(t *testing.T) {
	t.Parallel()
	h, counter := shedTestHandler(t, origin200("body"))
	// Generous margins against CI scheduling jitter: free the slot after
	// ~10ms against a 5s bound, so the shed arm cannot fire spuriously.
	h.fetchWaitTimeout = 5 * time.Second
	h.fetchSem <- struct{}{} // hold the only slot

	go func() {
		time.Sleep(10 * time.Millisecond)
		<-h.fetchSem // free the slot within the bound
	}()

	res := h.doFetch(testCtx("GET", "http://example.com/"))
	require.NoError(t, res.Err)
	require.Equal(t, 200, res.StatusCode)
	require.Equal(t, int64(0), counter.n.Load())
}

// TestDoFetchStreamShedsWhenSemaphoreFull is the streaming-path twin of
// TestDoFetchShedsWhenSemaphoreFull.
func TestDoFetchStreamShedsWhenSemaphoreFull(t *testing.T) {
	t.Parallel()
	h, counter := shedTestHandler(t, origin200("body"))
	h.fetchSem <- struct{}{}
	defer func() { <-h.fetchSem }()

	start := time.Now()
	_, err := h.doFetchStream(testCtx("GET", "http://example.com/"))
	elapsed := time.Since(start)

	require.Error(t, err)
	require.ErrorIs(t, err, ErrFetchShed)
	require.Less(t, elapsed, 5*time.Second, "stream fetch must not park unboundedly")
	require.Equal(t, int64(1), counter.n.Load())
}

// TestShedWithStaleServesStale proves a shed request with a stale object
// in scope serves stale (RFC 5861-style), not an error.
func TestShedWithStaleServesStale(t *testing.T) {
	t.Parallel()
	h, _ := shedTestHandler(t, origin200("body"))
	h.stayinAlive = true

	url := "http://example.com/sie"
	staleNoValidator(t, h, url, "body")

	// Hold the fetch slot so the miss-path fetch sheds.
	h.fetchSem <- struct{}{}
	defer func() { <-h.fetchSem }()

	rr2 := testCtx("GET", url)
	h.ServeRequest(rr2)
	require.Equal(t, 200, respCode(rr2))
	require.Equal(t, "STALE", respHeader(rr2, header.XCache))
	require.Equal(t, "body", respBody(rr2))
}

// TestShedNoStaleReturns503 proves a shed hard miss returns 503 with
// Retry-After, distinct from the 502 origin-failure mapping.
func TestShedNoStaleReturns503(t *testing.T) {
	t.Parallel()
	h, counter := shedTestHandler(t, origin200("body"))

	h.fetchSem <- struct{}{}
	defer func() { <-h.fetchSem }()

	rr := testCtx("GET", "http://example.com/hardmiss")
	h.ServeRequest(rr)

	require.Equal(t, 503, respCode(rr))
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "1", respHeader(rr, header.RetryAfter))
	require.Equal(t, int64(1), counter.n.Load())
}

// TestShedBypassReturns503 proves a shed BYPASS request returns 503 with
// Retry-After instead of a 502.
func TestShedBypassReturns503(t *testing.T) {
	t.Parallel()
	h, counter := shedTestHandler(t, origin200("body"))

	h.fetchSem <- struct{}{}
	defer func() { <-h.fetchSem }()

	rr := testCtxWithHeader("GET", "http://example.com/nocache", header.CacheControl, "no-cache")
	h.ServeRequest(rr)

	require.Equal(t, 503, respCode(rr))
	require.Equal(t, "1", respHeader(rr, header.RetryAfter))
	require.Equal(t, int64(1), counter.n.Load())
}

// TestShedInflightFollowersUnpark proves followers waiting on the leader's
// inflightStream un-park promptly when the leader sheds: they receive the
// shed error via the closed done channel and map it to 503 + Retry-After
// instead of stalling behind the leader.
func TestShedInflightFollowersUnpark(t *testing.T) {
	t.Parallel()
	// Same-dimension cold misses on a declared route share one flight
	// under the dimension-extended key (ADR-0057), so the inflight-table
	// follower mechanics still apply: the leader sheds at the semaphore
	// and the followers unpark with the leader's error, never reaching
	// the semaphore themselves.
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	policy := NewKeyPolicy(nil, nil, nil, nil, false, false, []string{"X-Tenant-Id"}, false)
	c := &shedCounter{}
	h := NewHandler(HandlerConfig{
		Upstream:   origin200("body"),
		FastClient: &testFastClient{handler: origin200("body")},
		Store:      store,
		Policy:     policy,
	})
	h.FetchShedInc = c
	h.fetchWaitTimeout = 50 * time.Millisecond
	h.fetchSem = make(chan struct{}, 1)

	h.fetchSem <- struct{}{}
	defer func() { <-h.fetchSem }()

	const followers = 4
	results := make(chan int, followers)
	var wg sync.WaitGroup
	wg.Add(followers)
	start := make(chan struct{})
	for range followers {
		go func() {
			defer wg.Done()
			<-start
			rr := testCtx("GET", "http://example.com/concurrent")
			rr.Request.Header.Set("X-Tenant-Id", "14")
			h.ServeRequest(rr)
			results <- respCode(rr)
		}()
	}
	close(start)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("followers did not un-park after leader shed")
	}
	for range followers {
		require.Equal(t, 503, <-results, "all shed followers must map to 503")
	}
	// Exactly one shed: the leader. Followers inherit its error via
	// the inflight table, they never reach the semaphore themselves.
	// (A goroutine that arrives after the leader's inflight entry is
	// deleted would become a new leader and shed again; that is correct
	// behavior, so this asserts the steady state after all followers
	// completed.)
	require.Equal(t, int64(1), c.n.Load())
}

// TestShedSingleflightFollowerServesStale covers the collapsedFetch
// follower on the stayin-alive path: when the leader sheds, the follower
// receives ErrFetchShed through singleflight and serves stale — the
// counter must not increment twice.
func TestShedSingleflightFollowerServesStale(t *testing.T) {
	t.Parallel()
	h, counter := shedTestHandler(t, origin200("body"))
	h.stayinAlive = true

	url := "http://example.com/sf-shed"
	staleNoValidator(t, h, url, "body")

	h.fetchSem <- struct{}{}
	defer func() { <-h.fetchSem }()

	const requests = 3
	results := make(chan int, requests)
	var wg sync.WaitGroup
	wg.Add(requests)
	start := make(chan struct{})
	for range requests {
		go func() {
			defer wg.Done()
			<-start
			rr := testCtx("GET", url)
			h.ServeRequest(rr)
			results <- respCode(rr)
		}()
	}
	close(start)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("singleflight requests did not un-park after leader shed")
	}
	for range requests {
		require.Equal(t, 200, <-results, "all shed requests must serve stale")
	}
	// One shed at the semaphore regardless of how many requests joined
	// the singleflight group.
	require.Equal(t, int64(1), counter.n.Load())
}

// TestFetchWaitTimeoutConfig plumbs fetch_wait_timeout through
// HandlerConfig, defaulting to the package constant.
func TestFetchWaitTimeoutConfig(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	require.Equal(t, defaultFetchWaitTimeout, h.fetchWaitTimeout)

	h2 := NewHandler(HandlerConfig{
		Upstream:         origin200("body"),
		FastClient:       &testFastClient{handler: origin200("body")},
		Store:            storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2}),
		FetchWaitTimeout: 250 * time.Millisecond,
	})
	require.Equal(t, 250*time.Millisecond, h2.fetchWaitTimeout)
}

// TestShedStreamErrorPathMapsDistinctly proves the miss error path
// distinguishes shed (503 + Retry-After) from origin failure (502).
func TestShedStreamErrorPathMapsDistinctly(t *testing.T) {
	t.Parallel()
	h, _ := shedTestHandler(t, origin200("body"))

	// Origin failure: 502.
	h.fastClient = &errorFastClient{}
	rr := testCtx("GET", "http://example.com/err")
	h.ServeRequest(rr)
	require.Equal(t, 502, respCode(rr))

	// Shed: 503 + Retry-After.
	h.fastClient = &testFastClient{handler: origin200("body")}
	h.fetchSem <- struct{}{}
	rr2 := testCtx("GET", "http://example.com/err2")
	h.ServeRequest(rr2)
	<-h.fetchSem
	require.Equal(t, 503, respCode(rr2))
	require.Equal(t, "1", respHeader(rr2, header.RetryAfter))
}

// TestStayinAliveSingleflightResultIsOwned pins the pooled-response
// lifetime contract of collapsedFetch: the fetchResult shared with every
// singleflight caller must own its header data, never alias a pooled
// *fasthttp.Response. The old behavior returned a live pointer into the
// pooled response and released it once per caller, corrupting fasthttp's
// response pool: two requests could then hold the same response, one
// parsing origin headers into it while the other iterated Header.All()
// in FromFastHTTP — a real production panic ("index out of range [1]
// with length 1" on the miss path). Run with -race: aliasing between
// concurrent callers (or with the pool) is caught as a data race.
func TestStayinAliveSingleflightResultIsOwned(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set("X-Test-Origin", "present")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("fresh-body"))
	}
	h, _ := shedTestHandler(t, upstream)
	h.stayinAlive = true

	url := "http://example.com/sf-owned"
	staleNoValidator(t, h, url, "fresh-body")

	const requests = 16
	var wg sync.WaitGroup
	wg.Add(requests)
	start := make(chan struct{})
	for range requests {
		go func() {
			defer wg.Done()
			<-start
			rr := testCtx("GET", url)
			h.ServeRequest(rr)
			require.Equal(t, 200, respCode(rr))
			require.Equal(t, "fresh-body", string(rr.Response.Body()))
			require.Equal(t, "present", respHeader(rr, "X-Test-Origin"))
		}()
	}
	close(start)
	wg.Wait()
}

// TestCollapsedFetchResultNeverAliasesPooledResponse pins the two
// singleflight ownership contracts directly:
//
//  1. A flight-produced fetchResult must never carry a fastHdr-backed
//     lookup — a live pointer into a pooled *fasthttp.Response that each
//     caller would release (corrupting the pool) and read after release
//     (racing with the next request's header parse).
//  2. Callers detaching a shared result must get independent Maps, since
//     buildObject mutates its resMap.
func TestCollapsedFetchResultNeverAliasesPooledResponse(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("owned-body"))
	key := BuildKeyFromURL("http://example.com/owned", nil)

	res := h.collapsedFetch(testCtx("GET", "http://example.com/owned"), key, key, nil, requestInfoFromCtx(testCtx("GET", "http://example.com/owned")))
	require.NoError(t, res.Err)
	require.Nil(t, res.Header.fastHdr, "flight results must not alias the pooled response")
	require.Equal(t, "owned-body", string(res.Body))
	require.NotEmpty(t, res.Header.hdr.Get(header.CacheControl),
		"the origin's real headers must survive the conversion")
	require.Empty(t, res.Header.hdr.Get(header.ContentType),
		"origin200 sends no Content-Type, so only fasthttp's fabricated default could be here")

	// Simulate two callers of one shared flight result: each detach must
	// yield an independent Map — a write through one must not leak into
	// the other (buildObject adds attribution headers via Map.Set).
	shared := fetchResult{Header: fromHeaderMap(res.Header.hdr)}
	a := shared
	a.Header = shared.Header.ownedClone()
	b := shared
	b.Header = shared.Header.ownedClone()
	a.Header.hdr.Set("X-Caller", "a")
	require.Empty(t, b.Header.hdr.Get("X-Caller"))
	require.Empty(t, shared.Header.hdr.Get("X-Caller"))
}

// errorFastClient always fails, simulating origin errors.
type errorFastClient struct{}

func (c *errorFastClient) Do(_ context.Context, _ *fasthttp.Request, _ *fasthttp.Response) error {
	return errors.New("origin down")
}

func (c *errorFastClient) DoDeadline(_ *fasthttp.Request, _ *fasthttp.Response, _ time.Time) error {
	return errors.New("origin down")
}

// TestAcquireFetchSlot_TimerPoolReuse verifies the contended semaphore
// wait reuses a pooled timer (Stop+drained before Reset) and returns it
// on both the acquired and shed paths, so concurrent contended misses
// never share a timer and the pool steady state allocates nothing.
func TestAcquireFetchSlot_TimerPoolReuse(t *testing.T) {
	t.Parallel()

	h := testHandler(t, func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(200) })
	h.fetchSem = make(chan struct{}, 1)
	h.fetchSem <- struct{}{} // saturate
	h.fetchWaitTimeout = 20 * time.Millisecond

	// Shed path: timer fires, error returned, timer back in pool.
	err := h.acquireFetchSlot()
	require.ErrorIs(t, err, ErrFetchShed)
	sel := h.fetchWaitTimerPool.Get()
	require.NotNil(t, sel, "timer must be returned to the pool after shed")
	h.fetchWaitTimerPool.Put(sel)

	// Acquire path: free the slot, a second acquire must succeed and also
	// return its timer.
	<-h.fetchSem
	h.fetchSem <- struct{}{}
	done := make(chan error, 4)
	for i := 0; i < 4; i++ {
		<-h.fetchSem // drain then refill so each acquire blocks briefly
		go func() {
			time.Sleep(5 * time.Millisecond)
			h.fetchSem <- struct{}{}
		}()
		done <- h.acquireFetchSlot()
	}
	for i := 0; i < 4; i++ {
		require.NoError(t, <-done)
	}
}

// TestAcquireFetchSlot_ParallelContended hammers the contended path from
// many goroutines against a saturated semaphore: each wait must get its
// own timer (a shared pooled timer would fire once and starve the rest),
// and every one must shed with ErrFetchShed after fetchWaitTimeout.
func TestAcquireFetchSlot_ParallelContended(t *testing.T) {
	t.Parallel()

	h := testHandler(t, func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(200) })
	h.fetchSem = make(chan struct{}, 1)
	h.fetchSem <- struct{}{} // saturate; never released
	h.fetchWaitTimeout = 30 * time.Millisecond

	const n = 32
	var wg sync.WaitGroup
	errs := make(chan error, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- h.acquireFetchSlot()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.ErrorIs(t, err, ErrFetchShed)
	}
	// All n must have shed after ~fetchWaitTimeout, not n*fetchWaitTimeout:
	// proves no timer starvation.
	require.Less(t, time.Since(start), 5*time.Second)
}

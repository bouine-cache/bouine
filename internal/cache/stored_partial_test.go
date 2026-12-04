package cache

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/testutil/poll"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

const fullRepresentation = "0123456789"

// rangeOrigin answers Range requests with a slice of fullRepresentation
// and records the Range values it received.
func rangeOrigin(seen *[]string) fasthttp.RequestHandler {
	slices := map[string]struct{ body, contentRange string }{
		"bytes=-5":  {"01234", "bytes 4-9/10"},
		"bytes=0-4": {"01234", "bytes 0-4/10"},
		"bytes=5-9": {"56789", "bytes 5-9/10"},
	}
	return func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		rng := string(ctx.Request.Header.Peek(header.Range))
		*seen = append(*seen, rng)
		slice, isRange := slices[rng]
		if isRange {
			ctx.Response.Header.Set(header.ContentRange, slice.contentRange)
			ctx.SetStatusCode(fasthttp.StatusPartialContent)
			_, _ = ctx.WriteString(slice.body)
			return
		}
		ctx.SetStatusCode(fasthttp.StatusOK)
		_, _ = ctx.WriteString(fullRepresentation)
	}
}

// storedPartial returns a 206 object as bouine stores it for a Range
// request, stamped with the Range that fetched it.
func storedPartial(key api.Key, rng string) *api.Object {
	return &api.Object{
		Key:        key,
		StatusCode: fasthttp.StatusPartialContent,
		Header: headerMap(header.CacheControl, "max-age=60", header.ContentRange, "bytes 4-9/10",
			header.ContentLength, "5", header.XBouineRange, rng),
		Body:     []byte("01234"),
		BodySize: 5,
		StoredAt: time.Now(),
		TTL:      time.Minute,
	}
}

func makeStale(t *testing.T, h *Handler, key api.Key) {
	t.Helper()
	obj, _, err := h.store.Get(context.Background(), key)
	require.NoError(t, err)
	require.NotNil(t, obj)
	stale := obj.CloneForRefresh()
	stale.StoredAt = time.Now().Add(-2 * time.Minute)
	require.NoError(t, h.store.Put(context.Background(), key, stale))
}

// TestHandler_StoredPartialServedAsStoredToIdenticalRange pins the
// reuse RFC 9111 §3.3 allows: a request repeating the Range that fetched
// a stored partial gets it from cache, exactly as stored.
func TestHandler_StoredPartialServedAsStoredToIdenticalRange(t *testing.T) {
	t.Parallel()

	var seen []string
	h := testHandler(t, rangeOrigin(&seen))
	url := "http://example.com/doc.bin"

	first := testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=-5")
	h.ServeRequest(first)
	require.Equal(t, fasthttp.StatusPartialContent, respCode(first))
	require.Equal(t, "MISS", respHeader(first, header.XCache))

	again := testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=-5")
	h.ServeRequest(again)

	require.Equal(t, "HIT", respHeader(again, header.XCache))
	assert.Equal(t, fasthttp.StatusPartialContent, respCode(again))
	assert.Equal(t, "01234", respBody(again))
	assert.Equal(t, "bytes 4-9/10", respHeader(again, header.ContentRange),
		"the stored partial is served as stored, never re-sliced")
	assert.Empty(t, respHeader(again, header.XBouineRange), "the stamp is internal")
	assert.Equal(t, []string{"bytes=-5"}, seen, "the repeat is served without an origin fetch")
}

// TestHandler_StoredPartialNotServedToOtherRequests pins that a stored
// partial is treated as absent by every request that did not ask for it.
func TestHandler_StoredPartialNotServedToOtherRequests(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		headers    [][2]string
		wantStatus int
		wantBody   string
	}{
		{
			name:       "unconditional request gets the full representation",
			wantStatus: fasthttp.StatusOK,
			wantBody:   fullRepresentation,
		},
		{
			name:       "different range gets its own slice",
			headers:    [][2]string{{header.Range, "bytes=5-9"}},
			wantStatus: fasthttp.StatusPartialContent,
			wantBody:   "56789",
		},
		{
			name:       "identical range with If-Range goes to the origin",
			headers:    [][2]string{{header.Range, "bytes=-5"}, {header.IfRange, `"v1"`}},
			wantStatus: fasthttp.StatusPartialContent,
			wantBody:   "01234",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var seen []string
			h := testHandler(t, rangeOrigin(&seen))
			url := "http://example.com/doc.bin"

			h.ServeRequest(testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=-5"))

			ctx := testCtx(fasthttp.MethodGet, url)
			for _, kv := range tc.headers {
				ctx.Request.Header.Set(kv[0], kv[1])
			}
			h.ServeRequest(ctx)

			require.NotEqual(t, "HIT", respHeader(ctx, header.XCache))
			assert.Equal(t, tc.wantStatus, respCode(ctx))
			assert.Equal(t, tc.wantBody, respBody(ctx))
			assert.Len(t, seen, 2, "the request is answered by a second origin fetch")
		})
	}
}

// TestHandler_PartialWithoutStampIsNeverServed pins that a partial stored
// before the Range stamp existed is refetched instead of served.
func TestHandler_PartialWithoutStampIsNeverServed(t *testing.T) {
	t.Parallel()

	var seen []string
	h := testHandler(t, rangeOrigin(&seen))
	url := "http://example.com/legacy.bin"
	key := BuildKey(requestInfoFromURL(fasthttp.MethodGet, url), nil)

	legacy := storedPartial(key, "bytes=-5")
	legacy.Header.Del(header.XBouineRange)
	require.NoError(t, h.store.Put(context.Background(), key, legacy))

	ctx := testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=-5")
	h.ServeRequest(ctx)

	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
	assert.Len(t, seen, 1)
}

// TestHandler_StalePartialNotServedToUnconditionalRequest pins that a
// stale partial is not a stale fallback for a request that did not ask
// for it: neither under stale-while-revalidate nor under stayin-alive.
func TestHandler_StalePartialNotServedToUnconditionalRequest(t *testing.T) {
	t.Parallel()

	t.Run("stale-while-revalidate does not serve it", func(t *testing.T) {
		t.Parallel()

		origin := func(ctx *fasthttp.RequestCtx) {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60, stale-while-revalidate=60")
			if ctx.Request.Header.Peek(header.Range) != nil {
				ctx.SetStatusCode(fasthttp.StatusPartialContent)
				_, _ = ctx.WriteString("01234")
				return
			}
			ctx.SetStatusCode(fasthttp.StatusOK)
			_, _ = ctx.WriteString(fullRepresentation)
		}
		h := testHandler(t, origin)
		url := "http://example.com/swr.bin"
		h.ServeRequest(testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=-5"))
		makeStale(t, h, BuildKey(requestInfoFromURL(fasthttp.MethodGet, url), nil))

		ctx := testCtx(fasthttp.MethodGet, url)
		h.ServeRequest(ctx)

		assert.NotEqual(t, "STALE", respHeader(ctx, header.XCache))
		assert.Equal(t, fasthttp.StatusOK, respCode(ctx))
		assert.Equal(t, fullRepresentation, respBody(ctx))
	})

	t.Run("stayin-alive does not fall back to it on origin errors", func(t *testing.T) {
		t.Parallel()

		origin := func(ctx *fasthttp.RequestCtx) {
			if ctx.Request.Header.Peek(header.Range) != nil {
				ctx.Response.Header.Set(header.CacheControl, "max-age=60")
				ctx.SetStatusCode(fasthttp.StatusPartialContent)
				_, _ = ctx.WriteString("01234")
				return
			}
			ctx.SetStatusCode(fasthttp.StatusInternalServerError)
			_, _ = ctx.WriteString("origin down")
		}
		h := testHandlerStayinAlive(t, origin)
		url := "http://example.com/stayin.bin"
		h.ServeRequest(testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=-5"))
		makeStale(t, h, BuildKey(requestInfoFromURL(fasthttp.MethodGet, url), nil))

		ctx := testCtx(fasthttp.MethodGet, url)
		h.ServeRequest(ctx)

		assert.Equal(t, fasthttp.StatusInternalServerError, respCode(ctx))
		assert.Equal(t, "origin down", respBody(ctx))
	})
}

// TestFastPathHandler_StoredPartialNeverHits pins that the fast path,
// which only sees requests without Range, declines a stored partial
// whether it comes from the local store or from a peer.
func TestFastPathHandler_StoredPartialNeverHits(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	defer store.Close(context.Background())
	fp := NewFastPathHandlerFromStore(store)
	req := &api.RawRequest{
		Method:      fasthttp.MethodGet,
		Path:        "/doc.bin",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	key := buildKeyFromRaw(req, nil)
	partial := storedPartial(key, "bytes=-5")
	require.NoError(t, store.Put(context.Background(), key, partial))

	resp, ok := fp.TryHit(req, time.Now())
	if resp != nil {
		fp.Release(resp)
	}
	assert.False(t, ok, "a local partial must not be served to a request without Range")

	// The peer branch only runs on a local miss.
	require.NoError(t, store.Delete(context.Background(), key))
	asked := 0
	fp.WithPeerFetch(
		func(api.Key) (api.PeerInfo, bool) { return api.PeerInfo{Addr: "10.0.0.2:8081"}, false },
		func(context.Context, api.PeerInfo, api.Key, string) (*api.Object, error) {
			asked++
			return partial, nil
		},
	)
	resp, ok = fp.TryHit(req, time.Now())
	if resp != nil {
		fp.Release(resp)
	}
	assert.Equal(t, 1, asked, "the owner was asked")
	assert.False(t, ok, "a peer partial must not be served to a request without Range")
}

// TestHandler_ServePeerHitPartialOnlyToIdenticalRange pins the slow
// path's peer gate for partials.
func TestHandler_ServePeerHitPartialOnlyToIdenticalRange(t *testing.T) {
	t.Parallel()

	h := testHandler(t, func(*fasthttp.RequestCtx) {
		t.Error("the origin must not be reached when a peer object is served")
	})
	url := "http://example.com/peer.bin"
	key := BuildKey(requestInfoFromURL(fasthttp.MethodGet, url), nil)
	partial := storedPartial(key, "bytes=-5")

	unconditional := testCtx(fasthttp.MethodGet, url)
	assert.False(t, h.servePeerHit(unconditional, key, partial, time.Now(), requestInfoFromCtx(unconditional)))
	assert.Empty(t, respBody(unconditional))

	repeat := testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=-5")
	assert.True(t, h.servePeerHit(repeat, key, partial, time.Now(), requestInfoFromCtx(repeat)))
	assert.Equal(t, "01234", respBody(repeat))
	assert.Equal(t, "bytes 4-9/10", respHeader(repeat, header.ContentRange))
}

// TestRepeatsRange pins the partial-matching rule on its own.
func TestRepeatsRange(t *testing.T) {
	t.Parallel()

	key := BuildKey(requestInfoFromURL(fasthttp.MethodGet, "http://example.com/doc.bin"), nil)
	stamped := storedPartial(key, "bytes=-5")
	unstamped := storedPartial(key, "")
	tests := []struct {
		name    string
		obj     *api.Object
		headers [][2]string
		want    bool
	}{
		{name: "identical Range", obj: stamped, headers: [][2]string{{header.Range, "bytes=-5"}}, want: true},
		{name: "no Range", obj: stamped, want: false},
		{name: "different Range", obj: stamped, headers: [][2]string{{header.Range, "bytes=5-9"}}, want: false},
		{name: "identical Range with If-Range", obj: stamped, headers: [][2]string{{header.Range, "bytes=-5"}, {header.IfRange, "x"}}, want: false},
		{name: "identical Range on an unstamped partial", obj: unstamped, headers: [][2]string{{header.Range, "bytes=-5"}}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var req fasthttp.RequestHeader
			for _, kv := range tc.headers {
				req.Set(kv[0], kv[1])
			}
			assert.Equal(t, tc.want, repeatsRange(&req, tc.obj))
		})
	}

	assert.False(t, isStoredPartial(nil))
	assert.False(t, isStoredPartial(&api.Object{StatusCode: fasthttp.StatusOK}))
	assert.True(t, isStoredPartial(stamped))
}

// TestPublishFillVerdict_PartialIsUnshareable pins that a 206 fetched for
// one request's Range is never handed to a concurrent follower.
func TestPublishFillVerdict_PartialIsUnshareable(t *testing.T) {
	t.Parallel()

	var resp fasthttp.Response
	inflight := newInflightStream()
	publishFillVerdict(inflight, fetchResult{StatusCode: fasthttp.StatusPartialContent}, fromFastHTTPHeader(&resp.Header))
	require.ErrorIs(t, inflight.res.Err, ErrStreamUnshareable)
}

// TestWarmFlight_PartialNotHandedToFollower pins the in-flight half of
// the rule on a warm byte-handoff flight, where followers otherwise
// receive the leader's buffered response: a leader asking for a range
// gets its 206, an unconditional follower fetches its own response.
func TestWarmFlight_PartialNotHandedToFollower(t *testing.T) {
	t.Parallel()

	origin := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		if ctx.Request.Header.Peek(header.Range) != nil {
			ctx.SetStatusCode(fasthttp.StatusPartialContent)
			_, _ = ctx.WriteString("01234")
			return
		}
		ctx.SetStatusCode(fasthttp.StatusOK)
		_, _ = ctx.WriteString(fullRepresentation)
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	defer store.Close(context.Background())
	h := NewHandler(HandlerConfig{Upstream: origin, FastClient: &testFastClient{handler: origin}, Store: store})
	defer h.Close(context.Background())

	url := "http://example.com/warm.bin"
	key := BuildKey(requestInfoFromURL(fasthttp.MethodGet, url), nil)
	// A stored no-cache response without validators makes every request a
	// Miss that keeps the object in scope: a warm byte-handoff flight.
	_ = h.store.Put(context.Background(), key, &api.Object{
		Key:          key,
		StatusCode:   fasthttp.StatusOK,
		Header:       headerMap(header.CacheControl, "no-cache, max-age=60"),
		Body:         []byte("old"),
		BodySize:     3,
		StoredAt:     time.Now(),
		TTL:          time.Minute,
		CacheControl: "no-cache, max-age=60",
		RespNoCache:  true,
	})

	var fetches atomic.Int64
	release := make(chan struct{})
	h.fastClient = &testFastClient{handler: func(ctx *fasthttp.RequestCtx) {
		if fetches.Add(1) == 1 {
			select {
			case <-release:
			case <-time.After(5 * time.Second):
			}
		}
		origin(ctx)
	}}

	leaderDone := make(chan struct{})
	go func() {
		defer close(leaderDone)
		h.ServeRequest(testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=0-4"))
	}()
	poll.Eventually(t, 5*time.Second, 5*time.Millisecond, func() bool { return fetches.Load() == 1 })

	followerDone := make(chan *fasthttp.RequestCtx, 1)
	go func() {
		ctx := testCtx(fasthttp.MethodGet, url)
		h.ServeRequest(ctx)
		followerDone <- ctx
	}()
	parked := func() bool {
		flight, _ := h.inflightStreams.loadOrStore(key, newInflightStream())
		return flight.followers.Load() >= 1
	}
	poll.Eventually(t, 5*time.Second, 5*time.Millisecond, parked)

	close(release)
	<-leaderDone
	ctx := <-followerDone

	assert.Equal(t, fasthttp.StatusOK, respCode(ctx), "an unconditional follower never receives the leader's 206")
	assert.Equal(t, fullRepresentation, respBody(ctx))
	assert.GreaterOrEqual(t, fetches.Load(), int64(2), "the follower fetched its own response")
}

// TestHandler_StoredPartialNotServedThroughVaryResolver pins the variant
// miss: a 206 stored as a Vary variant makes the primary-key resolver a
// partial too, and a request selecting another variant must never be
// served its bytes, even when the origin's 304 validates the resolver.
func TestHandler_StoredPartialNotServedThroughVaryResolver(t *testing.T) {
	t.Parallel()

	origin := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.Vary, "X-Lang")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		switch {
		case ctx.Request.Header.Peek(header.IfNoneMatch) != nil:
			ctx.SetStatusCode(fasthttp.StatusNotModified)
		case ctx.Request.Header.Peek(header.Range) != nil:
			ctx.Response.Header.Set(header.ContentRange, "bytes 0-4/10")
			ctx.SetStatusCode(fasthttp.StatusPartialContent)
			_, _ = ctx.WriteString("01234")
		default:
			ctx.SetStatusCode(fasthttp.StatusOK)
			_, _ = ctx.WriteString(fullRepresentation)
		}
	}
	h := testHandler(t, origin)
	url := "http://example.com/vary.bin"

	first := testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=0-4")
	first.Request.Header.Set("X-Lang", "en")
	h.ServeRequest(first)
	require.Equal(t, fasthttp.StatusPartialContent, respCode(first))

	other := testCtx(fasthttp.MethodGet, url)
	other.Request.Header.Set("X-Lang", "fr")
	h.ServeRequest(other)

	assert.Equal(t, fasthttp.StatusOK, respCode(other),
		"a request selecting another variant was served the stored partial")
	assert.Equal(t, fullRepresentation, respBody(other))
	assert.Empty(t, respHeader(other, header.ContentRange))
}

// joinedFlight reports whether a goroutine running the test called
// marker is waiting on another caller's origin flight.
func joinedFlight(marker string) bool {
	for size := 64 << 10; ; size *= 2 {
		buf := make([]byte, size)
		n := runtime.Stack(buf, true)
		if n == size {
			continue
		}
		for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
			waiting := strings.Contains(stack, "sync.(*WaitGroup).Wait(")
			if waiting && strings.Contains(stack, "singleflight.") && strings.Contains(stack, marker) {
				return true
			}
		}
		return false
	}
}

// servePartialFlight runs a Range request and follower's request for url
// on one origin flight: the leader's fetch is held until the follower is
// waiting on it. prime stores the object the flight runs against.
func servePartialFlight(t *testing.T, url string, origin fasthttp.RequestHandler,
	prime func(*Handler), follower func(*Handler) *fasthttp.RequestCtx) (leader, second *fasthttp.RequestCtx) {
	t.Helper()

	h := testHandler(t, origin)
	prime(h)

	var fetches atomic.Int64
	release := make(chan struct{})
	h.fastClient = &testFastClient{handler: func(ctx *fasthttp.RequestCtx) {
		if fetches.Add(1) == 1 {
			select {
			case <-release:
			case <-time.After(5 * time.Second):
			}
		}
		origin(ctx)
	}}

	leaderDone := make(chan struct{})
	go func() {
		defer close(leaderDone)
		leader = testCtxWithHeader(fasthttp.MethodGet, url, header.Range, "bytes=0-4")
		h.ServeRequest(leader)
	}()
	poll.Eventually(t, 5*time.Second, 5*time.Millisecond, func() bool { return fetches.Load() == 1 })

	followerDone := make(chan struct{})
	go func() {
		defer close(followerDone)
		second = follower(h)
	}()
	poll.Eventually(t, 5*time.Second, 5*time.Millisecond, func() bool { return joinedFlight(t.Name()) })

	close(release)
	<-leaderDone
	<-followerDone
	return leader, second
}

// TestStaleFlight_PartialNotHandedToFollower pins the collapsed stale
// fallback flight: an unconditional follower of a Range request's fetch
// fetches its own response instead of receiving the leader's 206.
func TestStaleFlight_PartialNotHandedToFollower(t *testing.T) {
	t.Parallel()

	origin := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		if ctx.Request.Header.Peek(header.Range) != nil {
			ctx.Response.Header.Set(header.ContentRange, "bytes 0-4/10")
			ctx.SetStatusCode(fasthttp.StatusPartialContent)
			_, _ = ctx.WriteString("01234")
			return
		}
		ctx.SetStatusCode(fasthttp.StatusOK)
		_, _ = ctx.WriteString(fullRepresentation)
	}
	url := "http://example.com/stale-flight.bin"
	key := BuildKey(requestInfoFromURL(fasthttp.MethodGet, url), nil)

	// Defined here so the parked goroutine's stack names this test.
	unconditional := func(h *Handler) *fasthttp.RequestCtx {
		ctx := testCtx(fasthttp.MethodGet, url)
		h.ServeRequest(ctx)
		return ctx
	}

	leader, follower := servePartialFlight(t, url, origin, func(h *Handler) {
		h.ServeRequest(testCtx(fasthttp.MethodGet, url))
		makeStale(t, h, key)
	}, unconditional)

	assert.Equal(t, fasthttp.StatusPartialContent, respCode(leader))
	assert.Equal(t, "01234", respBody(leader))
	assert.Equal(t, fasthttp.StatusOK, respCode(follower),
		"an unconditional follower never receives the leader's 206")
	assert.Equal(t, fullRepresentation, respBody(follower))
}

// TestRevalidateFlight_PartialNotHandedToFollower pins the collapsed
// revalidation flight, where the origin applies the leader's Range once
// its condition is met (RFC 9110 §13.1.2): the unconditional follower
// revalidates on its own and keeps the full representation.
func TestRevalidateFlight_PartialNotHandedToFollower(t *testing.T) {
	t.Parallel()

	origin := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		switch {
		case ctx.Request.Header.Peek(header.Range) != nil:
			ctx.Response.Header.Set(header.ContentRange, "bytes 0-4/10")
			ctx.SetStatusCode(fasthttp.StatusPartialContent)
			_, _ = ctx.WriteString("01234")
		case ctx.Request.Header.Peek(header.IfNoneMatch) != nil:
			ctx.SetStatusCode(fasthttp.StatusNotModified)
		default:
			ctx.SetStatusCode(fasthttp.StatusOK)
			_, _ = ctx.WriteString(fullRepresentation)
		}
	}
	url := "http://example.com/revalidate-flight.bin"
	key := BuildKey(requestInfoFromURL(fasthttp.MethodGet, url), nil)

	// Defined here so the parked goroutine's stack names this test.
	unconditional := func(h *Handler) *fasthttp.RequestCtx {
		ctx := testCtx(fasthttp.MethodGet, url)
		h.ServeRequest(ctx)
		return ctx
	}

	leader, follower := servePartialFlight(t, url, origin, func(h *Handler) {
		h.ServeRequest(testCtx(fasthttp.MethodGet, url))
		makeStale(t, h, key)
	}, unconditional)

	assert.Equal(t, fasthttp.StatusPartialContent, respCode(leader))
	assert.Equal(t, "01234", respBody(leader))
	assert.Equal(t, fasthttp.StatusOK, respCode(follower),
		"an unconditional follower never receives the leader's 206")
	assert.Equal(t, fullRepresentation, respBody(follower))
}

// TestFlightUnshareable pins the flight-sharing rule on its own: a
// response carrying client state or a partial is withheld from every
// other caller, a failed flight is not.
func TestFlightUnshareable(t *testing.T) {
	t.Parallel()

	var cookied fasthttp.Response
	cookied.Header.Set(header.SetCookie, "sid=a")
	tests := []struct {
		name string
		res  fetchResult
		want bool
	}{
		{name: "ordinary response", res: fetchResult{StatusCode: fasthttp.StatusOK}},
		{name: "failed flight", res: fetchResult{StatusCode: fasthttp.StatusPartialContent, Err: errors.New("origin down")}},
		{name: "partial", res: fetchResult{StatusCode: fasthttp.StatusPartialContent}, want: true},
		{
			name: "client state",
			res:  fetchResult{StatusCode: fasthttp.StatusOK, Header: fromFastHTTPHeader(&cookied.Header)},
			want: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, flightUnshareable(tc.res))
		})
	}
}

package cache

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// purgeRecorder captures every key handed to the PurgeBroadcast hook.
type purgeRecorder struct {
	mu   sync.Mutex
	keys []api.Key
}

func (p *purgeRecorder) record(key api.Key) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keys = append(p.keys, key)
}

func (p *purgeRecorder) snapshot() []api.Key {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]api.Key(nil), p.keys...)
}

// newBroadcastHandler builds a Handler wired with a PurgeBroadcast hook
// that records every fan-out call (issue #753).
func newBroadcastHandler(t *testing.T, upstream fasthttp.RequestHandler, rec *purgeRecorder) *Handler {
	t.Helper()
	return NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  1 << 20,
			NumShards: 2,
		}),
		PurgeBroadcast: rec.record,
	})
}

// TestHandler_InvalidateBroadcastsKey pins the core fix for #753: a
// data-plane invalidating method (POST) fans the purged GET key out to
// the cluster hook, not just the local store.
func TestHandler_InvalidateBroadcastsKey(t *testing.T) {
	t.Parallel()
	rec := &purgeRecorder{}
	h := newBroadcastHandler(t, origin200("body"), rec)

	rr := testCtx("POST", "http://example.com/item")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))

	keys := rec.snapshot()
	require.Len(t, keys, 1)

	ri := requestInfoFromURL("GET", "http://example.com/item")
	require.Equal(t, BuildKey(ri, nil), keys[0], "broadcast must carry the GET-equivalent cache key")
}

// TestHandler_InvalidateBroadcastFiresOnLocalMiss pins the open question
// from #753: the fan-out fires even when the local purge reports
// owned=false. On a non-owner the local store is empty, but the owner
// may hold the object — owned=false must not suppress the broadcast.
func TestHandler_InvalidateBroadcastFiresOnLocalMiss(t *testing.T) {
	t.Parallel()
	rec := &purgeRecorder{}
	h := newBroadcastHandler(t, origin200("body"), rec)

	// No warm-up: the local store has nothing for this key.
	rr := testCtx("POST", "http://example.com/never-cached")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))

	require.Len(t, rec.snapshot(), 1, "broadcast must fire even when the local store does not hold the key")
}

// TestHandler_InvalidateBroadcastsLocationKeys pins RFC 9111 §4.4
// Location/Content-Location eviction on the fan-out: each derived key
// is broadcast once, in addition to the request key.
func TestHandler_InvalidateBroadcastsLocationKeys(t *testing.T) {
	t.Parallel()
	rec := &purgeRecorder{}
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.Location, "/elsewhere")
		ctx.SetStatusCode(201)
		_, _ = ctx.Write([]byte("created"))
	}
	h := newBroadcastHandler(t, upstream, rec)

	rr := testCtx("POST", "http://example.com/create")
	h.ServeRequest(rr)
	require.Equal(t, 201, respCode(rr))

	keys := rec.snapshot()
	require.Len(t, keys, 2)

	reqKey := BuildKey(requestInfoFromURL("GET", "http://example.com/create"), nil)
	locKey := BuildKey(requestInfoFromURL("GET", "http://example.com/elsewhere"), nil)
	require.Contains(t, keys, reqKey)
	require.Contains(t, keys, locKey)
}

// TestHandler_InvalidateBroadcastNotOn5xx pins that a failed origin
// exchange never fans an invalidation out (issue #753: only 2xx/3xx
// trigger RFC 9111 §4.4 invalidation).
func TestHandler_InvalidateBroadcastNotOn5xx(t *testing.T) {
	t.Parallel()
	rec := &purgeRecorder{}
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(500)
		_, _ = ctx.Write([]byte("boom"))
	}
	h := newBroadcastHandler(t, upstream, rec)

	rr := testCtx("POST", "http://example.com/failing")
	h.ServeRequest(rr)
	require.Equal(t, 500, respCode(rr))

	require.Empty(t, rec.snapshot(), "5xx origin response must not broadcast a purge")
}

// TestHandler_InvalidateBroadcastPerMethod covers PUT and DELETE, the
// other unsafe methods that route through the same invalidation path.
func TestHandler_InvalidateBroadcastPerMethod(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"PUT", "DELETE"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			rec := &purgeRecorder{}
			h := newBroadcastHandler(t, origin200("body"), rec)

			rr := testCtx(method, "http://example.com/item")
			h.ServeRequest(rr)
			require.Equal(t, 200, respCode(rr))
			require.Len(t, rec.snapshot(), 1)
		})
	}
}

// urlRecorder captures every URL handed to the OnInvalidated hook.
type urlRecorder struct {
	mu   sync.Mutex
	urls []string
}

func (u *urlRecorder) record(url string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.urls = append(u.urls, url)
}

func (u *urlRecorder) snapshot() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.urls...)
}

func newNotifyHandler(t *testing.T, upstream fasthttp.RequestHandler, rec *urlRecorder) *Handler {
	t.Helper()
	return NewHandler(HandlerConfig{
		Upstream:      upstream,
		FastClient:    &testFastClient{handler: upstream},
		Store:         storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2}),
		OnInvalidated: rec.record,
	})
}

// TestHandler_InvalidateNotifiesURL pins that the OnInvalidated hook
// receives the absolute request URL a downstream CDN would purge.
func TestHandler_InvalidateNotifiesURL(t *testing.T) {
	t.Parallel()
	rec := &urlRecorder{}
	h := newNotifyHandler(t, origin200("body"), rec)

	rr := testCtx("POST", "http://example.com/item?ver=2")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))

	urls := rec.snapshot()
	require.Len(t, urls, 1)
	require.Equal(t, "http://example.com/item?ver=2", urls[0], "the full request URL, query included, must be reported")
}

// TestHandler_InvalidateNotifiesLocationURLs pins that each
// Location/Content-Location target is reported alongside the request URL.
func TestHandler_InvalidateNotifiesLocationURLs(t *testing.T) {
	t.Parallel()
	rec := &urlRecorder{}
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.Location, "/elsewhere")
		ctx.SetStatusCode(201)
		_, _ = ctx.Write([]byte("created"))
	}
	h := newNotifyHandler(t, upstream, rec)

	rr := testCtx("POST", "http://example.com/create")
	h.ServeRequest(rr)
	require.Equal(t, 201, respCode(rr))

	urls := rec.snapshot()
	require.Len(t, urls, 2)
	require.Contains(t, urls, "http://example.com/create")
	require.Contains(t, urls, "http://example.com/elsewhere")
}

// TestHandler_InvalidateNotifyNotOn5xx pins that a failed origin exchange
// never triggers CDN propagation (issue #753: only 2xx/3xx invalidate).
func TestHandler_InvalidateNotifyNotOn5xx(t *testing.T) {
	t.Parallel()
	rec := &urlRecorder{}
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(500)
		_, _ = ctx.Write([]byte("boom"))
	}
	h := newNotifyHandler(t, upstream, rec)

	rr := testCtx("POST", "http://example.com/failing")
	h.ServeRequest(rr)
	require.Equal(t, 500, respCode(rr))

	require.Empty(t, rec.snapshot(), "5xx origin response must not notify a CDN purge")
}

// TestHandler_InvalidateNotifyNilHook pins that the invalidating path
// is a no-op (no panic) when CDN propagation is not wired.
func TestHandler_InvalidateNotifyNilHook(t *testing.T) {
	t.Parallel()
	h := NewHandler(HandlerConfig{
		Upstream:   origin200("body"),
		FastClient: &testFastClient{handler: origin200("body")},
		Store:      storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2}),
	})

	rr := testCtx("POST", "http://example.com/item")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
}

// TestHandler_InvalidateNotifySkipsCrossHostLocation pins that a
// Location target on a third-party host is purged locally but never
// reported to the CDN hook: the purge would target a different CDN
// zone and only produce API errors (Stripe checkouts, OAuth
// redirects).
func TestHandler_InvalidateNotifySkipsCrossHostLocation(t *testing.T) {
	t.Parallel()
	rec := &urlRecorder{}
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.Location, "https://checkout.stripe.com/c/pay/cs_test")
		ctx.SetStatusCode(303)
		_, _ = ctx.Write([]byte("see other"))
	}
	h := newNotifyHandler(t, upstream, rec)

	rr := testCtx("POST", "http://example.com/create-session")
	h.ServeRequest(rr)
	require.Equal(t, 303, respCode(rr))

	urls := rec.snapshot()
	require.Len(t, urls, 1, "only the request's own URL may be reported; the cross-host Location must not reach the CDN hook")
	require.Equal(t, "http://example.com/create-session", urls[0])
}

// TestHandler_InvalidateNotifyCaseVariantHost pins that a same-host
// Location spelled with a different host case still propagates.
func TestHandler_InvalidateNotifyCaseVariantHost(t *testing.T) {
	t.Parallel()
	rec := &urlRecorder{}
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.Location, "http://EXAMPLE.com/elsewhere")
		ctx.SetStatusCode(201)
		_, _ = ctx.Write([]byte("created"))
	}
	h := newNotifyHandler(t, upstream, rec)

	rr := testCtx("POST", "http://example.com/create")
	h.ServeRequest(rr)
	require.Equal(t, 201, respCode(rr))

	urls := rec.snapshot()
	require.Len(t, urls, 2)
	require.Contains(t, urls, "http://example.com/create")
	require.Contains(t, urls, "http://EXAMPLE.com/elsewhere")
}

func TestSameHost(t *testing.T) {
	t.Parallel()
	cases := []struct {
		url, host, scheme string
		want              bool
	}{
		{"http://example.com/x", "example.com", "http", true},
		{"https://example.com/x", "example.com", "http", true},
		{"http://EXAMPLE.com/x", "example.com", "http", true},
		{"http://example.com/x", "example.com:80", "http", true},
		{"https://example.com/x", "example.com:443", "https", true},
		{"http://example.com:443/x", "example.com", "https", false},
		{"http://example.com:8080/x", "example.com", "http", false},
		{"http://other.com/x", "example.com", "http", false},
		{"/relative", "example.com", "http", false},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, sameHost(tc.url, tc.host, tc.scheme), tc.url+" vs "+tc.host)
	}
}

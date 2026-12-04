package cache

// crossclient_poison_regression_test.go holds the regression tests for
// the cross-client response-leakage audit
// (docs/security/reviews/crossclient-response-leakage-audit.md) whose
// findings are NOT yet fixed. Each test is proven to fail on main and
// is quarantined behind t.Skip with a reference to its tracking issue;
// remove the Skip line when the corresponding fix lands and the test
// must then pass unchanged. The tests for the fixed findings live with
// their fixes: AUD-03 (stored partial) in range_test.go and
// stored_partial_test.go, AUD-04 (key/origin target parity) in
// key_origin_parity_regression_test.go.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// TestWarmFlight_Leader304ServedToUnconditionalFollower proves finding
// AUD-02 (issue #848): on a warm byte-handoff flight (a stored no-cache
// object without validators makes every request a Miss that keeps the
// object in scope), the leader's conditional fetch can settle as a 304,
// and publishFillVerdict hands that 304 to every follower — including
// followers that never sent a conditional. An unconditional client
// receives a bodiless 304 it cannot use (RFC 9110 §15.4: a 304 is only
// meaningful in reply to a conditional request).
//
// Expected failure on main: the follower parks (fetches == 1) and is
// served status=304, body empty. The fix direction is in issue #848.
func TestWarmFlight_Leader304ServedToUnconditionalFollower(t *testing.T) {
	t.Skip("quarantined: known failure, tracked by #848 (audit AUD-02) — remove when the fix lands")
	t.Parallel()

	origin := func(ctx *fasthttp.RequestCtx) {
		if len(ctx.Request.Header.Peek(header.IfNoneMatch)) > 0 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			return
		}
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("shared")
	}

	// Stored object: response no-cache without validators makes every
	// request a Miss decision with the object in scope, and
	// staleFallbackAllowed is false (response no-cache), so the miss
	// lands in fetchAndStore's warm byte-handoff flight.
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	defer store.Close(context.Background())
	h := NewHandler(HandlerConfig{
		Upstream:   origin,
		FastClient: &testFastClient{handler: origin},
		Store:      store,
	})
	defer h.Close(context.Background())
	key := BuildKey(requestInfoFromURL("GET", "http://warm.example.com/doc"), nil)
	_ = h.store.Put(context.Background(), key, &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "no-cache, max-age=60"),
		Body:       []byte("old"),
		BodySize:   3,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		// Pre-parsed flags (evaluateFast reads these, not the Header
		// map): no-cache without validators makes every request a Miss
		// that keeps the object in scope.
		CacheControl: "no-cache, max-age=60",
		RespNoCache:  true,
	})

	var fetches atomic.Int64
	release := make(chan struct{})
	gated := fasthttp.RequestHandler(func(ctx *fasthttp.RequestCtx) {
		if fetches.Add(1) == 1 {
			select {
			case <-release:
			case <-time.After(2 * time.Second):
			}
		}
		origin(ctx)
	})
	h.fastClient = &testFastClient{handler: gated}

	// The leader sends If-None-Match; the origin answers 304.
	leaderDone := make(chan struct{})
	go func() {
		defer close(leaderDone)
		lctx := testCtx("GET", "http://warm.example.com/doc")
		lctx.Request.Header.Set(header.IfNoneMatch, `"v1"`)
		h.ServeRequest(lctx)
	}()
	for fetches.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}

	// The follower is unconditional and parks on the leader's flight.
	followerDone := make(chan *fasthttp.RequestCtx, 1)
	go func() {
		fctx := testCtx("GET", "http://warm.example.com/doc")
		h.ServeRequest(fctx)
		followerDone <- fctx
	}()
	time.Sleep(50 * time.Millisecond) // let the follower park
	close(release)
	<-leaderDone

	select {
	case fctx := <-followerDone:
		// The follower never sent a conditional: it must receive the
		// full 200 representation, never the leader's 304.
		require.Equal(t, 200, respCode(fctx),
			"unconditional follower received the conditional leader's 304")
		require.Equal(t, "shared", respBody(fctx))
	case <-time.After(5 * time.Second):
		t.Fatal("follower did not terminate")
	}
}

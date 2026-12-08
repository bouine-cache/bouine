package cache

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/server/h1parser"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/testutil/testkey"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

var errAbortHandler = ErrAbortHandler

func origin200(body string) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte(body))
	}
}

func testHandler(t *testing.T, upstream fasthttp.RequestHandler) *Handler {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 2,
	})
	return NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})
}

// TestNewHandler_DefaultFetchConcurrency pins the built-in fetch-semaphore
// size: unset MaxFetchConcurrency must resolve to the documented default
// (256). The default is Little's-law-sized for realistic miss demand — the
// historical 32-slot default shed by construction once miss-rate ×
// origin-latency exceeded 32 (a 10% miss rate at 25k RPS against a 50 ms
// origin needs 125 slots and 75% of its misses 503'd), so any change to
// this number must re-justify the sizing math in the config docs and
// runbook 53.
func TestNewHandler_DefaultFetchConcurrency(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(_ *fasthttp.RequestCtx) {})
	require.Equal(t, defaultFetchConcurrency, cap(h.fetchSem))
	require.Equal(t, 256, defaultFetchConcurrency)
}

// TestHandler_NoCacheWithETag_RevalidatesOnUse pins the cache-tests
// cc-resp-no-cache-revalidate behavior: a response with Cache-Control:
// no-cache and an ETag (no other freshness) is stored, and every reuse
// revalidates conditionally (RFC 9111 §5.2.2.4 — no-cache requires
// successful validation before reuse, storage stays permitted by §3).
func TestHandler_NoCacheWithETag_RevalidatesOnUse(t *testing.T) {
	t.Parallel()
	var originINM []string
	upstream := func(ctx *fasthttp.RequestCtx) {
		if inm := ctx.Request.Header.Peek(header.IfNoneMatch); len(inm) > 0 {
			originINM = append(originINM, string(inm))
			ctx.Response.Header.Set(header.CacheControl, "no-cache")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			return
		}
		ctx.Response.Header.Set(header.CacheControl, "no-cache")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("body")
	}
	h := testHandler(t, upstream)

	rr := testCtx("GET", "http://example.com/nc")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "body", respBody(rr))

	cr := testCtx("GET", "http://example.com/nc")
	h.ServeRequest(cr)
	require.Equal(t, 200, respCode(cr), "origin 304 refreshes the stored response for the client")
	require.Equal(t, "REVALIDATED", respHeader(cr, header.XCache),
		"no-cache responses must be revalidated before reuse, not served stale")
	require.Equal(t, "body", respBody(cr))
	require.Equal(t, []string{`"v1"`}, originINM,
		"the revalidation must carry the stored validator")
}

// TestHandler_Revalidate_304WithoutContentType_KeepsStoredContentType
// pins the 304-merge corruption fixed alongside FromFastHTTP's
// no-default-content-type rule: fasthttp fabricates Content-Type
// "text/plain; charset=utf-8" when a response carries none, a
// revalidation 304 never carries one (RFC 9110 §15.4.5 omits
// representation metadata), and the fabricated value used to defeat
// MergeHeaders304's presence guard and overwrite the stored
// Content-Type. Every hard refresh (request no-cache) re-corrupted
// the object, so browsers rendered the HTML body as plain text and
// repeated refreshes never healed it.
func TestHandler_Revalidate_304WithoutContentType_KeepsStoredContentType(t *testing.T) {
	t.Parallel()
	const lm = "Wed, 02 Dec 2026 21:55:57 GMT"
	upstream := func(ctx *fasthttp.RequestCtx) {
		if len(ctx.Request.Header.Peek(header.IfModifiedSince)) > 0 {
			// A conformant 304: validator and Date, no Content-Type.
			ctx.Response.Header.Set(header.LastModified, lm)
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			return
		}
		ctx.Response.Header.Set(header.ContentType, "text/html; charset=utf-8")
		ctx.Response.Header.Set(header.LastModified, lm)
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("<html>body</html>")
	}
	h := testHandler(t, upstream)

	rr := testCtx("GET", "http://example.com/hr")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "text/html; charset=utf-8", respHeader(rr, header.ContentType))

	// Hard refresh: request no-cache revalidates against the stored
	// Last-Modified (evaluate dispatches Revalidate) and the origin
	// answers 304 without Content-Type.
	cr := testCtxWithHeader("GET", "http://example.com/hr", header.CacheControl, "no-cache")
	h.ServeRequest(cr)
	require.Equal(t, 200, respCode(cr))
	require.Equal(t, "REVALIDATED", respHeader(cr, header.XCache))
	require.Equal(t, "text/html; charset=utf-8", respHeader(cr, header.ContentType),
		"the 304 merge must keep the stored Content-Type, not fasthttp's fabricated text/plain")

	// The corruption used to persist into every later hit.
	hr := testCtx("GET", "http://example.com/hr")
	h.ServeRequest(hr)
	require.Equal(t, "HIT", respHeader(hr, header.XCache))
	require.Equal(t, "text/html; charset=utf-8", respHeader(hr, header.ContentType),
		"the stored object must keep its Content-Type across revalidation")
}

// varyMissUpstream serves a Vary: Abc origin that returns 200 to plain
// requests and answers a conditional request per notModified: 304 when
// the received If-None-Match list contains the stored ETag (true), or a
// full 200 with the new variant body (false) — the representation
// changed. The 304 carries no ETag — RFC 9110 §15.4.5 says a 304 SHOULD
// carry it, and plenty of origins and intermediary proxies do not —
// which is exactly the ambiguity the guards resolve. It records the
// observed INM and Abc values.
func varyMissUpstream(notModified bool, originINM, originAbc *[]string) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		*originAbc = append(*originAbc, string(ctx.Request.Header.Peek("Abc")))
		ctx.Response.Header.Set(header.Vary, "Abc")
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		if inm := ctx.Request.Header.Peek(header.IfNoneMatch); len(inm) > 0 {
			*originINM = append(*originINM, string(inm))
			if notModified && strings.Contains(string(inm), `"v1"`) {
				ctx.SetStatusCode(fasthttp.StatusNotModified)
				return
			}
		}
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("body-" + string(ctx.Request.Header.Peek("Abc")))
	}
}

// varyMissNamed304Upstream serves a Vary: Abc origin whose current
// representation for every request is the one tagged current: a 304
// answering an If-None-Match list names it explicitly (RFC 9110
// §15.4.5 — the 304 carries the selected representation's ETag).
// It records the observed If-None-Match and Abc values.
func varyMissNamed304Upstream(current string, originINM, originAbc *[]string) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		*originAbc = append(*originAbc, string(ctx.Request.Header.Peek("Abc")))
		ctx.Response.Header.Set(header.Vary, "Abc")
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		if inm := ctx.Request.Header.Peek(header.IfNoneMatch); len(inm) > 0 {
			*originINM = append(*originINM, string(inm))
			if strings.Contains(string(inm), current) {
				ctx.Response.Header.Set(header.ETag, current)
				ctx.SetStatusCode(fasthttp.StatusNotModified)
				return
			}
		}
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("body-" + string(ctx.Request.Header.Peek("Abc")))
	}
}

// TestHandler_VaryMiss_ReusesResolverETag304 pins the cache-tests
// conditional-etag-vary-headers-mismatch behavior (RFC 9111 §4.3.1): a
// request whose Vary values mismatch the stored variant still carries
// the stored resolver's ETag upstream. When the origin answers 304, the
// stored representation is freshened and served as a 200 — the wire
// request carried no conditional of the client's own.
func TestHandler_VaryMiss_ReusesResolverETag304(t *testing.T) {
	t.Parallel()
	var originINM, originAbc []string
	h := testHandler(t, varyMissUpstream(true, &originINM, &originAbc))

	r1 := testCtx("GET", "http://example.com/vary")
	r1.Request.Header.Set("Abc", "123")
	h.ServeRequest(r1)
	require.Equal(t, 200, respCode(r1))
	require.Equal(t, "MISS", respHeader(r1, header.XCache))
	require.Equal(t, "body-123", respBody(r1))

	r2 := testCtx("GET", "http://example.com/vary")
	r2.Request.Header.Set("Abc", "456")
	h.ServeRequest(r2)
	require.Equal(t, 200, respCode(r2),
		"a 304 to the resolver's validator must become a 200 for the client")
	require.Equal(t, "REVALIDATED", respHeader(r2, header.XCache))
	require.Equal(t, "body-123", respBody(r2),
		"the origin asserted the stored representation is current, so it is reused")
	require.Equal(t, []string{`"v1"`}, originINM,
		"the vary-mismatch fetch must carry the stored resolver's validator")
	require.Equal(t, []string{"123", "456"}, originAbc)
}

// TestHandler_VaryMiss_FullResponseFillsVariant is the complement: when
// the origin answers the resolver-ETag revalidation with a full 200,
// the response fills the request's variant normally and is stored
// under the variant key.
func TestHandler_VaryMiss_FullResponseFillsVariant(t *testing.T) {
	t.Parallel()
	var originINM []string
	var originAbc []string
	h := testHandler(t, varyMissUpstream(false, &originINM, &originAbc))

	r1 := testCtx("GET", "http://example.com/vary2")
	r1.Request.Header.Set("Abc", "123")
	h.ServeRequest(r1)
	require.Equal(t, "body-123", respBody(r1))

	r2 := testCtx("GET", "http://example.com/vary2")
	r2.Request.Header.Set("Abc", "456")
	h.ServeRequest(r2)
	require.Equal(t, 200, respCode(r2))
	require.Equal(t, "MISS", respHeader(r2, header.XCache))
	require.Equal(t, "body-456", respBody(r2))
	require.Equal(t, []string{`"v1"`}, originINM)

	// The fetched variant is now stored: a repeat request hits it.
	r3 := testCtx("GET", "http://example.com/vary2")
	r3.Request.Header.Set("Abc", "456")
	h.ServeRequest(r3)
	require.Equal(t, "HIT", respHeader(r3, header.XCache))
	require.Equal(t, "body-456", respBody(r3))
}

// TestHandler_VaryMiss_Ambiguous304FallsBackToFill pins the union
// clause plus its ambiguity guard: a client that brings its own
// If-None-Match list on a vary-mismatch request gets the union with
// the stored resolver's entity-tag (RFC 9111 §4.3.1's MAY-combine
// clause), but when the origin's 304 does not name which tag matched
// (no ETag — RFC 9110 §13.1.2 allows a 304 when ANY listed tag
// matches), the client's own tag may be the current representation
// for this variant. Nothing about the stored resolver's body is
// proven, so the attempt falls back to the ordinary unconditional
// fill, whose origin answer is authoritative.
func TestHandler_VaryMiss_Ambiguous304FallsBackToFill(t *testing.T) {
	t.Parallel()
	var originINM []string
	var originAbc []string
	h := testHandler(t, varyMissUpstream(true, &originINM, &originAbc))

	r1 := testCtx("GET", "http://example.com/vary3")
	r1.Request.Header.Set("Abc", "123")
	h.ServeRequest(r1)
	require.Equal(t, "body-123", respBody(r1))

	r2 := testCtx("GET", "http://example.com/vary3")
	r2.Request.Header.Set("Abc", "456")
	r2.Request.Header.Set(header.IfNoneMatch, `"v9"`)
	h.ServeRequest(r2)
	require.Equal(t, []string{`"v9", "v1"`, `"v9"`}, originINM,
		"the first fetch unions the client's list with the stored tag; the fallback refetch carries the client's own list")
	require.Equal(t, 200, respCode(r2),
		"the ambiguous 304 must not serve the stored resolver's body")
	require.Equal(t, "body-456", respBody(r2),
		"the unconditional fill serves this request's own variant content")
}

// TestHandler_VaryMiss_ClientConditionalGets304 pins the complement of
// RFC 9111 §4.3.2's MUST-generate-200 clause for the vary-miss path:
// when the origin's 304 names the stored resolver's entity-tag (the
// current representation for this request is the stored one) and that
// tag is also in the client's own If-None-Match list, the client's
// condition was validated and the client receives its 304 — in a
// single origin round trip.
func TestHandler_VaryMiss_ClientConditionalGets304(t *testing.T) {
	t.Parallel()
	var originINM []string
	var originAbc []string
	h := testHandler(t, varyMissNamed304Upstream(`"v1"`, &originINM, &originAbc))

	r1 := testCtx("GET", "http://example.com/vary4")
	r1.Request.Header.Set("Abc", "123")
	h.ServeRequest(r1)
	require.Equal(t, "body-123", respBody(r1))

	r2 := testCtx("GET", "http://example.com/vary4")
	r2.Request.Header.Set("Abc", "456")
	r2.Request.Header.Set(header.IfNoneMatch, `"v1"`)
	h.ServeRequest(r2)
	require.Equal(t, []string{`"v1", "v1"`}, originINM,
		"the client's matching tag is unioned with the stored one, single fetch")
	require.Equal(t, 304, respCode(r2),
		"the origin validated the client's own tag, so the client gets its 304")
	require.Equal(t, 0, len(r2.Response.Body()))
}

// TestHandler_VaryMiss_304NamesClientTag pins the cross-requester
// guard: when the origin's 304 names the CLIENT's own entity-tag as
// the current representation for this request (the stored resolver's
// variant is not current), the client gets its 304 and the stored
// resolver is left untouched. Adopting the 304's metadata into the
// stored resolver would corrupt it — body from one variant, ETag
// from another — and serve wrong content to every future variant
// miss.
func TestHandler_VaryMiss_304NamesClientTag(t *testing.T) {
	t.Parallel()
	var originINM []string
	var originAbc []string
	h := testHandler(t, varyMissNamed304Upstream(`"v0"`, &originINM, &originAbc))

	r1 := testCtx("GET", "http://example.com/vary7")
	r1.Request.Header.Set("Abc", "123")
	h.ServeRequest(r1)
	require.Equal(t, "body-123", respBody(r1))

	r2 := testCtx("GET", "http://example.com/vary7")
	r2.Request.Header.Set("Abc", "456")
	r2.Request.Header.Set(header.IfNoneMatch, `"v0"`)
	h.ServeRequest(r2)
	require.Equal(t, []string{`"v0", "v1"`}, originINM,
		"the client's list is unioned with the stored resolver's tag")
	require.Equal(t, 304, respCode(r2),
		"the origin named the client's own tag: its cached copy is current")
	require.Equal(t, 0, len(r2.Response.Body()))

	key := BuildKeyFast([]byte("GET"), []byte("/vary7"), []byte("example.com"), []byte("/vary7"), false, nil)
	obj, _, err := h.store.Get(t.Context(), key)
	require.NoError(t, err)
	require.NotNil(t, obj, "the stored resolver must survive")
	require.Equal(t, `"v1"`, obj.ETag,
		"the stored resolver's validator must not be overwritten by the client-tag 304")
}

// TestHandler_VaryMiss_304DoesNotFreshenResolver pins the §4.3.4 half
// of the guard: the 304 was generated for a request whose Vary values
// differ from the stored resolver's own variant, so the resolver's body
// is served (RFC 9111 §4.3.2's reuse clause) but the STORED resolver is
// never freshened — its freshness window must not be extended on the
// strength of another requester's validation, during which the origin
// may have rotated the resolver's own variant.
func TestHandler_VaryMiss_304DoesNotFreshenResolver(t *testing.T) {
	t.Parallel()
	var originINM []string
	var originAbc []string
	h := testHandler(t, varyMissUpstream(true, &originINM, &originAbc))

	r1 := testCtx("GET", "http://example.com/varynf")
	r1.Request.Header.Set("Abc", "123")
	h.ServeRequest(r1)
	require.Equal(t, "body-123", respBody(r1))

	expireStoredObject(t, h, "/varynf")
	key := BuildKeyFast([]byte("GET"), []byte("/varynf"), []byte("example.com"), []byte("/varynf"), false, nil)
	stored, _, err := h.store.Get(t.Context(), key)
	require.NoError(t, err)
	require.NotNil(t, stored)
	expiredAt := stored.StoredAt.Add(stored.TTL)
	require.True(t, expiredAt.Before(time.Now()), "precondition: the resolver is stale")

	r2 := testCtx("GET", "http://example.com/varynf")
	r2.Request.Header.Set("Abc", "456")
	h.ServeRequest(r2)
	require.Equal(t, 200, respCode(r2), "the resolver-validated 304 serves the stored body")
	require.Equal(t, "body-123", respBody(r2))

	after, _, err := h.store.Get(t.Context(), key)
	require.NoError(t, err)
	require.NotNil(t, after, "the stored resolver must survive the vary-miss 304")
	require.Equal(t, expiredAt, after.StoredAt.Add(after.TTL),
		"the stored resolver's expiry must be untouched — its own variant's freshness was never validated")
}

// TestHandler_ColdMissOrigin304_NeverStored pins RFC 9110 §15.4.5 on
// the miss path: the origin's 304 answers the client's own conditional
// and is forwarded to that client, but it is never stored — a bodiless
// 304 can satisfy no later request, yet it was previously stored as a
// fresh hit and re-served to subsequent unconditional clients.
func TestHandler_ColdMissOrigin304_NeverStored(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		if len(ctx.Request.Header.Peek(header.IfNoneMatch)) > 0 {
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			return
		}
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("body")
	}
	h := testHandler(t, upstream)

	r1 := testCtx("GET", "http://example.com/c304")
	r1.Request.Header.Set(header.IfNoneMatch, `"v1"`)
	h.ServeRequest(r1)
	require.Equal(t, 304, respCode(r1), "the client's conditional is answered")

	r2 := testCtx("GET", "http://example.com/c304")
	h.ServeRequest(r2)
	require.Equal(t, 200, respCode(r2),
		"the bodiless 304 must never be stored and re-served to an unconditional client")
	require.Equal(t, "body", respBody(r2))
}

// TestHandler_VaryMiss_WildcardNotUnioned pins that a bare If-None-Match
// wildcard is forwarded verbatim: unioning it into a list would be
// invalid field syntax (RFC 9110 §13.1.2) that an origin may reject.
func TestHandler_VaryMiss_WildcardNotUnioned(t *testing.T) {
	t.Parallel()
	var originINM []string
	var originAbc []string
	h := testHandler(t, varyMissUpstream(true, &originINM, &originAbc))

	r1 := testCtx("GET", "http://example.com/vary5")
	r1.Request.Header.Set("Abc", "123")
	h.ServeRequest(r1)
	require.Equal(t, "body-123", respBody(r1))

	r2 := testCtx("GET", "http://example.com/vary5")
	r2.Request.Header.Set("Abc", "456")
	r2.Request.Header.Set(header.IfNoneMatch, "*")
	h.ServeRequest(r2)
	require.Equal(t, []string{"*"}, originINM,
		"the wildcard must never be unioned into an entity-tag list")
	// The test origin does not 304 on '*', so the ordinary fill happens.
	require.Equal(t, 200, respCode(r2))
}

// TestHandler_VaryMiss_AuthorizedRequestSkipsValidatorReuse pins the
// ADR-0052 posture: a request carrying Authorization (or Cookie) never
// reuses another requester's stored validators — the resolver could be
// a different identity's variant. The fetch is unconditionally
// forwarded, exactly as before this optimization existed.
func TestHandler_VaryMiss_AuthorizedRequestSkipsValidatorReuse(t *testing.T) {
	t.Parallel()
	var originINM []string
	var originAbc []string
	h := testHandler(t, varyMissUpstream(true, &originINM, &originAbc))

	r1 := testCtx("GET", "http://example.com/vary6")
	r1.Request.Header.Set("Abc", "123")
	h.ServeRequest(r1)
	require.Equal(t, "body-123", respBody(r1))

	r2 := testCtx("GET", "http://example.com/vary6")
	r2.Request.Header.Set("Abc", "456")
	r2.Request.Header.Set(header.Authorization, "Bearer token")
	h.ServeRequest(r2)
	require.Empty(t, originINM,
		"an authorized request must not reuse the stored resolver's validator")
	require.Equal(t, 200, respCode(r2))
	require.Equal(t, "body-456", respBody(r2),
		"the unconditional fetch serves the origin's response for this identity")
}

func TestHandler_MissThenHit(t *testing.T) {
	t.Parallel()
	var originCalls int
	upstream := func(ctx *fasthttp.RequestCtx) {
		originCalls++
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("cached-body"))
	}
	h := testHandler(t, upstream)

	// First request — MISS, fetches from origin.
	rr1 := testCtx("GET", "http://example.com/foo")
	h.ServeRequest(rr1)
	require.Equal(t, 200, respCode(rr1))
	require.Equal(t, "MISS", respHeader(rr1, header.XCache))
	require.Equal(t, "cached-body", respBody(rr1))

	// Second request — HIT, served from cache.
	rr2 := testCtx("GET", "http://example.com/foo")
	h.ServeRequest(rr2)
	require.Equal(t, 200, respCode(rr2))
	require.Equal(t, "HIT", respHeader(rr2, header.XCache))
	require.Equal(t, "cached-body", respBody(rr2))

	// Age header should be present.
	require.NotEqual(t, "", respHeader(rr2, header.Age))

	// Origin should have been called only once.
	require.Equal(t, 1, originCalls)
}

func TestHandler_NoStoreNotCached(t *testing.T) {
	t.Parallel()
	var calls int
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		calls++
		ctx.Response.Header.Set(header.CacheControl, "no-store")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("private"))
	})

	for range 3 {
		rr := testCtx("GET", "http://example.com/x")
		h.ServeRequest(rr)
		require.Equal(t, 200, respCode(rr))
	}
	require.Equal(t, 3, calls)
}

func TestHandler_PostInvalidatesAndStores(t *testing.T) {
	t.Parallel()
	// RFC 9111 §4.4: POST invalidates cached GET response.
	// RFC 7231 §9.3.3: the POST response is stored under the GET key
	// when it carries explicit freshness and Content-Location names the
	// request URI.
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		if string(ctx.Method()) == "POST" {
			ctx.Response.Header.Set(header.ContentLocation, string(ctx.Path()))
		}
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	})

	// Populate cache with GET.
	rr := testCtx("GET", "http://example.com/res")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))

	// POST invalidates cache AND stores the cacheable response under GET key.
	rr2 := testCtx("POST", "http://example.com/res")
	h.ServeRequest(rr2)

	// GET — should be HIT (POST response stored after invalidation).
	rr3 := testCtx("GET", "http://example.com/res")
	h.ServeRequest(rr3)
	require.Equal(t, "HIT", respHeader(rr3, header.XCache))
}

func TestHandler_InvalidateLocation_BarePath(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ContentLocation, "/other")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	})

	rr := testCtx("GET", "http://example.com/other")
	h.ServeRequest(rr)

	rr = testCtx("GET", "http://example.com/other")
	h.ServeRequest(rr)
	require.Equal(t, "HIT", respHeader(rr, header.XCache))

	h.ServeRequest(testCtx("POST", "http://example.com/submit"))

	rr2 := testCtx("GET", "http://example.com/other")
	h.ServeRequest(rr2)
	require.NotEqual(t, "HIT", respHeader(rr2, header.XCache))
}

func TestHandler_InvalidateLocation_BarePathWithQueryOnPost(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ContentLocation, "/other")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	})

	rr := testCtx("GET", "http://example.com/other")
	h.ServeRequest(rr)

	h.ServeRequest(testCtx("POST", "http://example.com/submit?ref=1"))

	rr = testCtx("GET", "http://example.com/other")
	h.ServeRequest(rr)
	require.NotEqual(t, "HIT", respHeader(rr, header.XCache))
}

func TestHandler_InvalidateLocation_AbsoluteURL(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ContentLocation, "http://example.com:80/cdn/v2.json?x=1")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	})

	rr := testCtx("GET", "http://example.com/cdn/v2.json?x=1")
	h.ServeRequest(rr)

	rr = testCtx("GET", "http://example.com/cdn/v2.json?x=1")
	h.ServeRequest(rr)
	require.Equal(t, "HIT", respHeader(rr, header.XCache))

	h.ServeRequest(testCtx("POST", "http://example.com/submit"))

	rr2 := testCtx("GET", "http://example.com/cdn/v2.json?x=1")
	h.ServeRequest(rr2)
	require.NotEqual(t, "HIT", respHeader(rr2, header.XCache))
}

func TestHandler_InvalidateLocation_RelativePath(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ContentLocation, "../v2.json")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	})

	rr := testCtx("GET", "http://example.com/api/v2.json")
	h.ServeRequest(rr)

	rr = testCtx("GET", "http://example.com/api/v2.json")
	h.ServeRequest(rr)
	require.Equal(t, "HIT", respHeader(rr, header.XCache))

	h.ServeRequest(testCtx("POST", "http://example.com/api/sub/submit"))

	rr2 := testCtx("GET", "http://example.com/api/v2.json")
	h.ServeRequest(rr2)
	require.NotEqual(t, "HIT", respHeader(rr2, header.XCache))
}

func TestHandler_InvalidateLocation_DifferentHost(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ContentLocation, "http://other.example.com/resource")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	})

	rr := testCtx("GET", "http://other.example.com/resource")
	h.ServeRequest(rr)

	rr = testCtx("GET", "http://other.example.com/resource")
	h.ServeRequest(rr)
	require.Equal(t, "HIT", respHeader(rr, header.XCache))

	h.ServeRequest(testCtx("POST", "http://example.com/submit"))

	rr2 := testCtx("GET", "http://other.example.com/resource")
	h.ServeRequest(rr2)
	require.NotEqual(t, "HIT", respHeader(rr2, header.XCache))
}

func TestHandler_InvalidateLocation_LocationHeader(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.Location, "/redirect-target")
		ctx.SetStatusCode(201)
		_, _ = ctx.Write([]byte("created"))
	})

	rr := testCtx("GET", "http://example.com/redirect-target")
	h.ServeRequest(rr)

	rr = testCtx("GET", "http://example.com/redirect-target")
	h.ServeRequest(rr)
	require.Equal(t, "HIT", respHeader(rr, header.XCache))

	h.ServeRequest(testCtx("POST", "http://example.com/create"))

	rr2 := testCtx("GET", "http://example.com/redirect-target")
	h.ServeRequest(rr2)
	require.NotEqual(t, "HIT", respHeader(rr2, header.XCache))
}

func TestHandler_BypassOnRequestNoStore(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))

	// Populate cache.
	rr := testCtx("GET", "http://example.com/bp")
	h.ServeRequest(rr)

	// Request with no-store bypasses cache — goes directly to upstream.
	req := testCtx("GET", "http://example.com/bp")
	req.Request.Header.Set(header.CacheControl, "no-store")
	rr2 := req
	h.ServeRequest(rr2)
	require.Equal(t, 200, respCode(rr2))
}

func TestHandler_BypassOnRequestNoStoreWithOtherDirectives(t *testing.T) {
	t.Parallel()
	cases := []string{
		"no-store, max-age=60",
		"max-age=60, no-store",
		" no-store ",
		"NO-STORE",
	}
	for _, cc := range cases {
		t.Run(cc, func(t *testing.T) {
			t.Parallel()
			var originCalls atomic.Int32
			upstream := func(ctx *fasthttp.RequestCtx) {
				originCalls.Add(1)
				origin200("body")(ctx)
			}
			h := testHandler(t, upstream)

			rr := testCtx("GET", "http://example.com/ns")
			h.ServeRequest(rr)

			req := testCtx("GET", "http://example.com/ns")
			req.Request.Header.Set(header.CacheControl, cc)
			rr = req
			h.ServeRequest(rr)
			if respCode(rr) != 200 {
				t.Fatalf("bypass status = %d", respCode(rr))
			}
			if got := originCalls.Load(); got != 2 {
				t.Fatalf("origin called %d times, want 2 (no-store must bypass)", got)
			}
		})
	}
}

func TestHandler_HeadServedFromCache(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("full-body"))

	// Populate with GET.
	rr := testCtx("GET", "http://example.com/hd")
	h.ServeRequest(rr)

	// HEAD should hit cache but not return body.
	rr2 := testCtx("HEAD", "http://example.com/hd")
	h.ServeRequest(rr2)
	require.Equal(t, 200, respCode(rr2))
	require.Equal(t, "HIT", respHeader(rr2, header.XCache))
	require.Equal(t, 0, len(rr2.Response.Body()))
}

// expireStoredObject rewinds the stored object's StoredAt past its TTL
// so the next request revalidates instead of hitting (the reaper is not
// waited for). Test helper for issue #752.
func expireStoredObject(t *testing.T, h *Handler, path string) {
	t.Helper()
	key := BuildKeyFast([]byte("GET"), []byte(path), []byte("example.com"), []byte(path), false, nil)
	obj, _, err := h.store.Get(t.Context(), key)
	require.NoError(t, err)
	require.NotNil(t, obj, "expected the warm GET to have stored the object")
	obj.StoredAt = obj.StoredAt.Add(-2 * obj.TTL)
	require.NoError(t, h.store.Put(t.Context(), key, obj))
}

// TestHandler_HeadRevalidate_Origin200_MustNotReplaceStoredBody is the
// issue #752 regression: a HEAD revalidation whose origin answers 200
// (content changed, body absent because the request was HEAD) must not
// store the empty response under the GET-shared cache key. A subsequent
// GET must still serve a non-empty body — either the previous stored
// body or a fresh origin fetch, never the poisoned empty one.
func TestHandler_HeadRevalidate_Origin200_MustNotReplaceStoredBody(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:       1 << 20,
		NumShards:      2,
		ReaperInterval: -1,
	})
	upstream := func(ctx *fasthttp.RequestCtx) {
		if len(ctx.Request.Header.Peek(header.IfNoneMatch)) > 0 {
			// Content changed: full 200. A real origin sends the new body
			// to a conditional GET and no body to a conditional HEAD
			// (RFC 9110 §9.3.2: HEAD responses have no body).
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v2"`)
			ctx.SetStatusCode(fasthttp.StatusOK)
			if !ctx.IsHead() {
				_, _ = ctx.WriteString("changed-body")
			}
			return
		}
		origin200("original-body")(ctx)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})

	rr := testCtx("GET", "http://example.com/hd")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "original-body", respBody(rr))

	expireStoredObject(t, h, "/hd")

	hr := testCtx("HEAD", "http://example.com/hd")
	h.ServeRequest(hr)
	require.Equal(t, 200, respCode(hr))
	// The origin answered 200 (not 304), so the client receives the
	// fresh origin response — X-Cache: MISS from writeAndMaybeStore.
	require.Equal(t, "MISS", respHeader(hr, header.XCache))
	require.Equal(t, 0, len(hr.Response.Body()), "HEAD response must not carry a body")

	gr := testCtx("GET", "http://example.com/hd")
	h.ServeRequest(gr)
	// The HEAD exchange left the previous body stored; the GET
	// revalidates (origin 200 + full body) and serves the new content —
	// never the poisoned empty body.
	require.Equal(t, "changed-body", respBody(gr),
		"GET after a HEAD-200 revalidation must never serve the poisoned empty body (issue #752)")
}

// TestHandler_HeadRevalidate_Origin304_KeepsStoredBody pins the healthy
// half of the same exchange: a 304 refresh clones the body from the
// stale object (refreshFrom304), so a HEAD revalidation must keep the
// stored body servable to subsequent GETs.
func TestHandler_HeadRevalidate_Origin304_KeepsStoredBody(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:       1 << 20,
		NumShards:      2,
		ReaperInterval: -1,
	})
	upstream := func(ctx *fasthttp.RequestCtx) {
		if len(ctx.Request.Header.Peek(header.IfNoneMatch)) > 0 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			return
		}
		origin200("full-body")(ctx)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})

	rr := testCtx("GET", "http://example.com/hd304")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "full-body", respBody(rr))

	expireStoredObject(t, h, "/hd304")

	hr := testCtx("HEAD", "http://example.com/hd304")
	h.ServeRequest(hr)
	require.Equal(t, 200, respCode(hr))
	require.Equal(t, "REVALIDATED", respHeader(hr, header.XCache))
	require.Equal(t, 0, len(hr.Response.Body()))

	gr := testCtx("GET", "http://example.com/hd304")
	h.ServeRequest(gr)
	require.Equal(t, "HIT", respHeader(gr, header.XCache))
	require.Equal(t, "full-body", respBody(gr),
		"HEAD-304 revalidation must preserve the stored body for subsequent GETs")
}

// TestHandler_HeadFreshening_Origin200_UpdatesStoredEntry pins RFC 9111
// §4.3.5 (cache-tests head-200-update / head-200-freshness-update): a HEAD
// response received while revalidating a stale stored GET entry freshens
// that entry — headers received in the HEAD response replace the stored
// ones (RFC 9111 §3.2) and its freshness metadata resets the stored TTL —
// while the stored body is preserved (issue #752: a HEAD exchange must
// never store a bodiless response over the GET representation).
func TestHandler_HeadFreshening_Origin200_UpdatesStoredEntry(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		if ctx.IsHead() {
			ctx.Response.Header.Set(header.CacheControl, "max-age=1000")
			ctx.Response.Header.Set("Template-A", "2")
			// A real origin (Node, nginx) echoes the representation's
			// Content-Length on a HEAD response (RFC 9110 §9.3.2).
			ctx.Response.Header.Set(header.ContentLength, "9")
			ctx.SetStatusCode(200)
			return
		}
		ctx.Response.Header.Set(header.CacheControl, "max-age=2")
		ctx.Response.Header.Set("Template-A", "1")
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("orig-body")
	}
	h := testHandler(t, upstream)

	rr := testCtx("GET", "http://example.com/hf")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "orig-body", respBody(rr))

	expireStoredObject(t, h, "/hf")

	hr := testCtx("HEAD", "http://example.com/hf")
	h.ServeRequest(hr)
	require.Equal(t, 200, respCode(hr))
	require.Equal(t, "REVALIDATED", respHeader(hr, header.XCache))
	require.Equal(t, "2", respHeader(hr, "Template-A"),
		"a header received in the HEAD response must replace the stored one (RFC 9111 §3.2)")
	require.Equal(t, 0, len(hr.Response.Body()), "HEAD responses must not carry a body")

	gr := testCtx("GET", "http://example.com/hf")
	h.ServeRequest(gr)
	require.Equal(t, "HIT", respHeader(gr, header.XCache),
		"the HEAD response's freshness metadata must freshen the stored entry (RFC 9111 §4.3.5)")
	require.Equal(t, "orig-body", respBody(gr),
		"freshening must keep the stored GET body, never the bodiless HEAD exchange (issue #752)")
	require.Equal(t, "2", respHeader(gr, "Template-A"))
}

// TestHandler_HeadFreshening_RetainsStoredHeadersNotReceived pins the
// header-retention half of the RFC 9111 §3.2 merge on the HEAD-freshen
// path (cache-tests head-200-retain): a HEAD response that omits a stored
// header must not drop it from the stored entry — dropping it corrupted
// the cached entry for every subsequent GET on that key.
func TestHandler_HeadFreshening_RetainsStoredHeadersNotReceived(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		if ctx.IsHead() {
			// Origin HEAD response carries no Cache-Control and no
			// Template-A: everything but its own Date is retained.
			ctx.Response.Header.Set(header.ContentLength, "11")
			ctx.SetStatusCode(200)
			return
		}
		ctx.Response.Header.Set(header.CacheControl, "max-age=1000")
		ctx.Response.Header.Set("Template-A", "1")
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("retain-body")
	}
	h := testHandler(t, upstream)

	rr := testCtx("GET", "http://example.com/hf-retain")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "retain-body", respBody(rr))

	expireStoredObject(t, h, "/hf-retain")

	hr := testCtx("HEAD", "http://example.com/hf-retain")
	h.ServeRequest(hr)
	require.Equal(t, 200, respCode(hr))
	require.Equal(t, "REVALIDATED", respHeader(hr, header.XCache))
	require.Equal(t, "1", respHeader(hr, "Template-A"),
		"headers absent from the HEAD response must be retained from the stored entry (RFC 9111 §3.2)")

	gr := testCtx("GET", "http://example.com/hf-retain")
	h.ServeRequest(gr)
	require.Equal(t, "HIT", respHeader(gr, header.XCache))
	require.Equal(t, "1", respHeader(gr, "Template-A"),
		"the freshened entry must keep headers the HEAD response did not carry")
	require.Equal(t, "retain-body", respBody(gr))
}

// TestHandler_HeadFreshening_Origin410_UpdatesStoredFields pins the
// cache-tests head-410-update expectation: a 410 response to a HEAD
// updates the stored entry's header fields and freshness while the stored
// status (200) and body are preserved — the client still receives the
// origin's 410 for the HEAD itself.
func TestHandler_HeadFreshening_Origin410_UpdatesStoredFields(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		if ctx.IsHead() {
			ctx.Response.Header.Set(header.CacheControl, "max-age=1000")
			ctx.Response.Header.Set("Template-A", "2")
			ctx.Response.Header.Set(header.ContentLength, "9")
			ctx.SetStatusCode(fasthttp.StatusGone)
			return
		}
		ctx.Response.Header.Set(header.CacheControl, "max-age=2")
		ctx.Response.Header.Set("Template-A", "1")
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("gone-body")
	}
	h := testHandler(t, upstream)

	rr := testCtx("GET", "http://example.com/hf-410")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "gone-body", respBody(rr))

	expireStoredObject(t, h, "/hf-410")

	hr := testCtx("HEAD", "http://example.com/hf-410")
	h.ServeRequest(hr)
	require.Equal(t, fasthttp.StatusGone, respCode(hr), "the origin's HEAD status is written through")
	require.Equal(t, 0, len(hr.Response.Body()))

	gr := testCtx("GET", "http://example.com/hf-410")
	h.ServeRequest(gr)
	require.Equal(t, "HIT", respHeader(gr, header.XCache))
	require.Equal(t, 200, respCode(gr),
		"the stored GET status is preserved; only header fields are updated (RFC 9111 §3.2)")
	require.Equal(t, "2", respHeader(gr, "Template-A"))
	require.Equal(t, "gone-body", respBody(gr))
}

// TestHandler_HeadFreshening_ValidatorMismatch_LeavesEntryStale pins the
// RFC 9111 §4.3.5 mismatch gate: when the HEAD response's validators (or
// its Content-Length) do not match the stored entry, the cache considers
// the stored response stale — no freshening — so the next GET must
// revalidate rather than hit a metadata-refreshed entry.
func TestHandler_HeadFreshening_ValidatorMismatch_LeavesEntryStale(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		head func(ctx *fasthttp.RequestCtx)
	}{
		{
			name: "etag mismatch",
			head: func(ctx *fasthttp.RequestCtx) {
				ctx.Response.Header.Set(header.CacheControl, "max-age=1000")
				ctx.Response.Header.Set(header.ETag, `"v2"`)
				ctx.SetStatusCode(200)
			},
		},
		{
			name: "content-length mismatch",
			head: func(ctx *fasthttp.RequestCtx) {
				ctx.Response.Header.Set(header.CacheControl, "max-age=1000")
				ctx.Response.Header.Set(header.ETag, `"v1"`)
				ctx.Response.Header.Set(header.ContentLength, "999")
				ctx.SetStatusCode(200)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			upstream := func(ctx *fasthttp.RequestCtx) {
				if ctx.IsHead() {
					tc.head(ctx)
					return
				}
				if len(ctx.Request.Header.Peek(header.IfNoneMatch)) > 0 && !ctx.IsHead() {
					ctx.Response.Header.Set(header.CacheControl, "max-age=1000")
					ctx.Response.Header.Set(header.ETag, `"v2"`)
					ctx.SetStatusCode(200)
					_, _ = ctx.WriteString("changed-body")
					return
				}
				ctx.Response.Header.Set(header.CacheControl, "max-age=2")
				ctx.Response.Header.Set(header.ETag, `"v1"`)
				ctx.SetStatusCode(200)
				_, _ = ctx.WriteString("match-body")
			}
			h := testHandler(t, upstream)

			rr := testCtx("GET", "http://example.com/hf-mismatch")
			h.ServeRequest(rr)
			require.Equal(t, "MISS", respHeader(rr, header.XCache))
			require.Equal(t, "match-body", respBody(rr))

			expireStoredObject(t, h, "/hf-mismatch")

			hr := testCtx("HEAD", "http://example.com/hf-mismatch")
			h.ServeRequest(hr)
			require.Equal(t, 200, respCode(hr))

			gr := testCtx("GET", "http://example.com/hf-mismatch")
			h.ServeRequest(gr)
			require.NotEqual(t, "HIT", respHeader(gr, header.XCache),
				"a mismatching HEAD response must not freshen the stored entry (RFC 9111 §4.3.5)")
			require.Equal(t, "changed-body", respBody(gr),
				"the next GET must revalidate and pick up the new content")
		})
	}
}

// revalidate304Upstream returns an origin that serves a validator-bearing
// 200 to plain requests and a 304 to any conditional request, recording
// the received If-Modified-Since in *seen ("" when the request was not
// conditional).
func revalidate304Upstream(lm, etag string, seen *string) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.LastModified, lm)
		ctx.Response.Header.Set(header.ETag, etag)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		if ims := ctx.Request.Header.Peek(header.IfModifiedSince); len(ims) > 0 {
			if seen != nil {
				*seen = string(ims)
			}
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			return
		}
		if inm := ctx.Request.Header.Peek(header.IfNoneMatch); len(inm) > 0 {
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			return
		}
		ctx.SetStatusCode(200)
		_, _ = ctx.WriteString("body")
	}
}

// TestHandler_RevalidateOrigin304_ClientConditionalServes304 pins the
// cache-tests `conditional-lm-stale` behavior (RFC 9111 §4.3.1): when a
// stale object is revalidated, the origin answers 304, and the client's
// own If-Modified-Since matches the freshened validators, the client
// receives 304 — not a full 200 replay of the stored response.
func TestHandler_RevalidateOrigin304_ClientConditionalServes304(t *testing.T) {
	t.Parallel()
	lm := "Mon, 01 Jan 2024 00:00:00 GMT"
	var seen string
	upstream := revalidate304Upstream(lm, `"v1"`, &seen)
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:       1 << 20,
		NumShards:      2,
		ReaperInterval: -1,
	})
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})

	rr := testCtx("GET", "http://example.com/rlm")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "body", respBody(rr))

	expireStoredObject(t, h, "/rlm")

	cr := testCtx("GET", "http://example.com/rlm")
	cr.Request.Header.Set(header.IfModifiedSince, lm)
	h.ServeRequest(cr)
	require.Equal(t, 304, respCode(cr),
		"a matching client If-Modified-Since must get 304 after successful revalidation")
	require.Equal(t, "REVALIDATED", respHeader(cr, header.XCache))
	require.Equal(t, 0, len(cr.Response.Body()))
	require.Equal(t, lm, seen, "the revalidation request must carry the stored validator")
}

// TestHandler_RevalidateOrigin304_ClientConditionalMismatchServes200 is
// the complement: a client conditional that does NOT match the freshened
// validators must still receive the full 200 response (RFC 9111 §4.3.1
// — the 200-for-client rule when the stored response does not satisfy
// the client's condition).
func TestHandler_RevalidateOrigin304_ClientConditionalMismatchServes200(t *testing.T) {
	t.Parallel()
	lm := "Mon, 01 Jan 2024 00:00:00 GMT"
	upstream := revalidate304Upstream(lm, `"v1"`, nil)
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:       1 << 20,
		NumShards:      2,
		ReaperInterval: -1,
	})
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})

	rr := testCtx("GET", "http://example.com/rlmm")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	require.Equal(t, "body", respBody(rr))

	expireStoredObject(t, h, "/rlmm")

	cr := testCtx("GET", "http://example.com/rlmm")
	cr.Request.Header.Set(header.IfNoneMatch, `"other"`)
	h.ServeRequest(cr)
	require.Equal(t, 200, respCode(cr),
		"a non-matching client If-None-Match must receive the full stored response")
	require.Equal(t, "REVALIDATED", respHeader(cr, header.XCache))
	require.Equal(t, "body", respBody(cr))
}

// TestHandler_HeadRevalidate_Origin200_RingChangeNoPeerPut pins the
// strong-mode half of issue #752: a node that stored the object while it
// owned the key (then lost it to a ring change) must not forward the
// empty-body HEAD-200 object to the new owner via the write-to-owner
// RPC. Without the guard, one HEAD against a changed origin would blank
// the object on the new owner too.
func TestHandler_HeadRevalidate_Origin200_RingChangeNoPeerPut(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:       1 << 20,
		NumShards:      2,
		ReaperInterval: -1,
	})
	var peerPutCalls atomic.Int32
	var peerPutBodies []string
	upstream := func(ctx *fasthttp.RequestCtx) {
		if len(ctx.Request.Header.Peek(header.IfNoneMatch)) > 0 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v2"`)
			ctx.SetStatusCode(fasthttp.StatusOK)
			if !ctx.IsHead() {
				_, _ = ctx.WriteString("changed-body")
			}
			return
		}
		origin200("original-body")(ctx)
	}
	// Ownership flips after the fill: this node owns the key when the
	// object is stored (so storeObject works), then loses it to a
	// simulated ring change before the revalidation.
	isLocal := atomic.Bool{}
	isLocal.Store(true)
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, isLocal.Load()
		},
		PeerPut: func(_ context.Context, _ api.PeerInfo, obj *api.Object) {
			peerPutCalls.Add(1)
			peerPutBodies = append(peerPutBodies, string(obj.Body))
		},
	})

	rr := testCtx("GET", "http://example.com/hd-owner")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	assert.Empty(t, peerPutBodies, "owner-local fill does not forward to itself")

	expireStoredObject(t, h, "/hd-owner")

	// Ring change: the key now belongs to another node.
	isLocal.Store(false)

	hr := testCtx("HEAD", "http://example.com/hd-owner")
	h.ServeRequest(hr)
	require.Equal(t, "MISS", respHeader(hr, header.XCache))
	assert.Equal(t, int32(0), peerPutCalls.Load(),
		"the HEAD-200 revalidation must not forward an empty-body object to the new owner (issue #752)")
}

// TestHandler_HeadSWR_BgRevalidate_RefreshesWithRealBody pins the
// third poison route of issue #752: a HEAD served as StaleHit inside a
// stale-while-revalidate window triggers a background revalidation
// whose origin fetch previously carried Method=HEAD, so the origin's
// empty-body 200 replaced the stored GET object. The background fetch
// now remaps HEAD→GET (remapHeadToGet), so the refresh carries the
// changed content — never an empty body.
func TestHandler_HeadSWR_BgRevalidate_RefreshesWithRealBody(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:       1 << 20,
		NumShards:      2,
		ReaperInterval: -1,
	})
	upstream := func(ctx *fasthttp.RequestCtx) {
		if len(ctx.Request.Header.Peek(header.IfNoneMatch)) > 0 {
			// Content changed: full 200. A conditional HEAD gets no
			// body (RFC 9110 §9.3.2); a conditional GET gets the new
			// body. The background revalidation must send GET.
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v2"`)
			ctx.SetStatusCode(fasthttp.StatusOK)
			if !ctx.IsHead() {
				_, _ = ctx.WriteString("changed-body")
			}
			return
		}
		ctx.Response.Header.Set(header.CacheControl, "max-age=1, stale-while-revalidate=600")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(fasthttp.StatusOK)
		_, _ = ctx.WriteString("original-body")
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})

	rr := testCtx("GET", "http://example.com/hd-swr")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
	require.Equal(t, "original-body", respBody(rr))

	key := BuildKeyFast([]byte("GET"), []byte("/hd-swr"), []byte("example.com"), []byte("/hd-swr"), false, nil)
	obj, _, err := h.store.Get(t.Context(), key)
	require.NoError(t, err)
	require.NotNil(t, obj)
	// Expire past max-age=1 but inside the swr=600 window.
	obj.StoredAt = obj.StoredAt.Add(-2 * time.Second)
	require.NoError(t, h.store.Put(t.Context(), key, obj))

	hr := testCtx("HEAD", "http://example.com/hd-swr")
	h.ServeRequest(hr)
	require.Equal(t, "STALE", respHeader(hr, header.XCache))

	// The background revalidation must land the changed content —
	// an empty body here is the exact poison of issue #752.
	require.Eventually(t, func() bool {
		o, _, err := h.store.Get(t.Context(), key)
		return err == nil && o != nil && string(o.Body) == "changed-body"
	}, 3*time.Second, 10*time.Millisecond,
		"HEAD-triggered SWR revalidation must refresh with the GET body, never store an empty one (issue #752)")

	gr := testCtx("GET", "http://example.com/hd-swr")
	h.ServeRequest(gr)
	require.Equal(t, "changed-body", respBody(gr))
}

// TestHandler_HeadShedRefill_StoresRealBody pins the shed-refill half
// of the background-fetch fix: a HEAD whose miss is shed (fetch slots
// full) schedules doShedRefill, whose origin fetch previously carried
// Method=HEAD and would have stored an empty body. The refill now
// remaps HEAD→GET (remapHeadToGet), so the store ends with the real
// body.
func TestHandler_HeadShedRefill_StoresRealBody(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:       1 << 20,
		NumShards:      2,
		ReaperInterval: -1,
	})
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(fasthttp.StatusOK)
		if !ctx.IsHead() {
			_, _ = ctx.WriteString("real-body")
		}
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})

	key := BuildKeyFast([]byte("GET"), []byte("/hd-shed"), []byte("example.com"), []byte("/hd-shed"), false, nil)
	ri := requestInfoFromCtx(testCtx("HEAD", "http://example.com/hd-shed"))
	h.triggerShedRefill(ri, key)

	require.Eventually(t, func() bool {
		o, _, err := h.store.Get(t.Context(), key)
		return err == nil && o != nil && string(o.Body) == "real-body"
	}, 3*time.Second, 10*time.Millisecond,
		"shed refill for a HEAD request must fetch and store the GET body, never an empty one (issue #752)")
}

func testHandlerStayinAlive(t *testing.T, upstream fasthttp.RequestHandler) *Handler {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 2,
	})
	return NewHandler(HandlerConfig{
		Upstream:    upstream,
		FastClient:  &testFastClient{handler: upstream},
		Store:       store,
		StayinAlive: true,
		PoolName:    "origin-main",
	})
}

// TestHandler_StayinAlive_StampsGraceOnFill pins the P1b stamping half
// (ADR-0051): objects filled on a stayin_alive route carry KeepGrace and
// the route's pool name, so the storage layer can gate time-based reaping
// on origin availability without knowing anything about routes. Objects
// on ordinary routes stay ungraced.
func TestHandler_StayinAlive_StampsGraceOnFill(t *testing.T) {
	t.Parallel()
	upstream := origin200(`{"ok":true}`)
	h := testHandlerStayinAlive(t, upstream)

	rr := testCtx("GET", "http://example.com/grace-fill")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr), "fill status")

	stored, _, err := h.store.Get(context.Background(), h.buildKey(rr))
	require.NoError(t, err, "store get")
	require.NotNil(t, stored, "object must be stored after fill")
	require.True(t, stored.KeepGrace, "stayin_alive fill must stamp KeepGrace")
	require.Equal(t, "origin-main", stored.Pool, "stayin_alive fill must stamp the pool name")

	// Control: an ordinary route's fill is ungraced.
	plain := testHandler(t, upstream)
	rr2 := testCtx("GET", "http://example.com/plain-fill")
	plain.ServeRequest(rr2)
	require.Equal(t, 200, respCode(rr2), "plain fill status")
	stored2, _, err := plain.store.Get(context.Background(), plain.buildKey(rr2))
	require.NoError(t, err, "store get plain")
	require.NotNil(t, stored2, "plain object must be stored")
	require.False(t, stored2.KeepGrace, "non-stayin_alive fill must not stamp KeepGrace")
}

// TestHandler_StayinAlive_RefreshFrom304RestampsGrace pins W1: a 304
// revalidation on a stayin_alive route must restamp KeepGrace/Pool from
// the route's current config — the refreshed object replaces the stored
// one, so inheriting a stale (or missing) flag would silently re-open the
// reaper hole mid-life.
func TestHandler_StayinAlive_RefreshFrom304RestampsGrace(t *testing.T) {
	t.Parallel()
	h := testHandlerStayinAlive(t, origin200("body"))

	now := time.Now()
	stale := &api.Object{
		Key:        testkey.Hash([]byte("304-grace")),
		StatusCode: 200,
		Header:     headerMap(header.ContentType, "text/plain"),
		Body:       []byte("stale body"),
		BodySize:   10,
		StoredAt:   now.Add(-2 * time.Minute),
		TTL:        time.Minute,
		ETag:       `"v1"`,
	}
	stale.Header.Set(header.ETag, `"v1"`)

	res := fetchResult{StatusCode: 304}
	res.Header = fromHeaderMap(headerMap(header.ETag, `"v1"`))

	refreshed := h.refreshFrom304(stale, res, requestInfoFromCtx(testCtx("GET", "http://example.com/x")), now)
	require.True(t, refreshed.KeepGrace, "304 refresh on a stayin_alive route must restamp KeepGrace")
	require.Equal(t, "origin-main", refreshed.Pool, "304 refresh must restamp the pool name")
}

func TestHandler_StayinAlive_ServesStaleon5xx(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		errorStatus int
		cachedBody  string
	}{
		{"503", 503, "healthy-body"},
		{"500", 500, "alive-body"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			upstream := func(ctx *fasthttp.RequestCtx) {
				calls++
				if calls == 1 {
					ctx.Response.Header.Set(header.CacheControl, "max-age=1")
					ctx.SetStatusCode(200)
					_, _ = ctx.Write([]byte(tc.cachedBody))
					return
				}
				ctx.SetStatusCode(tc.errorStatus)
			}

			h := testHandlerStayinAlive(t, upstream)

			rr1 := testCtx("GET", "http://example.com/sa")
			h.ServeRequest(rr1)
			if respCode(rr1) != 200 {
				t.Fatalf("populate: status = %d", respCode(rr1))
			}

			req2 := testCtx("GET", "http://example.com/sa")
			req2.Request.Header.Set(header.CacheControl, "no-cache")
			rr2 := req2
			h.ServeRequest(rr2)
			if respCode(rr2) != 200 {
				t.Fatalf("stayin-alive: status = %d, want 200 (stale served)", respCode(rr2))
			}
			if !strings.Contains(respBody(rr2), tc.cachedBody) {
				t.Fatalf("stayin-alive: body = %q, want cached body", respBody(rr2))
			}
		})
	}
}

// TestHandler_Revalidate_5xx_StaleFallbackGateConsistency verifies that the
// revalidate 5xx stale-fallback path uses the same gate as the miss path
// (staleFallbackAllowed). A stored response carrying no-cache or s-maxage
// must NOT be served stale on a 5xx — those directives require a successful
// revalidation. This is a regression test for the divergent inline gate that
// only checked must-revalidate/proxy-revalidate.
func TestHandler_Revalidate_5xx_StaleFallbackGateConsistency(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		cacheCtrl string
	}{
		{
			name:      "no-cache stored response",
			cacheCtrl: "no-cache", // respCC.NoCache triggers revalidate via evalNoCache
		},
		{
			name:      "s-maxage=0 stored response",
			cacheCtrl: "s-maxage=0", // SMaxAgeSet + stale triggers revalidate via evalStale
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			upstream := func(ctx *fasthttp.RequestCtx) {
				calls++
				if calls == 1 {
					ctx.Response.Header.Set(header.CacheControl, tc.cacheCtrl)
					ctx.Response.Header.Set(header.ETag, `"v1"`)
					ctx.SetStatusCode(200)
					_, _ = ctx.Write([]byte("fresh-body"))
					return
				}
				// Revalidation: upstream returns 5xx.
				ctx.SetStatusCode(503)
			}

			h := testHandler(t, upstream)

			// Seed cache.
			seed := testCtx("GET", "http://example.com/gate")
			h.ServeRequest(seed)
			if respCode(seed) != 200 {
				t.Fatalf("seed: status = %d", respCode(seed))
			}

			// Second request triggers revalidation; upstream returns 5xx.
			req := testCtx("GET", "http://example.com/gate")
			rr := req
			h.ServeRequest(rr)

			// staleFallbackAllowed returns false for no-cache / s-maxage,
			// so the 5xx must be forwarded to the client — not served stale.
			if respCode(rr) != 503 {
				t.Fatalf("revalidate 5xx: status = %d, want 503 (stale must NOT be served for %s)",
					respCode(rr), tc.cacheCtrl)
			}
			if respHeader(rr, header.XCache) != "MISS" {
				t.Fatalf("revalidate 5xx: X-Cache = %q, want MISS", respHeader(rr, header.XCache))
			}
			if strings.Contains(respBody(rr), "fresh-body") {
				t.Fatalf("revalidate 5xx: stale body served for %s, should be forwarded 5xx",
					tc.cacheCtrl)
			}
		})
	}
}

// TestHandler_Revalidate_5xx_NoSIEWindow verifies that an expired object
// without a stale-if-error window is still served stale on a 5xx response.
// The cache-tests conformance suite (stale-warning-stored, stale-close)
// expects stale serving on origin errors regardless of an explicit SIE
// window, matching the behaviour of Varnish and squid.
func TestHandler_Revalidate_5xx_NoSIEWindow(t *testing.T) {
	t.Parallel()
	calls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		calls++
		if calls == 1 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=1")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("fresh-body"))
			return
		}
		ctx.SetStatusCode(503)
	}

	h := testHandler(t, upstream)

	seed := testCtx("GET", "http://example.com/no-sie")
	h.ServeRequest(seed)
	require.Equal(t, 200, respCode(seed))

	// Wait for the object to expire (max-age=1, no stale-if-error).
	time.Sleep(1500 * time.Millisecond)

	// Second request triggers revalidation; upstream returns 5xx.
	// Without a stale-if-error window, stale is still served because
	// staleFallbackAllowed returns true (no must-revalidate etc.).
	rr := testCtx("GET", "http://example.com/no-sie")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	require.Equal(t, "STALE", respHeader(rr, header.XCache))
}

// TestHandler_Revalidate_5xx_MustRevalidateWithSIE verifies that an object
// with both must-revalidate and stale-if-error is NOT served stale on 5xx.
// must-revalidate requires a successful revalidation before serving stale
// (RFC 9111 §5.2.2.1), so the SIE window must not override it.
func TestHandler_Revalidate_5xx_MustRevalidateWithSIE(t *testing.T) {
	t.Parallel()
	calls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		calls++
		if calls == 1 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=1, must-revalidate, stale-if-error=600")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("fresh-body"))
			return
		}
		ctx.SetStatusCode(503)
	}

	h := testHandler(t, upstream)

	seed := testCtx("GET", "http://example.com/must-revalidate")
	h.ServeRequest(seed)
	require.Equal(t, 200, respCode(seed))

	time.Sleep(1500 * time.Millisecond)

	rr := testCtx("GET", "http://example.com/must-revalidate")
	h.ServeRequest(rr)
	require.Equal(t, 503, respCode(rr))
}

// TestHandler_Revalidate_ConnError_MustRevalidate verifies that a
// must-revalidate object is NOT served stale when the origin connection
// drops (res.Err path). The res.Err path uses the same staleFallbackAllowed
// gate as the 5xx path, so must-revalidate requires the error to be
// forwarded (RFC 9111 §5.2.2.1).
func TestHandler_Revalidate_ConnError_MustRevalidate(t *testing.T) {
	t.Parallel()
	calls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		calls++
		if calls == 1 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=1, must-revalidate")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("fresh-body"))
			return
		}
		// Simulate a connection drop: ErrAbortHandler is caught by doFetch
		// and converted to fetchResult{Err: ...}.
		panic(errAbortHandler)
	}

	h := testHandler(t, upstream)

	seed := testCtx("GET", "http://example.com/must-revalidate-err")
	h.ServeRequest(seed)
	require.Equal(t, 200, respCode(seed))

	time.Sleep(1500 * time.Millisecond)

	rr := testCtx("GET", "http://example.com/must-revalidate-err")
	h.ServeRequest(rr)
	require.Equal(t, 502, respCode(rr))
	require.Equal(t, "MISS", respHeader(rr, header.XCache))
}

// TestHandler_Revalidate_ConnError_NoDirective verifies that an object
// without blocking directives IS served stale when the origin connection
// drops (res.Err path), matching the 5xx path behaviour.
func TestHandler_Revalidate_ConnError_NoDirective(t *testing.T) {
	t.Parallel()
	calls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		calls++
		if calls == 1 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=1")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("fresh-body"))
			return
		}
		panic(errAbortHandler)
	}

	h := testHandler(t, upstream)

	seed := testCtx("GET", "http://example.com/no-dir-err")
	h.ServeRequest(seed)
	require.Equal(t, 200, respCode(seed))

	time.Sleep(1500 * time.Millisecond)

	rr := testCtx("GET", "http://example.com/no-dir-err")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	require.Equal(t, "STALE", respHeader(rr, header.XCache))
}

// TestHandler_StayinAlive_AgeNotInflatedByUpstreamLatency verifies that when
// the upstream is slow and returns 5xx, the stale object's Age header is
// computed from the request-start timestamp, not from a second time.Now()
// taken after the slow upstream returns. This is a regression test for the
// double time.Now() bug in fetchAndStoreStayinAlive and revalidate.
func TestHandler_StayinAlive_AgeNotInflatedByUpstreamLatency(t *testing.T) {
	t.Parallel()

	const upstreamDelay = 500 * time.Millisecond
	const staleAge = 700 * time.Millisecond
	calls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		calls++
		if calls == 1 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=1")
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("age-body"))
			return
		}
		time.Sleep(upstreamDelay)
		ctx.SetStatusCode(503)
	}

	h := testHandlerStayinAlive(t, upstream)
	url := "http://example.com/age-test"

	rr := testCtx("GET", url)
	h.ServeRequest(rr)

	key := BuildKey(requestInfoFromURL("GET", url), nil)
	obj, _, _ := h.store.Get(context.Background(), key)
	require.NotNil(t, obj)
	stale := obj.CloneForRefresh()
	stale.StoredAt = time.Now().Add(-staleAge)
	_ = h.store.Put(context.Background(), key, stale)

	reqStart := time.Now()
	req := testCtx("GET", url)
	req.Request.Header.Set(header.CacheControl, "no-cache")
	rr = req
	h.ServeRequest(rr)

	require.Equal(t, 200, respCode(rr))

	ageStr := respHeader(rr, header.Age)
	ageSecs, err := strconv.Atoi(ageStr)
	require.NoErrorf(t, err, "Age header = %q, not an integer", ageStr)

	expectedMin := int(reqStart.Sub(stale.StoredAt).Seconds())
	expectedMax := int(reqStart.Add(50 * time.Millisecond).Sub(stale.StoredAt).Seconds())

	if ageSecs < expectedMin || ageSecs > expectedMax {
		t.Fatalf("Age = %d (stored %v before request, upstream slept %v); "+
			"expected %d-%d — a second time.Now() would inflate it to %d",
			ageSecs, staleAge, upstreamDelay, expectedMin, expectedMax,
			int(reqStart.Add(upstreamDelay).Sub(stale.StoredAt).Seconds()))
	}
}

// TestHandler_StayinAlive_FetchAndStore_ServesStaleOn5xx exercises the
// fetchAndStoreStayinAlive path (miss → stale fallback) with a 5xx upstream
// response. Unlike the revalidate tests above, the second request does NOT
// send no-cache, so the dispatch is Miss (not Revalidate) and the request
// goes through handleCacheMiss → fetchAndStoreStayinAlive.
func TestHandler_StayinAlive_FetchAndStore_ServesStaleOn5xx(t *testing.T) {
	t.Parallel()
	calls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		calls++
		if calls == 1 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("fresh-body"))
			return
		}
		ctx.SetStatusCode(503)
	}

	h := testHandlerStayinAlive(t, upstream)
	url := "http://example.com/sa-miss-5xx"

	// Populate cache.
	rr1 := testCtx("GET", url)
	h.ServeRequest(rr1)
	require.Equal(t, 200, respCode(rr1))

	// Manually expire the stored object past TTL + SWR + SIE so Evaluate
	// returns Miss (not StaleHit or Revalidate).
	key := BuildKey(requestInfoFromURL("GET", url), nil)
	obj, _, _ := h.store.Get(context.Background(), key)
	require.NotNil(t, obj)
	stale := obj.CloneForRefresh()
	stale.StoredAt = time.Now().Add(-2 * time.Minute) // past max-age=60
	stale.StaleWhileRevalidate = 0                    // no SWR window
	stale.StaleIfError = 0                            // no SIE window
	require.NoError(t, h.store.Put(context.Background(), key, stale))

	// Second request without no-cache → Miss → fetchAndStoreStayinAlive.
	rr2 := testCtx("GET", url)
	h.ServeRequest(rr2)
	require.Equal(t, 200, respCode(rr2), "stale served on 5xx")
	require.Contains(t, respBody(rr2), "fresh-body")
}

// TestHandler_StayinAlive_FetchAndStore_ServesStaleOnErr exercises the
// fetchAndStoreStayinAlive path with a connection error (upstream aborts
// via errAbortHandler). This covers the res.Err != nil branch.
func TestHandler_StayinAlive_FetchAndStore_ServesStaleOnErr(t *testing.T) {
	t.Parallel()
	calls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		calls++
		if calls == 1 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("err-body"))
			return
		}
		panic(errAbortHandler)
	}

	h := testHandlerStayinAlive(t, upstream)
	url := "http://example.com/sa-miss-err"

	rr1 := testCtx("GET", url)
	h.ServeRequest(rr1)
	require.Equal(t, 200, respCode(rr1))

	key := BuildKey(requestInfoFromURL("GET", url), nil)
	obj, _, _ := h.store.Get(context.Background(), key)
	require.NotNil(t, obj)
	stale := obj.CloneForRefresh()
	stale.StoredAt = time.Now().Add(-2 * time.Minute)
	stale.StaleWhileRevalidate = 0
	stale.StaleIfError = 0
	require.NoError(t, h.store.Put(context.Background(), key, stale))

	rr2 := testCtx("GET", url)
	h.ServeRequest(rr2)
	require.Equal(t, 200, respCode(rr2), "stale served on upstream error")
	require.Contains(t, respBody(rr2), "err-body")
}

// TestHandler_StayinAlive_Revalidate_ServesStaleOnErr exercises the
// revalidate path with a connection error. The existing 5xx revalidate
// test covers res.StatusCode >= 500; this covers res.Err != nil.
// Requires an ETag on the stored response so evalNoCache returns
// Revalidate (without a validator, no-cache dispatches as Miss).
func TestHandler_StayinAlive_Revalidate_ServesStaleOnErr(t *testing.T) {
	t.Parallel()
	calls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		calls++
		if calls == 1 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=1")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("reval-err-body"))
			return
		}
		panic(errAbortHandler)
	}

	h := testHandlerStayinAlive(t, upstream)
	url := "http://example.com/sa-reval-err"

	rr1 := testCtx("GET", url)
	h.ServeRequest(rr1)
	require.Equal(t, 200, respCode(rr1))

	// no-cache + ETag forces the Revalidate dispatch → revalidate path.
	req2 := testCtx("GET", url)
	req2.Request.Header.Set(header.CacheControl, "no-cache")
	rr2 := req2
	h.ServeRequest(rr2)
	require.Equal(t, 200, respCode(rr2), "stale served on revalidation error")
	require.Contains(t, respBody(rr2), "reval-err-body")
}

// TestHandler_StayinAlive_Revalidate_ServesStaleOn5xx exercises the
// revalidate path's 5xx branch with stayinAlive. The existing
// ServesStaleon5xx test lacks an ETag, so it goes through
// fetchAndStoreStayinAlive (Miss dispatch), not revalidate. This test
// adds an ETag so no-cache triggers Revalidate dispatch.
func TestHandler_StayinAlive_Revalidate_ServesStaleOn5xx(t *testing.T) {
	t.Parallel()
	calls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		calls++
		if calls == 1 {
			ctx.Response.Header.Set(header.CacheControl, "max-age=1")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("reval-5xx-body"))
			return
		}
		ctx.SetStatusCode(503)
	}

	h := testHandlerStayinAlive(t, upstream)
	url := "http://example.com/sa-reval-5xx"

	rr1 := testCtx("GET", url)
	h.ServeRequest(rr1)
	require.Equal(t, 200, respCode(rr1))

	req2 := testCtx("GET", url)
	req2.Request.Header.Set(header.CacheControl, "no-cache")
	rr2 := req2
	h.ServeRequest(rr2)
	require.Equal(t, 200, respCode(rr2), "stale served on revalidation 5xx")
	require.Contains(t, respBody(rr2), "reval-5xx-body")
}

// TestMaxVariants_CapIsEnforced verifies that once MaxVariants distinct
// Vary variants are stored for a primary key, subsequent variants are
// silently dropped and VaryCapHits is incremented.
func TestMaxVariants_CapIsEnforced(t *testing.T) {
	t.Parallel()
	hitCount := 0

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte("body"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:    orig,
		FastClient:  &testFastClient{handler: orig},
		Store:       store,
		Logger:      slog.Default(),
		VaryCapHits: counterFunc(func() { hitCount++ }),
	})

	// Fill exactly MaxVariants distinct variants.
	for i := range DefaultMaxVariants {
		req := testCtx("GET", "http://example.com/vary")
		req.Request.Header.Set("X-Test-Variant", strconv.Itoa(i))
		rr := req
		h.ServeRequest(rr)
	}
	require.Equal(t, 0, hitCount)

	// One more should trip the cap.
	req := testCtx("GET", "http://example.com/vary")
	req.Request.Header.Set("X-Test-Variant", "overflow")
	rr := req
	h.ServeRequest(rr)
	require.Equal(t, 1, hitCount)
}

// TestVaryCapWarnLogAttribution pins the structured attribution on the
// vary-cap warn record: operators triaging "vary cap exceeded" logs
// need to know which pool and route the cap hit belongs to. The
// upstream_pool value must match the metrics label conventions — the
// configured pool name, or "_default" for pool-less routes — so log
// records stay joinable with bouine_requests_total.
func TestVaryCapWarnLogAttribution(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte("body"))
	}

	fillAndOverflow := func(h *Handler) {
		for i := range h.maxVariants {
			req := testCtx("GET", "http://example.com/vary")
			req.Request.Header.Set("X-Test-Variant", strconv.Itoa(i))
			h.ServeRequest(req)
		}
		req := testCtx("GET", "http://example.com/vary")
		req.Request.Header.Set("X-Test-Variant", "overflow")
		h.ServeRequest(req)
	}

	t.Run("named pool and route", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		h := NewHandler(HandlerConfig{
			Upstream:    orig,
			FastClient:  &testFastClient{handler: orig},
			Store:       storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20}),
			Logger:      slog.New(slog.NewTextHandler(&buf, nil)),
			MaxVariants: 2,
			PoolName:    "app",
			RouteName:   "api",
		})
		fillAndOverflow(h)
		logs := buf.String()
		require.Contains(t, logs, "vary cap exceeded, skipping variant storage")
		assert.Contains(t, logs, "upstream_pool=app")
		assert.Contains(t, logs, "route=api")
	})

	t.Run("pool-less route falls back to _default", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		h := NewHandler(HandlerConfig{
			Upstream:    orig,
			FastClient:  &testFastClient{handler: orig},
			Store:       storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20}),
			Logger:      slog.New(slog.NewTextHandler(&buf, nil)),
			MaxVariants: 2,
		})
		fillAndOverflow(h)
		logs := buf.String()
		require.Contains(t, logs, "vary cap exceeded, skipping variant storage")
		assert.Contains(t, logs, "upstream_pool=_default")
	})
}

func TestMaxVariants_CustomCapPerRoute(t *testing.T) {
	t.Parallel()
	hitCount := 0

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte("body"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:    orig,
		FastClient:  &testFastClient{handler: orig},
		Store:       store,
		Logger:      slog.Default(),
		MaxVariants: 4,
		VaryCapHits: counterFunc(func() { hitCount++ }),
	})

	for i := range 4 {
		req := testCtx("GET", "http://example.com/vary")
		req.Request.Header.Set("X-Test-Variant", strconv.Itoa(i))
		h.ServeRequest(req)
	}
	require.Equal(t, 0, hitCount)

	req := testCtx("GET", "http://example.com/vary")
	req.Request.Header.Set("X-Test-Variant", "overflow")
	h.ServeRequest(req)
	require.Equal(t, 1, hitCount)
}

type counterFunc func()

func (f counterFunc) Inc() { f() }

func TestMaxVariants_OverwriteDoesNotDoubleCount(t *testing.T) {
	t.Parallel()
	hitCount := 0

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte("body"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:    orig,
		FastClient:  &testFastClient{handler: orig},
		Store:       store,
		Logger:      slog.Default(),
		VaryCapHits: counterFunc(func() { hitCount++ }),
	})

	for range 100 {
		req := testCtx("GET", "http://example.com/vary")
		req.Request.Header.Set("X-Test-Variant", "same")
		rr := req
		h.ServeRequest(rr)
	}
	require.Equal(t, 0, hitCount)
}

func TestMaxVariants_CapRecoversAfterEviction(t *testing.T) {
	t.Parallel()
	hitCount := 0

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte("body"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 2 << 10})
	h := NewHandler(HandlerConfig{
		Upstream:    orig,
		FastClient:  &testFastClient{handler: orig},
		Store:       store,
		Logger:      slog.Default(),
		VaryCapHits: counterFunc(func() { hitCount++ }),
	})

	for i := range DefaultMaxVariants + 10 {
		req := testCtx("GET", "http://example.com/vary")
		req.Request.Header.Set("X-Test-Variant", strconv.Itoa(i))
		rr := req
		h.ServeRequest(rr)
	}
	if hitCount > 0 {
		t.Fatalf("expected 0 cap hits after eviction reconcile, got %d", hitCount)
	}
}

func TestMaxVariants_PrimaryKeyEvictionResetsSet(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte("body"))
	}

	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:       4 << 20,
		ReaperInterval: -1,
	})
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	req1 := testCtx("GET", "http://example.com/vary")
	req1.Request.Header.Set("X-Test-Variant", "a")
	h.ServeRequest(req1)

	primaryKey := h.buildKey(req1)
	storeKey := VariantKey(primaryKey, "X-Test-Variant", headerFromCtx(req1), nil)

	h.variantMu.Lock()
	set := h.variantSets[primaryKey]
	if set == nil || len(set) != 1 {
		h.variantMu.Unlock()
		t.Fatalf("expected 1 variant in set, got %v", set)
	}
	if _, ok := set[storeKey]; !ok {
		h.variantMu.Unlock()
		t.Fatalf("expected storeKey in set")
	}
	h.variantMu.Unlock()

	// Simulate silent SIEVE eviction: the primary key and its variant
	// are removed from the store without notifying variantSets (unlike
	// the explicit Delete path in invalidateAndProxy).
	_ = store.Delete(context.Background(), primaryKey)
	_ = store.Delete(context.Background(), storeKey)

	pkObj, _, _ := store.Get(context.Background(), primaryKey)
	require.Nil(t, pkObj)

	// Request a new variant. The handler should detect the evicted
	// primary key and reset the stale variant set.
	req2 := testCtx("GET", "http://example.com/vary")
	req2.Request.Header.Set("X-Test-Variant", "b")
	h.ServeRequest(req2)

	newStoreKey := VariantKey(primaryKey, "X-Test-Variant", headerFromCtx(req2), nil)

	h.variantMu.Lock()
	set = h.variantSets[primaryKey]
	if set == nil {
		h.variantMu.Unlock()
		t.Fatal("expected variant set to exist after re-store")
	}
	if len(set) != 1 {
		h.variantMu.Unlock()
		t.Fatalf("expected 1 variant after reset, got %d (stale entries not cleaned up)", len(set))
	}
	if _, ok := set[newStoreKey]; !ok {
		h.variantMu.Unlock()
		t.Fatalf("expected new storeKey in set after reset")
	}
	h.variantMu.Unlock()
}

// TestHandler_VaryFill_ResolverMetadataOnly is the acceptance test for
// ADR-0068 (issue #824): a Vary fill stores the variant with its body
// and a metadata-only Vary resolver at the primary key — no second body
// copy. 200 pages still fill 400 hot entries (variant + resolver each),
// but at ~1x the per-page hot bytes of an identical no-Vary origin: the
// resolver accounts only headers and struct overhead. The fill here
// streams through streamMiss (fetchAndStore's leader path), the site
// that previously stored the resolver as a full body clone AND left
// its VaryKey set — the blank VaryKey below pins that drift fixed.
// The store's per-Put body ownership stays pinned separately
// (TestHotStore_Put_VaryResolverBodyDuplicated).
func TestHandler_VaryFill_ResolverMetadataOnly(t *testing.T) {
	t.Parallel()

	const pages = 200
	const bodyLen = 4096
	fill := func(vary bool) (*Handler, api.Stats) {
		upstream := func(ctx *fasthttp.RequestCtx) {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			if vary {
				ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
			}
			_, _ = ctx.WriteString(strings.Repeat("x", bodyLen))
		}
		store := storage.NewHotStore(storage.HotConfig{
			MaxBytes:       512 << 20,
			NumShards:      4,
			ReaperInterval: -1,
		})
		h := NewHandler(HandlerConfig{
			Upstream:   upstream,
			FastClient: &testFastClient{handler: upstream},
			Store:      store,
			Logger:     slog.Default(),
		})
		for i := range pages {
			rr := testCtx("GET", "http://example.com/page-"+strconv.Itoa(i))
			rr.Request.Header.Set("X-Test-Variant", "a")
			h.ServeRequest(rr)
		}
		return h, h.store.Stats()
	}

	varyH, varyStats := fill(true)
	_, plainStats := fill(false)

	require.Equal(t, int64(2*pages), varyStats.HotEntries,
		"each Vary page fills a variant entry plus a primary-key resolver entry")
	require.Equal(t, int64(pages), plainStats.HotEntries)

	varyPerPage := float64(varyStats.HotBytes) / float64(pages)
	plainPerPage := float64(plainStats.HotBytes) / float64(pages)
	require.InDelta(t, 1.1, varyPerPage/plainPerPage, 0.1,
		"per-page hot bytes: vary=%.0f plain=%.0f — the resolver must hold only metadata, not a body copy",
		varyPerPage, plainPerPage)

	req0 := testCtx("GET", "http://example.com/page-0")
	req0.Request.Header.Set("X-Test-Variant", "a")
	primaryKey := varyH.buildKey(req0)
	variantKey := VariantKey(primaryKey, "X-Test-Variant", headerFromCtx(req0), nil)
	pkObj, _, err := varyH.store.Get(t.Context(), primaryKey)
	require.NoError(t, err)
	vObj, _, err := varyH.store.Get(t.Context(), variantKey)
	require.NoError(t, err)
	require.Empty(t, pkObj.Body, "the resolver stores no body bytes")
	require.Zero(t, pkObj.BodySize)
	require.Equal(t, "", pkObj.VaryKey,
		"the resolver's VaryKey must be blank by protocol, including on the streaming fill path")
	require.Equal(t, variantKey, pkObj.PairedKey, "the resolver points at the variant it mirrors")
	require.Len(t, vObj.Body, bodyLen, "the variant keeps the full body")
	t.Logf("200 vary pages: %d hot entries, %.0f bytes/page; 200 plain pages: %d entries, %.0f bytes/page (body %d); resolver metadata overhead: %.0f bytes",
		varyStats.HotEntries, varyPerPage, plainStats.HotEntries, plainPerPage, bodyLen, varyPerPage-plainPerPage)
}

// TestHandler_PurgeDeletesVariants pins RFC 9111 §4.2.4: purging a primary
// key MUST invalidate every Vary variant stored under composite keys.
// Before the fix, Purge deleted only the primary key and left all variant
// entries live in the store, so subsequent requests for different variants
// were served stale hits.
func TestHandler_PurgeDeletesVariants(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte(string(ctx.Request.Header.Peek("X-Test-Variant"))))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	// Populate two distinct variants under composite keys.
	reqA := testCtx("GET", "http://example.com/vary")
	reqA.Request.Header.Set("X-Test-Variant", "a")
	h.ServeRequest(reqA)

	reqB := testCtx("GET", "http://example.com/vary")
	reqB.Request.Header.Set("X-Test-Variant", "b")
	h.ServeRequest(reqB)

	primaryKey := h.buildKey(reqA)
	keyA := VariantKey(primaryKey, "X-Test-Variant", headerFromCtx(reqA), nil)
	keyB := VariantKey(primaryKey, "X-Test-Variant", headerFromCtx(reqB), nil)
	require.NotEqual(t, primaryKey, keyA)
	require.NotEqual(t, primaryKey, keyB)

	// Sanity: both variants and the primary are live in the store.
	objA, _, _ := store.Get(context.Background(), keyA)
	require.NotNil(t, objA)
	objB, _, _ := store.Get(context.Background(), keyB)
	require.NotNil(t, objB)
	objPK, _, _ := store.Get(context.Background(), primaryKey)
	require.NotNil(t, objPK)

	// Purge the primary key — must delete the primary AND every variant.
	owned, err := h.Purge(context.Background(), primaryKey)
	require.NoError(t, err)
	require.True(t, owned, "handler should own the key it cached")

	// All three keys must be gone from the store.
	if obj, _, _ := store.Get(context.Background(), primaryKey); obj != nil {
		t.Fatal("primary key still in store after Purge")
	}
	if obj, _, _ := store.Get(context.Background(), keyA); obj != nil {
		t.Fatal("variant A still in store after Purge")
	}
	if obj, _, _ := store.Get(context.Background(), keyB); obj != nil {
		t.Fatal("variant B still in store after Purge")
	}

	// variantSets entry for the primary key must be cleared.
	h.variantMu.Lock()
	set := h.variantSets[primaryKey]
	h.variantMu.Unlock()
	if len(set) != 0 {
		t.Fatalf("expected variantSets[primary] cleared, got %d entries", len(set))
	}

	// Subsequent requests must miss and re-fetch from origin (no stale hits).
	rrA := testCtx("GET", "http://example.com/vary")
	rrA.Request.Header.Set("X-Test-Variant", "a")
	h.ServeRequest(rrA)
	require.Equal(t, "MISS", respHeader(rrA, header.XCache))
	require.Equal(t, "a", respBody(rrA))
}

// TestHandler_PurgeNoVariants verifies Purge works when the primary key has
// no Vary variants (the common case): it deletes the primary and clears a
// possibly-empty variantSets entry.
func TestHandler_PurgeNoVariants(t *testing.T) {
	t.Parallel()

	orig := origin200("body")
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	req := testCtx("GET", "http://example.com/plain")
	h.ServeRequest(req)

	key := h.buildKey(req)
	obj, _, _ := store.Get(context.Background(), key)
	require.NotNil(t, obj)

	owned, err := h.Purge(context.Background(), key)
	require.NoError(t, err)
	require.True(t, owned, "handler should own the key it cached")
	if obj, _, _ := store.Get(context.Background(), key); obj != nil {
		t.Fatal("key still in store after Purge")
	}
}

// TestHandler_PurgeUnknownKey verifies Purge is a no-op (no error, no panic)
// for a primary key that was never stored.
func TestHandler_PurgeUnknownKey(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	h := NewHandler(HandlerConfig{
		Upstream: origin200("body"),
		Store:    store,
		Logger:   slog.Default(),
	})
	owned, err := h.Purge(context.Background(), testkey.Key(42))
	require.NoError(t, err)
	require.False(t, owned, "handler should not own an unknown key")
}

// TestHandler_PurgeVariantsUnregistersRefresh confirms that Purge also
// unregisters purged keys from the refresh registry so background
// revalidation does not resurrect purged objects.
func TestHandler_PurgeVariantsUnregistersRefresh(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte(string(ctx.Request.Header.Peek("X-Test-Variant"))))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:            orig,
		FastClient:          &testFastClient{handler: orig},
		Store:               store,
		Logger:              slog.Default(),
		RefreshBeforeExpiry: true,
		RefreshMinHits:      0,
	})

	reqA := testCtx("GET", "http://example.com/vary")
	reqA.Request.Header.Set("X-Test-Variant", "a")
	h.ServeRequest(reqA)

	primaryKey := h.buildKey(reqA)
	keyA := VariantKey(primaryKey, "X-Test-Variant", headerFromCtx(reqA), nil)

	// ADR-0068: the primary-key Vary resolver is metadata-only and never
	// registers for proactive refresh — a background refresh of the
	// primary key would re-store a full body there. Only the variant
	// registers.
	require.Nil(t, h.refreshRegistry.Lookup(primaryKey))
	require.NotNil(t, h.refreshRegistry.Lookup(keyA))

	owned, err := h.Purge(context.Background(), primaryKey)
	require.NoError(t, err)
	require.True(t, owned, "handler should own the key it cached")

	// After purge, neither key should be in the refresh registry.
	require.Nil(t, h.refreshRegistry.Lookup(primaryKey))
	require.Nil(t, h.refreshRegistry.Lookup(keyA))
}

// TestHandler_PurgeNonOwningHandlerSkipsStoreDelete verifies that after one
// handler purges a key, a second handler sharing the store does NOT call
// store.Delete (which would write a spurious warm-tier tombstone). This is
// the unit-level guarantee that purgeKey relies on: it stops after the
// first owning handler, and subsequent handlers see the key gone and
// return owned=false without any store mutation.
func TestHandler_PurgeNonOwningHandlerSkipsStoreDelete(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})

	// Handler A caches a key; handler B shares the store but never
	// caches anything.
	orig := origin200("body")
	hA := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})
	hB := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	req := testCtx("GET", "http://example.com/owned-by-a")
	hA.ServeRequest(req)
	key := hA.buildKey(req)

	// Confirm the key is in the store.
	obj, _, _ := store.Get(context.Background(), key)
	require.NotNil(t, obj)

	// Purge through handler A (owning). Must return owned=true
	// and delete the key.
	owned, err := hA.Purge(context.Background(), key)
	require.NoError(t, err)
	require.True(t, owned, "handler A should own the key it cached")

	obj, _, _ = store.Get(context.Background(), key)
	require.Nil(t, obj, "key must be gone after owning Purge")

	// Purge through handler B (non-owning, key already gone). Must
	// return owned=false and must NOT error — the key is already
	// deleted, so there is nothing for handler B to do.
	owned, err = hB.Purge(context.Background(), key)
	require.NoError(t, err)
	require.False(t, owned, "handler B should not own an already-purged key")
}

func TestHandler_EventualNoPeerFetch(t *testing.T) {
	t.Parallel()
	// In eventual mode, ownerFn and peerFetch are nil. A miss goes
	// straight to origin without attempting peer fetch.
	originCalls := 0
	upstream := func(ctx *fasthttp.RequestCtx) {
		originCalls++
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("eventual-body"))
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
		// ownerFn and peerFetch are nil (default zero-value) —
		// simulates eventual mode where no peer fetch occurs.
	})

	rr := testCtx("GET", "http://example.com/e")
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	require.Equal(t, 1, originCalls)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))

	// Second request should be a HIT — served from local cache.
	rr2 := testCtx("GET", "http://example.com/e")
	h.ServeRequest(rr2)
	require.Equal(t, "HIT", respHeader(rr2, header.XCache))
}
func TestHandler_BanByPathRegex(t *testing.T) {
	t.Parallel()
	var originCalls atomic.Int64
	upstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("cached-body"))
	}
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 2,
	})
	h := NewHandler(HandlerConfig{Upstream: upstream, FastClient: &testFastClient{handler: upstream}, Store: store})

	// Warm the cache.
	rr := testCtx("GET", "http://example.com/ban-me")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))

	// Second request — HIT.
	rr2 := testCtx("GET", "http://example.com/ban-me")
	h.ServeRequest(rr2)
	require.Equal(t, "HIT", respHeader(rr2, header.XCache))

	// Ban by path regex.
	count, err := store.Ban(context.Background(), api.BanExpr{
		PathRegex: "^/ban-me",
	})
	require.NoError(t, err, "ban failed")
	require.Equal(t, 1, count)

	// After ban — should be MISS (re-fetch from origin).
	rr3 := testCtx("GET", "http://example.com/ban-me")
	h.ServeRequest(rr3)
	require.Equal(t, "MISS", respHeader(rr3, header.XCache))
}

func TestHandler_BanByHostRegex(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("cached-body"))
	}
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 2,
	})
	h := NewHandler(HandlerConfig{Upstream: upstream, FastClient: &testFastClient{handler: upstream}, Store: store})

	// Warm the cache.
	rr := testCtx("GET", "http://example.com/foo")
	h.ServeRequest(rr)
	require.Equal(t, "MISS", respHeader(rr, header.XCache))

	// Ban by host regex.
	count, err := store.Ban(context.Background(), api.BanExpr{
		HostRegex: "example.com",
	})
	require.NoError(t, err, "ban failed")
	require.Equal(t, 1, count)

	// After ban — should be MISS.
	rr2 := testCtx("GET", "http://example.com/foo")
	h.ServeRequest(rr2)
	require.Equal(t, "MISS", respHeader(rr2, header.XCache))
}

func TestHandler_ServeObjectStripsInternalHeaders(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("cached-body"))
	}
	h := testHandler(t, upstream)

	// Warm and serve from cache.
	rr := testCtx("GET", "http://example.com/foo")
	h.ServeRequest(rr)

	// Internal headers must not leak to the client.
	v := respHeader(rr, header.XBouinePath)
	require.Equal(t, "", v)
	v = respHeader(rr, header.XBouineHost)
	require.Equal(t, "", v)
}
func TestReleaseRecorder_DiscardsOversizedBuffer(t *testing.T) {
	t.Skip("responseRecorder removed in fasthttp migration")
}

func TestHandler_FetchSemaphoreBoundsConcurrentFetches(t *testing.T) {
	t.Parallel()
	const maxConc = 2
	var inFlight, maxInFlight atomic.Int32
	upstream := func(ctx *fasthttp.RequestCtx) {
		cur := inFlight.Add(1)
		for {
			old := maxInFlight.Load()
			if cur <= old || maxInFlight.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		inFlight.Add(-1)
		ctx.Response.Header.Set("Cache-Control", "max-age=0")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:            upstream,
		FastClient:          &testFastClient{handler: upstream},
		Store:               store,
		MaxFetchConcurrency: maxConc,
	})

	var wg sync.WaitGroup
	for i := 0; i < maxConc*3; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			url := "http://example.com/sem-test-" + strconv.Itoa(i)
			rr := testCtx("GET", url)
			h.ServeRequest(rr)
		}(i)
	}
	wg.Wait()

	if got := maxInFlight.Load(); got > int32(maxConc) {
		t.Fatalf("max concurrent origin fetches = %d, want <= %d", got, maxConc)
	}
}

// testRefreshHandler creates a Handler with refresh-before-expiry enabled
// and the given min-hits threshold. The upstream returns 304 for
// conditional requests (If-None-Match), so background refreshes succeed
// without generating full 200 responses.
func testRefreshHandler(t *testing.T, minHits int) *Handler {
	return testRefreshHandlerWithPersist(t, minHits, 0)
}

// testRefreshHandlerWithPersist creates a Handler with refresh-before-expiry
// enabled, the given min-hits threshold and persist cycles.
func testRefreshHandlerWithPersist(t *testing.T, minHits, persistCycles int) *Handler {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 2,
	})
	upstream := func(ctx *fasthttp.RequestCtx) {
		if etag := string(ctx.Request.Header.Peek("If-None-Match")); etag == `"v1"` {
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			return
		}
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:             upstream,
		FastClient:           &testFastClient{handler: upstream},
		Store:                store,
		Logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		DefaultTTL:           60 * time.Second,
		RefreshBeforeExpiry:  true,
		RefreshMargin:        6 * time.Second,
		RefreshTimeout:       5 * time.Second,
		RefreshConcurrency:   4,
		RefreshMinHits:       minHits,
		RefreshPersistCycles: persistCycles,
		RouteName:            "test",
	})
	return h
}

func TestRefreshMinHits_UnpopularObjectNotRescheduled(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 2)
	defer h.Close(context.Background())

	// Store an object via foreground path (isRefresh=false → always
	// schedules regardless of min-hits).
	req := testCtx("GET", "http://example.com/page")
	h.ServeRequest(req)

	// The initial store scheduled 1 entry. Stop the scheduler to clear
	// it, then create a fresh one so we can detect whether the refresh
	// re-schedules.
	h.scheduler.Stop()
	h.scheduler = NewRefreshScheduler(h.triggerBgRefresh, h.lookupForRefresh)
	h.scheduler.Start()

	ctx := context.Background()
	key := h.buildKey(testCtx("GET", "http://example.com/page"))
	obj, _, err := h.store.Get(ctx, key)
	if err != nil || obj == nil {
		t.Fatalf("store.Get: obj=%v err=%v", obj, err)
	}
	// After the test's Get, obj.Hits=0 (fast path: visited=true on
	// insert #484 skips the slow-path Hits increment). The per-window
	// WindowHits counter is 1. With minHits=2, the gate should block
	// re-scheduling (staleHits=0 passed below).
	require.GreaterOrEqual(t, h.store.WindowHits(key), int64(1))
	h.doBackgroundRefresh(ctx, key, obj, 0)

	// After refresh with Hits=1 < minHits=2, the object should NOT be
	// re-scheduled. The scheduler should still be empty.
	scheduled := h.scheduler.Len()
	require.Equal(t, 0, scheduled)
}

func TestRefreshMinHits_PopularObjectRescheduled(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	defer h.Close(context.Background())

	// Store (MISS) then access (HIT). With visited=true on insert
	// (#484), the fast path skips the Object.Hits increment, so
	// obj.Hits=0. The per-window WindowHits counter is incremented
	// on both fast and slow paths and is what the refresh gate uses.
	url := "http://example.com/popular"
	rr := testCtx("GET", url)
	h.ServeRequest(rr)
	rr = testCtx("GET", url)
	h.ServeRequest(rr)

	// Clear the initial scheduler entry to detect re-scheduling.
	h.scheduler.Stop()
	h.scheduler = NewRefreshScheduler(h.triggerBgRefresh, h.lookupForRefresh)
	h.scheduler.Start()

	key := h.buildKey(testCtx("GET", url))
	obj, _, err := h.store.Get(context.Background(), key)
	if err != nil || obj == nil {
		t.Fatalf("store.Get: obj=%v err=%v", obj, err)
	}
	if h.store.WindowHits(key) < 1 {
		t.Fatalf("expected >= 1 windowHits, got %d", h.store.WindowHits(key))
	}

	// Simulate a background refresh. Since the object was accessed
	// (windowHits >= refreshMinHits), it should be re-scheduled.
	staleHits := h.store.WindowHits(key)
	h.doBackgroundRefresh(context.Background(), key, obj, staleHits)

	scheduled := h.scheduler.Len()
	require.Equal(t, 1, scheduled)
}

func TestRefreshMinHits_InitialStoreAlwaysSchedules(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 10) // high threshold
	defer h.Close(context.Background())

	// A foreground store (isRefresh=false) must schedule even though
	// Hits == 0 < refreshMinHits (10). Every object gets one chance.
	rr := testCtx("GET", "http://example.com/first-chance")
	h.ServeRequest(rr)

	scheduled := h.scheduler.Len()
	require.Equal(t, 1, scheduled)
}

func TestRefresh_HitCountResetOn200Refresh(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 2,
	})
	// Upstream always returns 200 (never 304), so the 200 refresh
	// path is exercised.
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:            upstream,
		FastClient:          &testFastClient{handler: upstream},
		Store:               store,
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
		DefaultTTL:          60 * time.Second,
		RefreshBeforeExpiry: true,
		RefreshMargin:       6 * time.Second,
		RefreshTimeout:      5 * time.Second,
		RefreshConcurrency:  4,
		RefreshMinHits:      0,
		RouteName:           "test",
	})
	defer h.Close(context.Background())

	// Store (MISS) then access (HIT). With visited=true on insert
	// (#484), the fast path skips Object.Hits, so obj.Hits=0. The
	// per-window WindowHits counter is 1 and is what the refresh
	// gate uses.
	url := "http://example.com/hits"
	rr := testCtx("GET", url)
	h.ServeRequest(rr)
	rr = testCtx("GET", url)
	h.ServeRequest(rr)

	key := h.buildKey(testCtx("GET", url))
	obj, _, err := h.store.Get(context.Background(), key)
	if err != nil || obj == nil {
		t.Fatalf("store.Get: obj=%v err=%v", obj, err)
	}
	if h.store.WindowHits(key) < 1 {
		t.Fatalf("expected >= 1 windowHit before refresh, got %d", h.store.WindowHits(key))
	}

	// doBackgroundRefresh triggers a 200 (upstream never returns 304).
	// The refreshed object should have Hits reset to 0 (SIEVE signal).
	// windowHits from the previous window is used for the popularity gate.
	h.doBackgroundRefresh(context.Background(), key, obj, 0)

	// Verify the stored object has Hits reset (may be 1 from SIEVE slow path
	// on the test's store.Get, but should not carry over the previous window's count).
	refreshed, _, err := h.store.Get(context.Background(), key)
	if err != nil || refreshed == nil {
		t.Fatalf("store.Get after refresh: obj=%v err=%v", refreshed, err)
	}
	if refreshed.Hits > 1 {
		t.Fatalf("hit count not reset after 200 refresh: got %d, want <= 1", refreshed.Hits)
	}
}

func TestRefreshPersistCycles_UnpopularObjectPersistsThenExpires(t *testing.T) {
	t.Parallel()
	h := testRefreshHandlerWithPersist(t, 2, 3)
	defer h.Close(context.Background())

	url := "http://example.com/persist"
	rr := testCtx("GET", url)
	h.ServeRequest(rr)

	// Clear initial scheduler entry.
	h.scheduler.Stop()
	h.scheduler = NewRefreshScheduler(h.triggerBgRefresh, h.lookupForRefresh)
	h.scheduler.Start()

	key := h.buildKey(testCtx("GET", url))
	obj, _, err := h.store.Get(context.Background(), key)
	if err != nil || obj == nil {
		t.Fatalf("store.Get: obj=%v err=%v", obj, err)
	}
	// After Get, obj.Hits=0 (fast path: visited=true on insert #484).
	// With minHits=2, the gate would block. But persist=3 should keep
	// it alive for 3 more cycles. We pass staleHits=0 to each
	// doBackgroundRefresh — the 304 path resets Hits to 0 and the gate
	// checks staleHits (0 < minHits=2).

	// Refresh 1: Hits=1 < minHits=2, persist=3 → decrement to 2, re-schedule.
	h.doBackgroundRefresh(context.Background(), key, obj, 0)
	scheduled := h.scheduler.Len()
	require.Equal(t, 1, scheduled)

	// Clear scheduler to detect next re-schedule.
	h.scheduler.Stop()
	h.scheduler = NewRefreshScheduler(h.triggerBgRefresh, h.lookupForRefresh)
	h.scheduler.Start()

	// Refresh 2: persist=2 → decrement to 1, re-schedule.
	h.doBackgroundRefresh(context.Background(), key, obj, 0)
	scheduled = h.scheduler.Len()
	require.Equal(t, 1, scheduled)

	h.scheduler.Stop()
	h.scheduler = NewRefreshScheduler(h.triggerBgRefresh, h.lookupForRefresh)
	h.scheduler.Start()

	// Refresh 3: persist=1 → decrement to 0, re-schedule.
	h.doBackgroundRefresh(context.Background(), key, obj, 0)
	scheduled = h.scheduler.Len()
	require.Equal(t, 1, scheduled)

	h.scheduler.Stop()
	h.scheduler = NewRefreshScheduler(h.triggerBgRefresh, h.lookupForRefresh)
	h.scheduler.Start()

	// Refresh 4: persist=0 → gate blocks, no re-schedule.
	h.doBackgroundRefresh(context.Background(), key, obj, 0)
	scheduled = h.scheduler.Len()
	require.Equal(t, 0, scheduled)
}

func TestRefreshPersistCycles_PopularRefreshResetsCounter(t *testing.T) {
	t.Parallel()
	// Use minHits=2, persist=2 so we can have an unpopular phase (Hits=1)
	// and then a popular phase (Hits=2 after a client HIT).
	h := testRefreshHandlerWithPersist(t, 2, 2)
	defer h.Close(context.Background())

	url := "http://example.com/reset"
	// MISS → stores with visited=true (#484). Registered with persist=2.
	// Object.Hits stays 0 (fast path); WindowHits=1 after the test's Get.
	rr := testCtx("GET", url)
	h.ServeRequest(rr)

	// Clear scheduler.
	h.scheduler.Stop()
	h.scheduler = NewRefreshScheduler(h.triggerBgRefresh, h.lookupForRefresh)
	h.scheduler.Start()

	key := h.buildKey(testCtx("GET", url))
	obj, _, err := h.store.Get(context.Background(), key)
	if err != nil || obj == nil {
		t.Fatalf("store.Get: obj=%v err=%v", obj, err)
	}
	// obj.Hits=0 (fast path: visited=true on insert #484). WindowHits=1.
	require.GreaterOrEqual(t, h.store.WindowHits(key), int64(1))

	// Unpopular refresh: windowHits=1 < minHits=2 → persist 2→1, re-scheduled.
	staleHits := h.store.WindowHits(key)
	h.doBackgroundRefresh(context.Background(), key, obj, staleHits)
	scheduled := h.scheduler.Len()
	require.Equal(t, 1, scheduled)
	entry := h.refreshRegistry.Lookup(key)
	if entry == nil || entry.persistCycles != 1 {
		t.Fatalf("after unpopular refresh: persist should be 1, got %v", entry)
	}

	// Client HITs → windowHits incremented. After refresh reset,
	// two HITs are needed to pass the minHits=2 gate.
	rr = testCtx("GET", url)
	h.ServeRequest(rr)
	rr = testCtx("GET", url)
	h.ServeRequest(rr)

	// Re-read obj to get updated Hits.
	obj, _, err = h.store.Get(context.Background(), key)
	if err != nil || obj == nil {
		t.Fatalf("store.Get after HIT: obj=%v err=%v", obj, err)
	}
	wh := h.store.WindowHits(key)
	if wh < 2 {
		t.Fatalf("expected >= 2 windowHits after HITs, got %d", wh)
	}

	// Clear scheduler.
	h.scheduler.Stop()
	h.scheduler = NewRefreshScheduler(h.triggerBgRefresh, h.lookupForRefresh)
	h.scheduler.Start()

	// Popular refresh: windowHits >= minHits → Register called → persist RESET to 2.
	staleHits = h.store.WindowHits(key)
	h.doBackgroundRefresh(context.Background(), key, obj, staleHits)
	scheduled = h.scheduler.Len()
	require.Equal(t, 1, scheduled)
	entry = h.refreshRegistry.Lookup(key)
	require.NotNil(t, entry)
	require.Equal(t, 2, entry.persistCycles)
}

func TestRefreshPersistCycles_ZeroPersistBlocksImmediately(t *testing.T) {
	t.Parallel()
	// persist=0 means the gate works as before (no persistence).
	h := testRefreshHandlerWithPersist(t, 2, 0)
	defer h.Close(context.Background())

	url := "http://example.com/no-persist"
	rr := testCtx("GET", url)
	h.ServeRequest(rr)

	h.scheduler.Stop()
	h.scheduler = NewRefreshScheduler(h.triggerBgRefresh, h.lookupForRefresh)
	h.scheduler.Start()

	key := h.buildKey(testCtx("GET", url))
	obj, _, err := h.store.Get(context.Background(), key)
	if err != nil || obj == nil {
		t.Fatalf("store.Get: obj=%v err=%v", obj, err)
	}
	// obj.Hits=0 (fast path: visited=true on insert #484). WindowHits=1.
	// With minHits=2, the gate blocks (staleHits=0 passed below).
	require.GreaterOrEqual(t, h.store.WindowHits(key), int64(1))

	// Hits=1 < minHits=2, persist=0 → gate blocks immediately.
	h.doBackgroundRefresh(context.Background(), key, obj, 0)
	scheduled := h.scheduler.Len()
	require.Equal(t, 0, scheduled)
}

func TestRefreshPersistCycles_DecrementPersistOnMissingKey(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()
	key := testkey.Key(42)

	// Key not registered → DecrementPersist returns false.
	require.False(t, r.DecrementPersist(key))

	req := testCtx("GET", "http://example.com/test")
	r.Register(key, requestInfoFromCtx(req), "", 2, nil)

	// persist=2 → decrement to 1.
	require.True(t, r.DecrementPersist(key))
	// persist=1 → decrement to 0.
	require.True(t, r.DecrementPersist(key))
	// persist=0 → returns false.
	require.False(t, r.DecrementPersist(key))
}

func TestDoFetchErrAbortHandler(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		panic(errAbortHandler)
	})
	req := testCtx("GET", "http://example.com/")
	res := h.doFetch(req)
	require.NotNil(t, res.Err)
	require.True(t, errors.Is(res.Err, errAbortHandler))
}

func TestDoFetchRealPanicPropagates(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		panic("real bug")
	})
	req := testCtx("GET", "http://example.com/")
	defer func() {
		if rv := recover(); rv == nil {
			t.Fatal("expected real panic to propagate, got nothing")
		}
	}()
	h.doFetch(req)
}

func TestDoFetchSemaphoreReleasedAfterAbort(t *testing.T) {
	t.Parallel()
	// Use a cap-1 semaphore so doFetch's acquire is the only slot.
	// After doFetch returns, the channel must be empty — if the defer
	// failed to release, the slot would still be held.
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		panic(errAbortHandler)
	})
	h.fetchSem = make(chan struct{}, 1)
	req := testCtx("GET", "http://example.com/")
	_ = h.doFetch(req)
	select {
	case <-h.fetchSem:
		t.Fatal("fetch semaphore leaked — slot still held after ErrAbortHandler")
	default:
		// good — channel is empty, doFetch released its slot
	}
}

func TestCollapsedFetchErrAbortHandler(t *testing.T) {
	t.Parallel()
	// Verify that ErrAbortHandler is converted to a clean fetchResult
	// error through the singleflight path. singleflight wraps panics in
	// *panicError and re-panics — if doFetch didn't recover, this test
	// would panic instead of returning an error.
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		panic(errAbortHandler)
	})
	req := testCtx("GET", "http://example.com/")
	res := h.collapsedFetch(req, api.Key{}, api.Key{}, nil, requestInfoFromCtx(req))
	require.NotNil(t, res.Err)
	require.True(t, errors.Is(res.Err, errAbortHandler))
}

func TestDoFetchTimeoutAbortsSlowOrigin(t *testing.T) {
	t.Parallel()
	// Origin that sleeps longer than the fetch timeout. doFetch must
	// abort the fetch and return a fetchResult.Err, not hang forever.
	// The handler respects the request context so the timeout actually
	// interrupts the upstream call (a real ReverseProxy would do this
	// automatically via its Transport).
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		select {
		case <-time.After(2 * time.Second):
			ctx.SetStatusCode(200)
		case <-context.Background().Done():
			return
		}
	})
	h.fetchTimeout = 100 * time.Millisecond
	req := testCtx("GET", "http://example.com/")
	res := h.doFetch(req)
	require.NotNil(t, res.Err)
}

// TestDoFetchStreamDeadlineAbortsSlowOrigin verifies the streaming miss
// path enforces fetch_timeout through the deadline-based context. The
// slow origin blocks past the timeout; the fetch must abort instead of
// hanging until the transport's own 60s fallback. A timed-out upstream
// fetch surfaces as a 504 Gateway Timeout (RFC 9110 §15.6.5), not a 502:
// writeUpstreamError distinguishes the two, and the attribution headers
// survive the ctx.Error reset.
func TestDoFetchStreamDeadlineAbortsSlowOrigin(t *testing.T) {
	t.Parallel()
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "no-store")
		ctx.SetStatusCode(200)
		time.Sleep(2 * time.Second)
		_, _ = ctx.WriteString("late")
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  1 << 20,
			NumShards: 2,
		}),
		FetchTimeout: 100 * time.Millisecond,
	})

	start := time.Now()
	ctx := testCtx("GET", "http://example.com/slow-stream")
	serveRequest(h, ctx)
	elapsed := time.Since(start)

	require.Less(t, elapsed, 1500*time.Millisecond, "fetch timeout must abort the slow origin")
	require.Equal(t, 504, respCode(ctx))
	require.Equal(t, "MISS", respHeader(ctx, header.XCache))
	require.Equal(t, string(api.SourceOrigin), respSource(ctx))
}

// TestDoFetchDeadlineRespectedByFastClient verifies the foreground fetch
// path routes through FastClient.DoDeadline (kernel-level deadline in
// production) with a deadline of now + fetchTimeout, rather than a
// context-based Do that production transports cannot observe mid-fetch.
func TestDoFetchDeadlineRespectedByFastClient(t *testing.T) {
	t.Parallel()
	var gotDeadline time.Time
	c := &deadlineSpyClient{handler: func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(200)
	}}
	h := NewHandler(HandlerConfig{
		Upstream:   func(ctx *fasthttp.RequestCtx) {},
		FastClient: c,
		Store: storage.NewHotStore(storage.HotConfig{
			MaxBytes:  1 << 20,
			NumShards: 2,
		}),
		FetchTimeout: 5 * time.Second,
	})
	c.deadlineSeen = &gotDeadline

	before := time.Now()
	req := testCtx("GET", "http://example.com/spy")
	res := h.doFetch(req)
	after := time.Now()
	require.Nil(t, res.Err)
	// The deadline must be a plausible now + fetchTimeout: not zero (the
	// ctx Do path was used instead), not in the past, and not beyond the
	// configured budget.
	require.False(t, gotDeadline.IsZero(), "foreground fetch must use the DoDeadline path")
	require.True(t, gotDeadline.After(before), "deadline must be in the future")
	require.True(t, gotDeadline.Before(after.Add(5*time.Second)), "deadline must be now + fetch_timeout, not later")
}

// deadlineSpyClient records the deadline DoDeadline was invoked with.
type deadlineSpyClient struct {
	handler      fasthttp.RequestHandler
	deadlineSeen *time.Time
}

func (c *deadlineSpyClient) Do(_ context.Context, req *fasthttp.Request, resp *fasthttp.Response) error {
	rctx := &fasthttp.RequestCtx{}
	req.CopyTo(&rctx.Request)
	c.handler(rctx)
	rctx.Response.CopyTo(resp)
	return nil
}

func (c *deadlineSpyClient) DoDeadline(req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	if deadline.IsZero() {
		return fasthttp.ErrTimeout
	}
	*c.deadlineSeen = deadline
	return c.Do(context.Background(), req, resp)
}

func TestDoFetchTimeoutStartsAfterSemaphore(t *testing.T) {
	t.Parallel()
	// If the timeout started before semaphore acquire, the queueing
	// delay would eat into the fetch budget. This test fills the
	// semaphore so doFetch blocks on acquire for longer than the fetch
	// timeout, then releases it. If the timeout started before acquire,
	// the fetch would fail immediately with a deadline error. Since it
	// starts after, the fetch proceeds normally once the slot is freed.
	done := make(chan struct{})
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		close(done)
		ctx.SetStatusCode(200)
	})
	h.fetchSem = make(chan struct{}, 1)
	h.fetchSem <- struct{}{} // pre-fill the only slot
	h.fetchTimeout = 50 * time.Millisecond
	// The acquire is now bounded by fetchWaitTimeout (issue #562): raise
	// it above the 100ms slot-hold below so the wait bound never fires
	// and the test keeps proving the fetch_timeout contract.
	h.fetchWaitTimeout = 5 * time.Second
	req := testCtx("GET", "http://example.com/")
	go func() {
		time.Sleep(100 * time.Millisecond)
		<-h.fetchSem // release the slot after 100ms > fetchTimeout
	}()
	res := h.doFetch(req)
	select {
	case <-done:
		// good — the origin was reached, proving the timeout didn't
		// fire during the semaphore wait
	case <-time.After(5 * time.Second):
		t.Fatalf("origin never called — fetch timeout fired during semaphore wait: %v", res.Err)
	}
	require.Nil(t, res.Err)
}

func TestDoFetchCanceledContextKeepsValidResponse(t *testing.T) {
	t.Parallel()
	// If the client disconnects (context cancelled) after the origin
	// returned a complete response, doFetch must still return the
	// response for caching — not discard it. Only timeout
	// (DeadlineExceeded) or an empty recorder should produce an error.
	_, cancel := context.WithCancel(context.Background())
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("cached-body"))
		cancel() // simulate client disconnect after origin responded
	})
	h.fetchTimeout = 5 * time.Second
	req := testCtx("GET", "http://example.com/")
	res := h.doFetch(req)
	require.Nil(t, res.Err)
	require.Equal(t, 200, res.StatusCode)
	require.Equal(t, "cached-body", string(res.Body))
}

func TestRefreshFrom304_HeadersUpdatedForLazySerialization(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))

	stale := &api.Object{
		Key:        BuildKeyFromURL("http://example.com/test", nil),
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`, "X-Sensitive", "secret"),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now().Add(-time.Minute),
		TTL:        time.Minute,
		ETag:       `"v1"`,
	}
	stale.CacheControl = stale.Header.Get(header.CacheControl)

	// 304 adds no-cache="X-Sensitive" — serializeHead must now skip X-Sensitive.
	res := fetchResult{
		StatusCode: 304,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=3600, no-cache=\"X-Sensitive\"", header.ETag, `"v2"`)),
	}

	refreshed := h.refreshFrom304(stale, res, requestInfoFromURL("GET", "http://example.com/test"), time.Now())

	// SerializedHead is lazy — must be nil after refresh (not eagerly computed).
	require.Nil(t, refreshed.LoadSerializedHead())

	// Verify that serializeHead(refreshed, false) produces the correct result.
	expected := serializeHead(refreshed, false)
	require.True(t, bytes.Equal(expected, serializeHead(refreshed, false)))
	require.True(t, bytes.Contains(expected, []byte("max-age=3600")))
	require.False(t, bytes.Contains(expected, []byte("max-age=60")))
	require.False(t, bytes.Contains(expected, []byte("X-Sensitive: secret")))
}

// TestRefreshFrom304_SWROverrideReapplied pins the ADR-0072 guarantee on
// the revalidation path: a 304 whose merged Cache-Control carries the
// origin's (much wider) swr directive cannot revert the operator's
// bounded stale window — the route override is re-applied after the
// merge, mirroring the OverrideTTL re-application above. Without a
// route override the stamped window is preserved as-is (the 304's own
// directive never widens it either).
func TestRefreshFrom304_SWROverrideReapplied(t *testing.T) {
	t.Parallel()
	newHandler := func(swrOverride time.Duration) *Handler {
		store := storage.NewHotStore(storage.HotConfig{
			MaxBytes:  1 << 20,
			NumShards: 2,
		})
		return NewHandler(HandlerConfig{
			Upstream:    origin200("body"),
			FastClient:  &testFastClient{handler: origin200("body")},
			Store:       store,
			SWROverride: swrOverride,
		})
	}
	// The 304 merges an origin swr far wider than the operator bound.
	res := fetchResult{
		StatusCode: 304,
		Header: fromHeaderMap(headerMap(
			header.CacheControl, "max-age=60, stale-while-revalidate=90000",
			header.ETag, `"v1"`)),
	}
	ri := requestInfoFromURL("GET", "http://example.com/test")

	t.Run("override reapplied over merged origin swr", func(t *testing.T) {
		t.Parallel()
		h := newHandler(30 * time.Second)
		stale := &api.Object{
			Key:        BuildKeyFromURL("http://example.com/test", nil),
			StatusCode: 200,
			Header:     headerMap(header.CacheControl, "max-age=60, stale-while-revalidate=90000", header.ETag, `"v1"`),
			Body:       []byte("body"),
			BodySize:   4,
			StoredAt:   time.Now().Add(-time.Minute),
			TTL:        time.Minute,
			ETag:       `"v1"`,
			// What buildObject stamped at store time under the override.
			StaleWhileRevalidate: 30 * time.Second,
		}
		stale.CacheControl = stale.Header.Get(header.CacheControl)

		refreshed := h.refreshFrom304(stale, res, ri, time.Now())
		require.Equal(t, 30*time.Second, refreshed.StaleWhileRevalidate,
			"a 304 must not revert the route's bounded SWR window to the origin's 90000s")
	})

	t.Run("stamped window preserved without override", func(t *testing.T) {
		t.Parallel()
		h := newHandler(0)
		stale := &api.Object{
			Key:                  BuildKeyFromURL("http://example.com/test", nil),
			StatusCode:           200,
			Header:               headerMap(header.CacheControl, "max-age=60, stale-while-revalidate=90000", header.ETag, `"v1"`),
			Body:                 []byte("body"),
			BodySize:             4,
			StoredAt:             time.Now().Add(-time.Minute),
			TTL:                  time.Minute,
			ETag:                 `"v1"`,
			StaleWhileRevalidate: 90000 * time.Second,
		}
		stale.CacheControl = stale.Header.Get(header.CacheControl)

		refreshed := h.refreshFrom304(stale, res, ri, time.Now())
		require.Equal(t, 90000*time.Second, refreshed.StaleWhileRevalidate)
	})
}

// blockingStore wraps a real HotStore but blocks Put after blockCh is
// signalled. This lets tests hold an SWR goroutine inside store.Put while
// Handler.Close is called, proving Close drains the goroutine before
// returning.
type blockingStore struct {
	storage.Store
	blockCh     chan struct{} // when closed, Put starts blocking
	putReached  chan struct{} // closed when a Put blocks on release
	releaseCh   chan struct{} // when closed, blocked Put proceeds
	putDone     atomic.Bool
	reachedOnce sync.Once
}

func newBlockingStore(inner storage.Store) *blockingStore {
	return &blockingStore{
		Store:      inner,
		blockCh:    make(chan struct{}),
		putReached: make(chan struct{}),
		releaseCh:  make(chan struct{}),
	}
}

func (b *blockingStore) startBlocking() {
	close(b.blockCh)
}

func (b *blockingStore) Put(ctx context.Context, key api.Key, obj *api.Object) error {
	// Only block if blocking has been enabled. Before startBlocking(),
	// Put passes through to the inner store immediately.
	select {
	case <-b.blockCh:
		b.reachedOnce.Do(func() { close(b.putReached) })
		// Intentionally ignore ctx so the goroutine stays blocked even
		// when Close cancels the background context. This simulates a
		// slow store.Put that does not honour context cancellation, which
		// is exactly the scenario where Close must wait on revalWg.
		<-b.releaseCh
	default:
		// Not yet in blocking mode — fall through.
	}
	err := b.Store.Put(ctx, key, obj)
	b.putDone.Store(true)
	return err
}

// TestHandler_SWR_Close_DrainsInFlightRevalidate verifies that Handler.Close
// waits for in-flight SWR background revalidation goroutines to complete
// before returning. This is the regression test for the use-after-close
// panic described in issue #283.
func TestHandler_SWR_Close_DrainsInFlightRevalidate(t *testing.T) {
	t.Parallel()

	innerStore := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 2,
	})
	bs := newBlockingStore(innerStore)

	// Origin returns a cacheable response with SWR.
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=1, stale-while-revalidate=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	}

	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      bs,
	})

	// First request: populates the cache.
	r1 := testCtx("GET", "http://example.com/swr")
	h.ServeRequest(r1)
	require.Equal(t, 200, respCode(r1))

	// Wait for TTL to expire so the next request is a StaleHit + SWR trigger.
	time.Sleep(2 * time.Second)

	// Enable blocking so the SWR goroutine's Put will block.
	bs.startBlocking()

	// Second request: StaleHit → serves stale, triggers background revalidation.
	// The blocking store will hold the SWR goroutine inside Put.
	r2 := testCtx("GET", "http://example.com/swr")
	h.ServeRequest(r2)
	require.Equal(t, 200, respCode(r2))

	// Wait for the SWR goroutine to reach store.Put.
	select {
	case <-bs.putReached:
	case <-time.After(5 * time.Second):
		t.Fatal("SWR goroutine never reached store.Put")
	}

	// Close the handler while the SWR goroutine is blocked in Put.
	// Close must NOT return until the goroutine completes (or ctx times out).
	closeDone := make(chan error)
	go func() {
		closeDone <- h.Close(context.Background())
	}()

	// Give Close a moment to prove it's blocked.
	select {
	case <-closeDone:
		t.Fatal("Close returned before SWR goroutine completed — use-after-close risk")
	case <-time.After(100 * time.Millisecond):
		// Good: Close is still waiting.
	}

	// Release the SWR goroutine so it can complete.
	close(bs.releaseCh)

	// Now Close should return.
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after SWR goroutine completed")
	}

	// Verify the SWR goroutine actually finished Put (no use-after-close).
	require.True(t, bs.putDone.Load(), "SWR goroutine should have completed store.Put")

	_ = innerStore.Close(context.Background())
}

// TestHandler_SWR_Close_NoGoroutineLeakAfterShutdown verifies that after
// Close, no new SWR goroutines are spawned (the h.done check prevents it).
func TestHandler_SWR_Close_NoNewRevalidateAfterClose(t *testing.T) {
	t.Parallel()

	innerStore := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 2,
	})
	bs := newBlockingStore(innerStore)

	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=1, stale-while-revalidate=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	}

	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      bs,
	})

	// Populate cache.
	r1 := testCtx("GET", "http://example.com/swr2")
	h.ServeRequest(r1)

	time.Sleep(2 * time.Second)

	// Close handler — h.done is now closed.
	require.NoError(t, h.Close(context.Background()))

	// Request after close: should not spawn a new SWR goroutine.
	r2 := testCtx("GET", "http://example.com/swr2")
	h.ServeRequest(r2)

	// The SWR goroutine should not have been spawned, so Put should not be reached.
	select {
	case <-bs.putReached:
		t.Fatal("SWR goroutine was spawned after Close — h.done check failed")
	case <-time.After(200 * time.Millisecond):
		// Good: no new goroutine.
	}

	_ = innerStore.Close(context.Background())
}

func TestErrorType(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "timeout", errorType(errors.New("context deadline exceeded")))
	assert.Equal(t, "connection", errorType(errors.New("connection refused")))
	assert.Equal(t, "connection", errorType(errors.New("dial tcp: EOF")))
	assert.Equal(t, "other", errorType(errors.New("something else")))
	assert.Equal(t, "unknown", errorType(nil))
}

func TestParseSurrogateKeys(t *testing.T) {
	t.Parallel()
	t.Run("surrogate_key", func(t *testing.T) {
		t.Parallel()
		h := header.Map{}
		h.Set("Surrogate-Key", "key1 key2")
		keys := parseSurrogateKeys(h)
		assert.Equal(t, []string{"key1", "key2"}, keys)
	})
	t.Run("cache_tag", func(t *testing.T) {
		t.Parallel()
		h := header.Map{}
		h.Set("Cache-Tag", "tag1,tag2")
		keys := parseSurrogateKeys(h)
		assert.Equal(t, []string{"tag1", "tag2"}, keys)
	})
	t.Run("x_cache_tags", func(t *testing.T) {
		t.Parallel()
		h := header.Map{}
		h.Set("X-Cache-Tags", "t1 t2, t3")
		keys := parseSurrogateKeys(h)
		assert.Equal(t, []string{"t1", "t2", "t3"}, keys)
	})
	t.Run("empty", func(t *testing.T) {
		t.Parallel()
		h := header.Map{}
		assert.Nil(t, parseSurrogateKeys(h))
	})
	t.Run("dedup", func(t *testing.T) {
		t.Parallel()
		h := header.Map{}
		h.Set("Surrogate-Key", "key1 key1 key2")
		keys := parseSurrogateKeys(h)
		assert.Equal(t, []string{"key1", "key2"}, keys)
	})
}

func TestStripNoCacheFields(t *testing.T) {
	t.Parallel()
	dst := &fasthttp.ResponseHeader{}
	dst.Set(header.CacheControl, "max-age=60")
	dst.Set("Set-Cookie", "sid=abc")
	dst.Set("Content-Encoding", "gzip")
	dst.Set(header.ETag, `"v1"`)
	stripNoCacheFields(dst, `no-cache="Set-Cookie, Content-Encoding"`)
	assert.Equal(t, "", string(dst.Peek("Set-Cookie")))
	assert.Equal(t, "", string(dst.Peek("Content-Encoding")))
	assert.Equal(t, `"v1"`, string(dst.Peek(header.ETag)))
}

func TestStripNoCacheFields_Empty(t *testing.T) {
	t.Parallel()
	dst := map[string][]string{"ETag": {`"v1"`}}
	stripNoCacheFields(&fasthttp.ResponseHeader{}, "")
	stripNoCacheFields(&fasthttp.ResponseHeader{}, "max-age=60")
	assert.Contains(t, dst, "ETag")
}

func TestIsInvalidating(t *testing.T) {
	t.Parallel()
	assert.True(t, isInvalidating("POST"))
	assert.True(t, isInvalidating("PUT"))
	assert.True(t, isInvalidating("DELETE"))
	assert.True(t, isInvalidating("PATCH"))
	assert.False(t, isInvalidating("GET"))
	assert.False(t, isInvalidating("HEAD"))
}

func TestStaleFallbackAllowed(t *testing.T) {
	t.Parallel()
	t.Run("no_restrictions", func(t *testing.T) {
		t.Parallel()
		obj := &api.Object{CacheControl: "max-age=60"}
		assert.True(t, staleFallbackAllowed(obj))
	})
	t.Run("must_revalidate_blocks", func(t *testing.T) {
		t.Parallel()
		obj := &api.Object{CacheControl: "max-age=60, must-revalidate"}
		assert.False(t, staleFallbackAllowed(obj))
	})
	t.Run("no_cache_blocks", func(t *testing.T) {
		t.Parallel()
		obj := &api.Object{CacheControl: "no-cache"}
		assert.False(t, staleFallbackAllowed(obj))
	})
}

func TestSourceSlice(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "hot", string(api.SourceHot))
	assert.Equal(t, "warm", string(api.SourceWarm))
	assert.Equal(t, "peer", string(api.SourcePeer))
	assert.Equal(t, "origin", string(api.SourceOrigin))
}

func TestComputeTTL_NegativeTTL(t *testing.T) {
	t.Parallel()
	h := header.Map{}
	neg := mustStatusTTL(t, api.DefaultNegTTLMap(30*time.Second))
	ttl := (&fillPolicy{neg: neg}).computeTTL(h, 404, Directives{}, 0, time.Now())
	assert.Equal(t, 30*time.Second, ttl)
}

func TestComputeTTL_HeuristicTTL(t *testing.T) {
	t.Parallel()
	h := headerMap(header.Date, "Mon, 01 Jan 2024 00:00:00 GMT", header.LastModified, "Mon, 01 Jan 2023 00:00:00 GMT")
	ttl := (&fillPolicy{}).computeTTL(h, 200, Directives{}, 0, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
	assert.Equal(t, 876*time.Hour, ttl)
}

func TestComputeTTL_DefaultTTL(t *testing.T) {
	t.Parallel()
	h := header.Map{}
	ttl := (&fillPolicy{defaultTTL: 60 * time.Second}).computeTTL(h, 200, Directives{}, 0, time.Now())
	assert.Equal(t, 60*time.Second, ttl)
}

func TestComputeTTL_StatusTTLOutranksDefaultTTL(t *testing.T) {
	t.Parallel()
	// The per-status policy is the operator's explicit statement about
	// error responses; ttl_default must not extend a negative-cached
	// 5xx past it (review finding: defaultTTL used to shadow the policy).
	h := header.Map{}
	neg := mustStatusTTL(t, map[string]time.Duration{"5xx": 10 * time.Second})
	ttl := (&fillPolicy{neg: neg, defaultTTL: 60 * time.Second}).computeTTL(h, 503, Directives{}, 0, time.Now())
	assert.Equal(t, 10*time.Second, ttl)
}

func TestComputeTTL_StatusTTLOutranksHeuristic(t *testing.T) {
	t.Parallel()
	// A 5xx echoing Last-Modified must not get age/10 (potentially
	// hours) when the operator pinned 10s for the range.
	h := headerMap(header.Date, "Mon, 01 Jan 2024 00:00:00 GMT", header.LastModified, "Mon, 01 Jan 2023 00:00:00 GMT")
	neg := mustStatusTTL(t, map[string]time.Duration{"5xx": 10 * time.Second})
	ttl := (&fillPolicy{neg: neg}).computeTTL(h, 503, Directives{}, 0, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
	assert.Equal(t, 10*time.Second, ttl)
}

func TestComputeTTL_HeuristicStillAppliesToHeuristicStatuses(t *testing.T) {
	t.Parallel()
	// A negative_ttl policy for 5xx must not leak into a 404's heuristic
	// or a 200's default TTL: statuses the policy does not cover keep
	// the pre-existing resolution.
	h := headerMap(header.Date, "Mon, 01 Jan 2024 00:00:00 GMT", header.LastModified, "Mon, 01 Jan 2023 00:00:00 GMT")
	neg := mustStatusTTL(t, map[string]time.Duration{"5xx": 10 * time.Second})
	ttl := (&fillPolicy{neg: neg}).computeTTL(h, 404, Directives{}, 0, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
	assert.Equal(t, 876*time.Hour, ttl, "uncovered status keeps heuristic TTL")
}

func TestComputeTTL_HeuristicOutranksDefaultTTL(t *testing.T) {
	t.Parallel()
	// Pre-existing resolution, pinned since the negative_ttl work
	// touched this chain: heuristic freshness (Last-Modified age/10)
	// outranks ttl_default for any status the policy does not cover.
	// Without this pin, ttl_default silently flips ordinary 200s with
	// Last-Modified from hours of heuristic TTL to the operator default.
	h := headerMap(header.Date, "Mon, 01 Jan 2024 00:00:00 GMT", header.LastModified, "Mon, 01 Jan 2023 00:00:00 GMT")
	ttl := (&fillPolicy{defaultTTL: 60 * time.Second}).computeTTL(h, 200, Directives{}, 0,
		time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
	assert.Equal(t, 876*time.Hour, ttl, "heuristic outranks ttl_default")

	// No heuristic source at all: ttl_default applies.
	ttl = (&fillPolicy{defaultTTL: 60 * time.Second}).computeTTL(header.Map{}, 200, Directives{}, 0, time.Now())
	assert.Equal(t, 60*time.Second, ttl, "ttl_default applies without heuristic freshness")
}

func TestHandler_OnlyIfCachedBypass(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(200)
	})
	r := testCtx("GET", "http://example.com/nonexistent")
	r.Request.Header.Set(header.CacheControl, "only-if-cached")
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, fasthttp.StatusGatewayTimeout, respCode(rr))
	assert.Equal(t, "MISS", respHeader(rr, header.XCache))
}

func TestHandler_RefreshStats(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	// No refresh configured → zeros.
	scheduled, registry := h.RefreshStats()
	assert.Equal(t, 0, scheduled)
	assert.Equal(t, 0, registry)
}

func TestHandler_RouteName(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	assert.Equal(t, "", h.RouteName())
}

func TestHandler_RefreshEnabled(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	assert.False(t, h.RefreshEnabled())
}

func TestBuildObject_CDNCacheControl(t *testing.T) {
	t.Parallel()
	resHeader := header.Map{}
	resHeader.Set(header.CDNCacheControl, "max-age=120")
	resHeader.Set(header.ContentType, "text/html")
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(resHeader),
		Body:       []byte("hello"),
	}
	r := testCtx("GET", "http://example.com/")
	obj := (&Handler{}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, time.Now())
	require.NotNil(t, obj)
	assert.Equal(t, 120*time.Second, obj.TTL)
	assert.Contains(t, obj.CacheControl, "max-age=120")
}

func TestBuildObject_OverrideTTL(t *testing.T) {
	t.Parallel()
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=60")),
		Body:       []byte("hello"),
	}
	r := testCtx("GET", "http://example.com/")
	obj := (&Handler{fp: fillPolicy{overrideTTL: 300 * time.Second}}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, time.Now())
	require.NotNil(t, obj)
	assert.Equal(t, 300*time.Second, obj.TTL)
}

func TestBuildObject_ContentLengthSynthesis(t *testing.T) {
	t.Parallel()
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=60")),
		Body:       []byte("hello world"),
	}
	r := testCtx("GET", "http://example.com/")
	obj := (&Handler{}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, time.Now())
	require.NotNil(t, obj)
	assert.Equal(t, "11", obj.Header.Get(header.ContentLength))
}

func TestBuildObject_DateApparentAge(t *testing.T) {
	t.Parallel()
	now := time.Now()
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=60", header.Age, "5")),
		Body:       []byte("hello"),
	}
	r := testCtx("GET", "http://example.com/")
	obj := (&Handler{}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, now)
	require.NotNil(t, obj)
	// OriginAge should be max(5s from Age header, ~10s apparent age from Date).
	assert.GreaterOrEqual(t, obj.OriginAge, 5*time.Second)
}

// TestBuildObject_ResponseDelayFeedsOriginAge pins the RFC 9111 §4.2.3
// corrected_age_value: the origin's response_delay is added to the
// stored initial age, and the freshness lifetime shrinks accordingly.
// TestWriteBufferedResult_CorrectedAge pins that singleflight followers
// report the same corrected initial age as the flight leader (RFC 9111
// §4.2.3): the leader's response delay rides the shared fetchResult, so
// two clients served one flight must never see different Age values.
func TestWriteBufferedResult_CorrectedAge(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("x"))
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=60")),
		Body:       []byte("body"),
		Delay:      5 * time.Second,
	}
	ctx := testCtx("GET", "http://example.com/f")
	h.writeBufferedResult(ctx, res, api.Key{}, requestInfoFromCtx(ctx))
	require.Equal(t, 200, respCode(ctx))
	require.Equal(t, "5", respHeader(ctx, header.Age),
		"the follower must report the leader's corrected age, not Age: 0")
	require.Equal(t, "body", respBody(ctx))
}

// This is the storage half of the cache-tests other-age-delay behavior
// (the served half is the corrected Age header on the miss response).
func TestBuildObject_ResponseDelayFeedsOriginAge(t *testing.T) {
	t.Parallel()
	now := time.Now()
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=3600")),
		Body:       []byte("hello"),
		Delay:      5 * time.Second,
	}
	r := testCtx("GET", "http://example.com/")
	obj := (&Handler{}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, now)
	require.NotNil(t, obj)
	assert.Equal(t, 5*time.Second, obj.OriginAge,
		"the response delay must become the initial age of a response with no Age/Date")
	assert.Equal(t, 3595*time.Second, obj.TTL,
		"max-age=3600 minus the 5s already-accrued age")
}

// TestRefreshFrom304_DelayFeedsOriginAge pins the revalidation half of
// the corrected-initial-age rule (RFC 9111 §4.2.3): a 304 is an origin
// response like any other, so its round-trip delay must age the
// freshened object — a slow-origin 304 must not restore full freshness
// to validators that are already response_delay seconds old.
func TestRefreshFrom304_DelayFeedsOriginAge(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("x"))
	now := time.Now()
	stale := &api.Object{
		Key:        api.Key{},
		StatusCode: 200,
		TTL:        time.Minute,
		StoredAt:   now.Add(-2 * time.Minute),
		ETag:       `"v1"`,
		Header:     headerMap(header.ETag, `"v1"`),
	}
	res := fetchResult{
		StatusCode: fasthttp.StatusNotModified,
		Header: fromHeaderMap(headerMap(header.CacheControl, "max-age=3600",
			header.Age, "2")),
		Delay: 5 * time.Second,
	}
	r := testCtx("GET", "http://example.com/")
	refreshed := h.refreshFrom304(stale, res, requestInfoFromCtx(r), now)
	assert.Equal(t, 7*time.Second, refreshed.OriginAge,
		"origin Age 2 + the 5s revalidation round trip (RFC 9111 §4.2.3)")
}

func TestCorrectedInitialAge(t *testing.T) {
	t.Parallel()
	received := time.Date(2026, 10, 20, 12, 0, 10, 0, time.UTC)
	t.Run("delay_only", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, 5*time.Second,
			correctedInitialAge(0, 5*time.Second, "", received))
	})
	t.Run("origin_age_plus_delay", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, 12*time.Second,
			correctedInitialAge(7*time.Second, 5*time.Second, "", received))
	})
	t.Run("apparent_age_dominates", func(t *testing.T) {
		t.Parallel()
		// Date is 30s before receipt: apparent age 30s beats delay+age.
		assert.Equal(t, 30*time.Second,
			correctedInitialAge(2*time.Second, 3*time.Second,
				"Tue, 20 Oct 2026 11:59:40 GMT", received))
	})
	t.Run("future_date_ignored", func(t *testing.T) {
		t.Parallel()
		// A future Date (clock skew) yields no apparent age.
		assert.Equal(t, 3*time.Second,
			correctedInitialAge(0, 3*time.Second,
				"Tue, 20 Oct 2026 12:00:11 GMT", received))
	})
	t.Run("invalid_date_ignored", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, 3*time.Second,
			correctedInitialAge(0, 3*time.Second, "garbage", received))
	})
}

func TestBuildObject_LastModifiedParsed(t *testing.T) {
	t.Parallel()
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=60", header.LastModified, "Mon, 01 Jan 2024 00:00:00 GMT")),
		Body:       []byte("hello"),
	}
	r := testCtx("GET", "http://example.com/")
	obj := (&Handler{}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, time.Now())
	require.NotNil(t, obj)
	assert.False(t, obj.LastModified.IsZero())
}

func TestBuildObject_SWRDefault(t *testing.T) {
	t.Parallel()
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=60")),
		Body:       []byte("hello"),
	}
	r := testCtx("GET", "http://example.com/")
	obj := (&Handler{fp: fillPolicy{defaultSWR: 30 * time.Second}}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, time.Now())
	require.NotNil(t, obj)
	assert.Equal(t, 30*time.Second, obj.StaleWhileRevalidate)
}

// TestBuildObject_SWROverride pins the ADR-0072 precedence: a route
// swr_override bounds the stored SWR window regardless of the origin's
// directive, and wins over the defaultSWR floor; error statuses keep
// the origin's directives (same content/error split as the TTL
// override, ADR-0059).
func TestBuildObject_SWROverride(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		fp         fillPolicy
		statusCode int
		cacheCtrl  string
		want       time.Duration
	}{
		{
			name:       "override wins over origin swr",
			fp:         fillPolicy{swrOverride: 30 * time.Second},
			statusCode: 200,
			cacheCtrl:  "max-age=60, stale-while-revalidate=3600",
			want:       30 * time.Second,
		},
		{
			name:       "override wins over default swr floor",
			fp:         fillPolicy{defaultSWR: 120 * time.Second, swrOverride: 30 * time.Second},
			statusCode: 200,
			cacheCtrl:  "max-age=60",
			want:       30 * time.Second,
		},
		{
			name:       "origin swr kept when no override",
			fp:         fillPolicy{},
			statusCode: 200,
			cacheCtrl:  "max-age=60, stale-while-revalidate=3600",
			want:       3600 * time.Second,
		},
		{
			name:       "error status keeps origin swr despite override",
			fp:         fillPolicy{swrOverride: 30 * time.Second},
			statusCode: 404,
			cacheCtrl:  "max-age=60, stale-while-revalidate=3600",
			want:       3600 * time.Second,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res := fetchResult{
				StatusCode: tc.statusCode,
				Header:     fromHeaderMap(headerMap(header.CacheControl, tc.cacheCtrl)),
				Body:       []byte("hello"),
			}
			r := testCtx("GET", "http://example.com/")
			obj := (&Handler{fp: tc.fp}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, time.Now())
			require.NotNil(t, obj)
			assert.Equal(t, tc.want, obj.StaleWhileRevalidate)
		})
	}
}

func TestBuildObject_SIEDefault(t *testing.T) {
	t.Parallel()
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=60")),
		Body:       []byte("hello"),
	}
	r := testCtx("GET", "http://example.com/")
	obj := (&Handler{fp: fillPolicy{defaultSIE: 60 * time.Second}}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, time.Now())
	require.NotNil(t, obj)
	assert.Equal(t, 60*time.Second, obj.StaleIfError)
}

func TestBuildObject_VaryKeyComputed(t *testing.T) {
	t.Parallel()
	res := fetchResult{
		StatusCode: 200,
		Header:     fromHeaderMap(headerMap(header.CacheControl, "max-age=60", header.Vary, "Accept-Encoding")),
		Body:       []byte("hello"),
	}
	r := testCtxWithHeader("GET", "http://example.com/", header.AcceptEncoding, "gzip")
	obj := (&Handler{}).buildObject(api.Key{}, requestInfoFromCtx(r), res, res.Header.ToMap(), nil, time.Now())
	require.NotNil(t, obj)
	// VaryKey should be non-empty (the object has a Vary header).
	assert.NotEqual(t, "", obj.VaryKey)
}

func TestDoBackgroundRefresh_EntryNil(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	ctx := context.Background()
	// Call with a key that's not registered — should skip.
	h.doBackgroundRefresh(ctx, testkey.Key(999), &api.Object{
		StoredAt: time.Now(),
		TTL:      60 * time.Second,
	}, 0)
	// No panic, no store change.
}

func TestDoBackgroundRefresh_BadURL(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	key := testkey.Key(1)
	// Register with a URL containing a control character that url.Parse rejects.
	h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/\x00bad"), "", 0, nil)
	// This should unregister and skip without panicking.
	h.doBackgroundRefresh(context.Background(), key, &api.Object{
		StoredAt: time.Now(),
		TTL:      60 * time.Second,
	}, 0)
	assert.Equal(t, 0, h.refreshRegistry.Len())
}

// TestDoBackgroundRefresh_ReplaysClientHostAndTLS is the unit half of
// the 2026-11-19 production incident fix: the registry entry's url
// is origin-form ("/path?query" — requestInfoFromCtx stores RequestURI),
// so the replayed fetch cannot recover host/scheme from the URL. It must
// carry the entry's captured client host and TLS flag instead — before the
// fix, Host was empty (the pool dial's absolute-URI rewrite then refilled
// it from the POOL TARGET, bypassing preserve_host) and TLS was always
// false (x-forwarded-proto advertised http for https clients).
func TestDoBackgroundRefresh_ReplaysClientHostAndTLS(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	defer h.Close(context.Background())

	var mu sync.Mutex
	seen := map[string]string{}
	upstream := func(ctx *fasthttp.RequestCtx) {
		mu.Lock()
		defer mu.Unlock()
		seen["Host"] = string(ctx.Host())
		seen[header.XForwardedProto] = string(ctx.Request.Header.Peek(header.XForwardedProto))
		seen[header.XForwardedHost] = string(ctx.Request.Header.Peek(header.XForwardedHost))
		// Conditional fetch (If-None-Match carries the stored ETag):
		// answer 304 so the object refreshes in place, the same shape
		// testRefreshHandler's upstream serves.
		if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == `"v1"` {
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			return
		}
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	}
	h.upstream = upstream
	h.fastClient = &testFastClient{handler: upstream}
	// x-forwarded injection on the replayed fetch reads ri.TLS / ri host.
	h.forwarded = ForwardedPolicy{Proto: true, Host: true, Via: true, MaxAppend: 5}

	// Register with the production shape requestInfoFromCtx stores for a
	// live request: origin-form URI, client Host, connection TLS flag.
	key := testkey.Key(7)
	h.refreshRegistry.Register(key, RequestInfo{
		Method: "GET",
		URI:    "/test",
		Host:   "www.example.com",
		Path:   "/test",
		TLS:    true,
		Header: header.NewMap(0),
	}, "", 0, nil)

	h.doBackgroundRefresh(context.Background(), key, &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		ETag:       `"v1"`,
	}, 0)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, "www.example.com", seen["Host"],
		"the background refresh must present the triggering client's Host, not the empty parsed-URL host")
	assert.Equal(t, "https", seen[header.XForwardedProto],
		"the background refresh must advertise the triggering client's TLS flag")
	assert.Equal(t, "www.example.com", seen[header.XForwardedHost],
		"the background refresh must advertise the triggering client's Host")
}

func TestDoBackgroundRefresh_ResErr_Backoff(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	key := testkey.Key(1)
	// Register the key with a valid URL.
	h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
	// Use an upstream that returns 502 (error response).
	errUpstream := func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(502)
	}
	h.upstream = errUpstream
	h.fastClient = &testFastClient{handler: errUpstream}
	stale := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		ETag:       `"v1"`,
	}
	h.refreshTimeout = 5 * time.Second
	h.doBackgroundRefresh(context.Background(), key, stale, 0)
	// The entry should still be registered (re-scheduled with backoff).
	assert.Equal(t, 1, h.refreshRegistry.Len())
}

func TestDoBackgroundRefresh_ContextCancelled(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	key := testkey.Key(2)
	h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled
	stale := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		ETag:       `"v1"`,
	}
	h.refreshTimeout = 5 * time.Second
	// Should return without panicking.
	h.doBackgroundRefresh(ctx, key, stale, 0)
}

func TestDoBackgroundRefresh_UncacheableSkip(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	key := testkey.Key(3)
	h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
	// Upstream returns no-store (uncacheable).
	nsUpstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "no-store")
		ctx.SetStatusCode(200)
	}
	h.upstream = nsUpstream
	h.fastClient = &testFastClient{handler: nsUpstream}
	stale := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		ETag:       `"v1"`,
	}
	h.refreshTimeout = 5 * time.Second
	h.doBackgroundRefresh(context.Background(), key, stale, 0)
}

func TestDoBackgroundRefresh_SetCookieSkip(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	h.allowSetCookie = false
	key := testkey.Key(4)
	h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
	scUpstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.SetCookie, "sid=abc")
		ctx.SetStatusCode(200)
	}
	h.upstream = scUpstream
	h.fastClient = &testFastClient{handler: scUpstream}
	stale := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		ETag:       `"v1"`,
	}
	h.refreshTimeout = 5 * time.Second
	h.doBackgroundRefresh(context.Background(), key, stale, 0)
}

func TestDoBackgroundRefresh_MaxObjectSizeSkip(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	h.maxObjectSize = 5
	key := testkey.Key(5)
	h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
	bigUpstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("this is a very long body that exceeds the max object size"))
	}
	h.upstream = bigUpstream
	h.fastClient = &testFastClient{handler: bigUpstream}
	stale := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		ETag:       `"v1"`,
	}
	h.refreshTimeout = 5 * time.Second
	h.doBackgroundRefresh(context.Background(), key, stale, 0)
}

func TestWriteAndMaybeStore_VariantStore(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.Vary, "Accept-Encoding")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body-" + string(ctx.Request.Header.Peek(header.AcceptEncoding))))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})
	// First request — MISS, stores with Vary.
	r1 := testCtx("GET", "http://example.com/v")
	r1.Request.Header.Set(header.AcceptEncoding, "gzip")
	rr1 := r1
	h.ServeRequest(rr1)
	require.Equal(t, "MISS", respHeader(rr1, header.XCache))
	// Second request with different encoding — MISS, stores variant.
	r2 := testCtx("GET", "http://example.com/v")
	r2.Request.Header.Set(header.AcceptEncoding, "br")
	rr2 := r2
	h.ServeRequest(rr2)
	require.Equal(t, "MISS", respHeader(rr2, header.XCache))
	// Third request with gzip — HIT.
	r3 := testCtx("GET", "http://example.com/v")
	r3.Request.Header.Set(header.AcceptEncoding, "gzip")
	rr3 := r3
	h.ServeRequest(rr3)
	require.Equal(t, "HIT", respHeader(rr3, header.XCache))
}

func TestTryConditional304_Match(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	obj := &api.Object{
		StatusCode: 200,
		Header:     headerMap(header.ETag, `"v1"`),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		ETag:       `"v1"`,
	}
	r := testCtx("GET", "http://example.com/")
	r.Request.Header.Set(header.IfNoneMatch, `"v1"`)
	ok := h.tryConditional304Fast(r, obj, api.SourceHot, "HIT", cacheHit, time.Now(), nil)
	require.True(t, ok)
	assert.Equal(t, fasthttp.StatusNotModified, r.Response.StatusCode())
	assert.Equal(t, `"v1"`, string(r.Response.Header.Peek(header.ETag)))
	assert.Equal(t, "HIT", string(r.Response.Header.Peek(header.XCache)))
}

func TestTryConditional304_NoMatch(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	obj := &api.Object{
		StatusCode: 200,
		Header:     headerMap(header.ETag, `"v1"`),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		ETag:       `"v1"`,
	}
	r := testCtx("GET", "http://example.com/")
	r.Request.Header.Set(header.IfNoneMatch, `"v2"`)
	ok := h.tryConditional304Fast(r, obj, api.SourceHot, "HIT", cacheHit, time.Now(), nil)
	require.False(t, ok)
}

func TestAgeHeader_Fallback(t *testing.T) {
	t.Parallel()
	// Age >= 600s uses the fallback allocation path.
	got := ageHeader(600 * time.Second)
	assert.Equal(t, "600", got)
	got = ageHeader(-1 * time.Second)
	assert.Equal(t, "-1", got)
}

func TestShouldRefresh_ScoreGate(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	h.refreshMinScore = 1000
	// staleHits * BodySize < 1000 → false.
	obj := &api.Object{BodySize: 10}
	assert.False(t, h.shouldRefresh(5, obj))
	// staleHits * BodySize >= 1000 → true.
	obj = &api.Object{BodySize: 200}
	assert.True(t, h.shouldRefresh(5, obj))
}

func TestDoFetch_Truncated(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(200)
		// Write more than maxResponseBytes.
		_, _ = ctx.Write(make([]byte, 2*(1<<20))) // 2 MiB
	})
	h.maxResponseBytes = 1 << 20 // 1 MiB
	req := testCtx("GET", "http://example.com/")
	res := h.doFetch(req)
	require.NotNil(t, res.Err)
	assert.Contains(t, res.Err.Error(), "exceeds")
}

func TestHandleBypass_OnlyIfCached_504(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	r := testCtx("GET", "http://example.com/nonexistent")
	r.Request.Header.Set(header.CacheControl, "only-if-cached")
	h.handleBypass(r)
	require.Equal(t, fasthttp.StatusGatewayTimeout, r.Response.StatusCode())
}

func TestBuildLocationKey_AbsoluteURL(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	r := testCtx("POST", "http://example.com/submit")
	key, abs := h.buildLocationKey(r, "http://example.com/other")
	require.False(t, key.IsZero())
	require.Equal(t, "http://example.com/other", abs)
}

func TestBuildLocationKey_RelativePath(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	r := testCtx("POST", "http://example.com/api/submit")
	key, abs := h.buildLocationKey(r, "../v2")
	require.False(t, key.IsZero())
	require.Equal(t, "http://example.com/v2", abs)
}

func TestBuildLocationKey_InvalidURL(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	r := testCtx("POST", "http://example.com/submit")
	key, abs := h.buildLocationKey(r, "ht\ttp://invalid")
	require.True(t, key.IsZero())
	require.Empty(t, abs)
}

func TestLookupForRefresh_StaleObject(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	// Store a stale object.
	key := BuildKey(requestInfoFromURL("GET", "http://example.com/"), nil)
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=1"),
		Body:       []byte("stale"),
		BodySize:   5,
		StoredAt:   time.Now().Add(-10 * time.Second),
		TTL:        time.Second,
	}
	_ = h.store.Put(context.Background(), key, obj)
	// lookupForRefresh should return nil for stale.
	result := h.lookupForRefresh(key)
	require.Nil(t, result)
}

func TestLookupForRefresh_FreshObject(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	key := BuildKey(requestInfoFromURL("GET", "http://example.com/"), nil)
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60"),
		Body:       []byte("fresh"),
		BodySize:   5,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	_ = h.store.Put(context.Background(), key, obj)
	result := h.lookupForRefresh(key)
	require.NotNil(t, result)
}

func TestLookupForRefresh_NotFound(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	key := BuildKey(requestInfoFromURL("GET", "http://example.com/"), nil)
	result := h.lookupForRefresh(key)
	require.Nil(t, result)
}

func TestStoreObject_RefreshScheduling(t *testing.T) {
	t.Parallel()
	h := testRefreshHandler(t, 1)
	key := testkey.Key(10)
	r := testCtx("GET", "http://example.com/test")
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60"),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	h.storeObject(context.Background(), key, obj, requestInfoFromCtx(r), false, 0, false)
	// Should be registered in the refresh registry.
	assert.Equal(t, 1, h.refreshRegistry.Len())
	// Should be scheduled in the scheduler.
	assert.Equal(t, 1, h.scheduler.Len())
}

func TestStoreObject_NegativeCacheableSkipRefresh(t *testing.T) {
	t.Parallel()
	// A 404 covered by the negative-caching policy (here with explicit
	// origin freshness, so the object was NOT stored via negative
	// caching) must still skip proactive refresh: re-fetching an origin
	// that is already returning errors amplifies the outage.
	h := testRefreshHandler(t, 1)
	h.fp.neg = mustStatusTTL(t, api.DefaultNegTTLMap(30*time.Second))
	key := testkey.Key(11)
	r := testCtx("GET", "http://example.com/404")
	obj := &api.Object{
		Key:        key,
		StatusCode: 404,
		Header:     headerMap(header.CacheControl, "max-age=30"),
		Body:       []byte("not found"),
		BodySize:   9,
		StoredAt:   time.Now(),
		TTL:        30 * time.Second,
	}
	h.storeObject(context.Background(), key, obj, requestInfoFromCtx(r), false, 0, false)
	// Negative-cached-eligible objects should NOT be scheduled for refresh.
	assert.Equal(t, 0, h.refreshRegistry.Len())
}

func TestStoreObject_HealthyStatusStillRefreshesWithoutPolicy(t *testing.T) {
	t.Parallel()
	// With no negative-caching policy at all, nothing is excluded from
	// the refresh loop.
	h := testRefreshHandler(t, 1)
	key := testkey.Key(14)
	r := testCtx("GET", "http://example.com/ok")
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=30"),
		Body:       []byte("ok"),
		BodySize:   2,
		StoredAt:   time.Now(),
		TTL:        30 * time.Second,
	}
	h.storeObject(context.Background(), key, obj, requestInfoFromCtx(r), false, 0, false)
	assert.Equal(t, 1, h.refreshRegistry.Len())
}

func TestStoreObject_StatusTTLCached5xxSkipRefresh(t *testing.T) {
	t.Parallel()
	// A 503 cached only via a negative_ttl class entry must not be
	// scheduled for proactive refresh: re-fetching a failing origin
	// amplifies the outage. Without the policy check in storeObject
	// this state (refresh_before_expiry + negative_ttl 5xx) loops
	// forever.
	neg := mustStatusTTL(t, map[string]time.Duration{"5xx": 10 * time.Second})
	h := testRefreshHandler(t, 1)
	h.fp.neg = neg
	key := testkey.Key(12)
	r := testCtx("GET", "http://example.com/flaky")
	obj := &api.Object{
		Key:        key,
		StatusCode: 503,
		Header:     header.Map{},
		Body:       []byte("overloaded"),
		BodySize:   11,
		StoredAt:   time.Now(),
		TTL:        10 * time.Second,
	}
	h.storeObject(context.Background(), key, obj, requestInfoFromCtx(r), false, 0, false)
	assert.Equal(t, 0, h.refreshRegistry.Len())
}

func TestInvalidateAndProxy_5xxNoInvalidation(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		if string(ctx.Method()) == "POST" {
			ctx.SetStatusCode(500)
			return
		}
		calls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	})
	// Populate cache with GET.
	rr := testCtx("GET", "http://example.com/res")
	h.ServeRequest(rr)
	// POST with 5xx should NOT invalidate.
	r := testCtx("POST", "http://example.com/res")
	rr = r
	h.ServeRequest(rr)
	assert.Equal(t, 500, respCode(rr))
	// GET should still be HIT (not invalidated).
	rr2 := testCtx("GET", "http://example.com/res")
	h.ServeRequest(rr2)
	assert.Equal(t, "HIT", respHeader(rr2, header.XCache))
}

func TestMaybeStorePostResponse_NonPOST(t *testing.T) {
	t.Skip("responseRecorder removed in fasthttp migration")
}

func TestHandleCacheMiss_PeerFetch(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	peerObj := &api.Object{
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60"),
		Body:       []byte("from-peer"),
		BodySize:   9,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	var originCalls atomic.Int32
	h := NewHandler(HandlerConfig{
		Upstream: func(ctx *fasthttp.RequestCtx) {
			originCalls.Add(1)
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("from-origin"))
		},
		Store: store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "peer1:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			return peerObj, nil
		},
	})
	r := testCtx("GET", "http://example.com/peer")
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "from-peer", respBody(rr))
	assert.Equal(t, int32(0), originCalls.Load())
}

// TestHandleCacheMiss_FastPathOwnerMissHintSkipsPeerFetch pins the
// owner-miss hint: when the H1 fast path already got a definitive miss
// from the owner for a plain key (transferred via
// api.OwnerMissContextKey), the slow path skips the duplicate owner
// lookup + peer RPC and goes straight to origin.
func TestHandleCacheMiss_FastPathOwnerMissHintSkipsPeerFetch(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	var peerFetchCalls, originCalls atomic.Int32
	originUpstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("from-origin"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   originUpstream,
		FastClient: &testFastClient{handler: originUpstream},
		Store:      store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			peerFetchCalls.Add(1)
			return nil, nil
		},
	})

	r := testCtx("GET", "http://example.com/hinted-miss")
	r.SetUserValue(api.OwnerMissContextKey, true)
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "from-origin", respBody(rr))
	assert.Equal(t, int32(0), peerFetchCalls.Load(), "hint must skip the duplicate peer RPC")
	assert.Equal(t, int32(1), originCalls.Load())
}

// TestHandleCacheMiss_FastPathOwnerShedHintSkipsPeerFetch pins the
// owner-shed hint: when the H1 fast path hit a concurrency wait timeout
// (ErrPeerFetchShed) from the owner (transferred via
// api.OwnerShedContextKey), the slow path skips the peer retry
// and goes straight to origin.
func TestHandleCacheMiss_FastPathOwnerShedHintSkipsPeerFetch(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	var peerFetchCalls, originCalls atomic.Int32
	originUpstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("from-origin"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   originUpstream,
		FastClient: &testFastClient{handler: originUpstream},
		Store:      store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			peerFetchCalls.Add(1)
			return nil, api.ErrPeerFetchShed
		},
	})

	r := testCtx("GET", "http://example.com/shed-hinted-miss")
	r.SetUserValue(api.OwnerShedContextKey, true)
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "from-origin", respBody(rr))
	assert.Equal(t, int32(0), peerFetchCalls.Load(), "owner shed hint must skip the peer retry")
	assert.Equal(t, int32(1), originCalls.Load())
}

// TestHandleCacheMiss_OwnerShedHintIgnoredWithKeyPolicy pins the shed
// hint's key-scope guard (mirrors the OwnerMiss variant): the hint flag
// does not bind to the producing route's policy, so on a policied route
// the slow path cannot prove its peer question identical to the fast
// path's and the peer RPC must run.
func TestHandleCacheMiss_OwnerShedHintIgnoredWithKeyPolicy(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	var peerFetchCalls, originCalls atomic.Int32
	originUpstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("from-origin"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   originUpstream,
		FastClient: &testFastClient{handler: originUpstream},
		Store:      store,
		Policy:     NewKeyPolicy(map[string]bool{"utm_foo": true}, nil, nil, nil, false, false, nil, false),
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			peerFetchCalls.Add(1)
			return nil, nil
		},
	})

	r := testCtx("GET", "http://example.com/policied-shed?utm_foo=x")
	r.SetUserValue(api.OwnerShedContextKey, true)
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "from-origin", respBody(rr))
	assert.Equal(t, int32(1), peerFetchCalls.Load(),
		"shed hint from the nil-policy fast path must not suppress the policied route's peer RPC")
	assert.Equal(t, int32(1), originCalls.Load())
}

// TestHandleCacheMiss_OwnerShedHintIgnoredWhenStaleObjectStored pins the
// shed hint's object-scope guard (mirrors the OwnerMiss variant): with a
// stale object in the store (obj != nil) the slow path's peer question
// carries peerVaryAssertion(obj) — a different question than the fast
// path's plain "" — so the hint must not suppress the fetch.
func TestHandleCacheMiss_OwnerShedHintIgnoredWhenStaleObjectStored(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	url := "http://example.com/shed-hinted-stale"
	key := BuildKey(requestInfoFromURL("GET", url), nil)
	stale := &api.Object{
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60"),
		Body:       []byte("stale-body"),
		BodySize:   10,
		StoredAt:   time.Now().Add(-2 * time.Minute),
		TTL:        60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), key, stale))

	var peerFetchCalls atomic.Int32
	h := NewHandler(HandlerConfig{
		Upstream: func(ctx *fasthttp.RequestCtx) {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("from-origin"))
		},
		FastClient: &testFastClient{
			handler: func(ctx *fasthttp.RequestCtx) {
				ctx.Response.Header.Set(header.CacheControl, "max-age=60")
				ctx.SetStatusCode(200)
				_, _ = ctx.Write([]byte("from-origin"))
			},
		},
		Store: store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			peerFetchCalls.Add(1)
			return nil, nil // peer miss
		},
	})

	r := testCtx("GET", url)
	r.SetUserValue(api.OwnerShedContextKey, true)
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, int32(1), peerFetchCalls.Load(), "shed hint must not suppress the fetch when a stale object exists")
}

// TestHandleCacheMiss_OwnerMissHintIgnoredWithKeyPolicy pins the hint's
// key-scope guard: the production fast path is built without the route's
// KeyPolicy, so on a policied route the fast path's miss was computed
// under a DIFFERENT key (unstripped query params here) and proves
// nothing about the slow path's stripped key. The hint must be ignored
// and the peer RPC with the correct key must run.
func TestHandleCacheMiss_OwnerMissHintIgnoredWithKeyPolicy(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	var peerFetchKeys []api.Key
	var peerFetchCalls, originCalls atomic.Int32
	originUpstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("from-origin"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   originUpstream,
		FastClient: &testFastClient{handler: originUpstream},
		Store:      store,
		// A query-param-stripping policy: BuildKey drops "utm_foo", so
		// the slow path's lookup key differs from the fast path's
		// nil-policy key for the same URL.
		Policy: NewKeyPolicy(map[string]bool{"utm_foo": true}, nil, nil, nil, false, false, nil, false),
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, key api.Key, _ string) (*api.Object, error) {
			peerFetchCalls.Add(1)
			peerFetchKeys = append(peerFetchKeys, key)
			return nil, nil
		},
	})

	r := testCtx("GET", "http://example.com/policied?utm_foo=x")
	r.SetUserValue(api.OwnerMissContextKey, true)
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "from-origin", respBody(rr))
	assert.Equal(t, int32(1), peerFetchCalls.Load(),
		"hint from the nil-policy fast path must not suppress the policied route's peer RPC")
	assert.Equal(t, int32(1), originCalls.Load())
	if len(peerFetchKeys) == 1 {
		want := BuildKey(requestInfoFromURL("GET", "http://example.com/policied?utm_foo=x"),
			NewKeyPolicy(map[string]bool{"utm_foo": true}, nil, nil, nil, false, false, nil, false))
		assert.Equal(t, want, peerFetchKeys[0], "peer RPC must use the policied (stripped) key")
	}
}

// TestHandleCacheMiss_GateRejectHintSkipsPeerFetchOnNilPolicy pins the
// gate-rejection skip: when the H1 fast path asked the owner and its
// object failed the variant gate (transferred via
// api.OwnerGateRejectContextKey), a nil-policy slow path skips the
// duplicate peer RPC — the two gates are byte-identical for the same
// wire bytes, so the retry would be rejected again — and goes straight
// to origin.
func TestHandleCacheMiss_GateRejectHintSkipsPeerFetchOnNilPolicy(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	var peerFetchCalls, originCalls atomic.Int32
	originUpstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("from-origin"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   originUpstream,
		FastClient: &testFastClient{handler: originUpstream},
		Store:      store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			peerFetchCalls.Add(1)
			return nil, nil
		},
	})

	r := testCtx("GET", "http://example.com/gate-rejected")
	r.SetUserValue(api.OwnerGateRejectContextKey, true)
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "from-origin", respBody(rr))
	assert.Equal(t, int32(0), peerFetchCalls.Load(),
		"gate rejection must skip the deterministically-rejected duplicate peer RPC")
	assert.Equal(t, int32(1), originCalls.Load())
}

// TestHandleCacheMiss_GateRejectHintIgnoredWithKeyPolicy pins the
// gate-rejection hint's policy scope: on a policied route the slow
// path's gate computes a different VaryKey (query/header policy
// excluded from the variant key), so the identical-question argument
// does not hold and the peer RPC must run.
func TestHandleCacheMiss_GateRejectHintIgnoredWithKeyPolicy(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	var peerFetchCalls, originCalls atomic.Int32
	originUpstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("from-origin"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   originUpstream,
		FastClient: &testFastClient{handler: originUpstream},
		Store:      store,
		Policy:     NewKeyPolicy(map[string]bool{"utm_foo": true}, nil, nil, nil, false, false, nil, false),
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			peerFetchCalls.Add(1)
			return nil, nil
		},
	})

	r := testCtx("GET", "http://example.com/policied-gate?utm_foo=x")
	r.SetUserValue(api.OwnerGateRejectContextKey, true)
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "from-origin", respBody(rr))
	assert.Equal(t, int32(1), peerFetchCalls.Load(),
		"policied route's gate may differ from the nil-policy fast path's — retry must run")
	assert.Equal(t, int32(1), originCalls.Load())
}

// TestHandleCacheMiss_OwnerMissHintIgnoredWhenStaleObjectStored pins the
// hint's scope: with a stale object in the store (obj != nil) the slow
// path's peer question carries peerVaryAssertion(obj) — a different
// question than the fast path's plain "" — so the hint must not
// suppress the fetch.
func TestHandleCacheMiss_OwnerMissHintIgnoredWhenStaleObjectStored(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	url := "http://example.com/hinted-stale"
	key := BuildKey(requestInfoFromURL("GET", url), nil)
	stale := &api.Object{
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60"),
		Body:       []byte("stale-body"),
		BodySize:   10,
		StoredAt:   time.Now().Add(-2 * time.Minute),
		TTL:        60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), key, stale))

	var peerFetchCalls atomic.Int32
	h := NewHandler(HandlerConfig{
		Upstream: func(ctx *fasthttp.RequestCtx) {
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("from-origin"))
		},
		FastClient: &testFastClient{
			handler: func(ctx *fasthttp.RequestCtx) {
				ctx.Response.Header.Set(header.CacheControl, "max-age=60")
				ctx.SetStatusCode(200)
				_, _ = ctx.Write([]byte("from-origin"))
			},
		},
		Store: store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			peerFetchCalls.Add(1)
			return nil, nil // peer miss
		},
	})

	r := testCtx("GET", url)
	r.SetUserValue(api.OwnerMissContextKey, true)
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, int32(1), peerFetchCalls.Load(), "hint must not suppress the fetch when a stale object exists")
}

// TestHandleCacheMiss_NonOwnerDoesNotStoreOriginFetch pins the strong-mode
// owner-gated storage invariant: a non-owner that misses locally, misses
// peer-fetch, then fetches from origin must serve the response to the
// client but NOT store it locally. The object is forwarded to the owner
// via the write-to-owner RPC instead.
func TestHandleCacheMiss_NonOwnerDoesNotStoreOriginFetch(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	var originCalls atomic.Int32
	var peerPutCalls atomic.Int32
	var peerPutObj *api.Object
	originUpstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("from-origin"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   originUpstream,
		FastClient: &testFastClient{handler: originUpstream},
		Store:      store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			return nil, nil // peer miss
		},
		PeerPut: func(_ context.Context, _ api.PeerInfo, obj *api.Object) {
			peerPutCalls.Add(1)
			peerPutObj = obj
		},
	})

	r := testCtx("GET", "http://example.com/non-owner-origin")
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "from-origin", respBody(rr))
	assert.Equal(t, int32(1), originCalls.Load())

	// The non-owner must NOT have cached the object locally: a second
	// request must MISS again (peer-fetch miss → origin fetch).
	r2 := testCtx("GET", "http://example.com/non-owner-origin")
	rr2 := r2
	h.ServeRequest(rr2)
	assert.Equal(t, "MISS", respHeader(rr2, header.XCache))
	assert.Equal(t, int32(2), originCalls.Load(), "non-owner must re-fetch from origin (no local cache)")

	// Each origin-fetch must forward the object to the owner.
	assert.Equal(t, int32(2), peerPutCalls.Load(), "each origin fetch must fire a write-to-owner RPC")
	require.NotNil(t, peerPutObj)
	assert.Equal(t, "from-origin", string(peerPutObj.Body))
}

// TestHandleCacheMiss_NonOwnerDoesNotStorePeerFetch pins that a non-owner
// that peer-fetches an object from the owner serves it to the client but
// does NOT store it locally. Without this, the fleet cache is 3× redundant.
func TestHandleCacheMiss_NonOwnerDoesNotStorePeerFetch(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	var peerPutCalls atomic.Int32
	peerObj := &api.Object{
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60"),
		Body:       []byte("from-peer"),
		BodySize:   9,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	h := NewHandler(HandlerConfig{
		Upstream: func(ctx *fasthttp.RequestCtx) {
			t.Fatal("origin should not be called when peer fetch hits")
		},
		Store: store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			return peerObj, nil
		},
		PeerPut: func(_ context.Context, _ api.PeerInfo, _ *api.Object) {
			peerPutCalls.Add(1)
		},
	})

	r := testCtx("GET", "http://example.com/non-owner-peer")
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "from-peer", respBody(rr))

	// The non-owner must NOT have cached the object locally: a second
	// request must peer-fetch again, not HIT locally.
	r2 := testCtx("GET", "http://example.com/non-owner-peer")
	rr2 := r2
	h.ServeRequest(rr2)
	assert.Equal(t, "HIT", respHeader(rr2, header.XCache), "peer-fetched object should be served as HIT")
	assert.Equal(t, "peer", respSource(rr2), "second request should also come from peer")

	// Peer-fetch promotion must not trigger a write-to-owner RPC: the
	// object came FROM the owner, forwarding it back would be redundant.
	assert.Equal(t, int32(0), peerPutCalls.Load())
}

// TestHandleCacheMiss_OwnerStoresLocally pins that the owner node stores
// origin-fetched objects locally (the normal path). This guards against
// over-gating that would break the owner's own caching.
func TestHandleCacheMiss_OwnerStoresLocally(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	var peerPutCalls atomic.Int32
	ownerUpstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("owner-body"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   ownerUpstream,
		FastClient: &testFastClient{handler: ownerUpstream},
		Store:      store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "self:8080"}, true // local owner
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			t.Fatal("owner should not peer-fetch its own keys")
			return nil, nil
		},
		PeerPut: func(_ context.Context, _ api.PeerInfo, _ *api.Object) {
			peerPutCalls.Add(1)
		},
	})

	r := testCtx("GET", "http://example.com/owner-key")
	rr := r
	h.ServeRequest(rr)
	require.Equal(t, 200, respCode(rr))
	assert.Equal(t, "MISS", respHeader(rr, header.XCache))

	// The owner must have cached locally: second request is a HIT.
	r2 := testCtx("GET", "http://example.com/owner-key")
	rr2 := r2
	h.ServeRequest(rr2)
	assert.Equal(t, "HIT", respHeader(rr2, header.XCache))

	// The owner must not forward to itself via peerPut.
	assert.Equal(t, int32(0), peerPutCalls.Load())
}

// TestHandleCacheMiss_PeerFetchWrongVariant is the end-to-end regression for
// the production cross-market body incident: a strong-mode non-owner with a
// cold variant cache must not serve the owner's primary-key (Vary resolver)
// entry as if it were the requested variant. Before the gate, the owner
// returned the first market's body for a second market's request and the
// non-owner served it as a HIT (source "peer") without touching origin.
func TestHandleCacheMiss_PeerFetchWrongVariant(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})

	// The owner's store holds the fr variant under the primary key (the
	// pre-fix Vary resolver fill) and returns it for any fetch of that
	// primary key, regardless of the requesting variant.
	riFr := requestInfoFromHTTP("http://example.com/vary-peer", "/vary-peer",
		headerMap("X-Region", "fr"))
	frObj := &api.Object{
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.Vary, "X-Region"),
		Body:       []byte("market=fr"),
		BodySize:   9,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		VaryValue:  "X-Region",
		// VaryKey stamped at cache-fill time with the fr selecting set.
		VaryKey: BuildVaryKey("X-Region", riFr.Header, nil),
	}
	frObj.CacheControl = "max-age=60"

	var peerFetchVary atomic.Pointer[string]
	originUpstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.Vary, "X-Region")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("market=" + string(ctx.Request.Header.Peek("X-Region"))))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   originUpstream,
		FastClient: &testFastClient{handler: originUpstream},
		Store:      store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false // not local
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, varyKey string) (*api.Object, error) {
			peerFetchVary.Store(&varyKey)
			return frObj, nil
		},
	})

	// A cold non-owner requests the us market: the peer returns the fr
	// body; the handler must treat it as a miss and fetch from origin.
	rUs := testCtxWithHeader("GET", "http://example.com/vary-peer", "X-Region", "us")
	h.ServeRequest(rUs)
	require.Equal(t, "MISS", respHeader(rUs, header.XCache),
		"a peer fetch that returns another variant's body must be treated as a miss")
	require.Equal(t, "market=us", respBody(rUs),
		"the us request must be served the us body, not the fr peer body")
	require.NotNil(t, peerFetchVary.Load(), "peer fetch must have been attempted")
}

// TestHandleCacheMiss_PeerFetchMatchingVariantServes pins the positive case
// for the Vary gate: a peer object whose variant dimension matches the
// request's selecting headers is still served (no over-blocking).
func TestHandleCacheMiss_PeerFetchMatchingVariantServes(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	riFr := requestInfoFromHTTP("http://example.com/vary-peer-match", "/vary-peer-match",
		headerMap("X-Region", "fr"))
	frObj := &api.Object{
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.Vary, "X-Region"),
		Body:       []byte("market=fr"),
		BodySize:   9,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
		VaryValue:  "X-Region",
		// VaryKey stamped at cache-fill time with the fr selecting set —
		// identical to what the requesting node recomputes for its fr
		// request, so the peer hit must be served.
		VaryKey: BuildVaryKey("X-Region", riFr.Header, nil),
	}
	frObj.CacheControl = "max-age=60"
	h := NewHandler(HandlerConfig{
		Upstream: func(ctx *fasthttp.RequestCtx) {
			t.Fatal("origin must not be called when the peer returns the matching variant")
		},
		Store: store,
		OwnerFn: func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:8080"}, false
		},
		PeerFetch: func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			return frObj, nil
		},
	})

	r := testCtxWithHeader("GET", "http://example.com/vary-peer-match", "X-Region", "fr")
	h.ServeRequest(r)
	require.Equal(t, "HIT", respHeader(r, header.XCache))
	require.Equal(t, "peer", respSource(r))
	require.Equal(t, "market=fr", respBody(r))
}

func TestLookup_VaryVariantMiss(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.Vary, "Accept-Encoding")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body-" + string(ctx.Request.Header.Peek(header.AcceptEncoding))))
	})
	// Populate with gzip variant.
	r1 := testCtx("GET", "http://example.com/vary-miss")
	r1.Request.Header.Set(header.AcceptEncoding, "gzip")
	h.ServeRequest(r1)
	// Request with br — should miss (variant not found), then store.
	r2 := testCtx("GET", "http://example.com/vary-miss")
	r2.Request.Header.Set(header.AcceptEncoding, "br")
	rr2 := r2
	h.ServeRequest(rr2)
	assert.Equal(t, "MISS", respHeader(rr2, header.XCache))
}

func TestAppendCanonicalQueryString_Policy(t *testing.T) {
	t.Parallel()
	var buf [256]byte
	policy := NewKeyPolicy(nil, map[string]bool{"q": true}, nil, nil, false, false, nil, false)
	// "q=test&utm=x" → should strip utm, keep q.
	n := appendCanonicalQueryString(buf[:], 0, "q=test&utm=x", policy)
	result := string(buf[:n])
	assert.Contains(t, result, "q=test")
	assert.NotContains(t, result, "utm")
}

func TestAppendCanonicalQueryString_PercentEncoded(t *testing.T) {
	t.Parallel()
	var buf [256]byte
	n := appendCanonicalQueryString(buf[:], 0, "a=%31&b=2", nil)
	// Should produce sorted: a=1&b=2 (after percent-decode).
	result := string(buf[:n])
	assert.Contains(t, result, "a=")
	assert.Contains(t, result, "b=2")
}

func TestAppendCanonicalQueryString_MoreThan8Params(t *testing.T) {
	t.Parallel()
	var buf [512]byte
	raw := "a=1&b=2&c=3&d=4&e=5&f=6&g=7&h=8&i=9"
	n := appendCanonicalQueryString(buf[:], 0, raw, nil)
	require.Greater(t, n, 0)
}

func TestAppendCanonicalQuerySlowString_NilPolicy(t *testing.T) {
	t.Parallel()
	var buf [512]byte
	n := appendCanonicalQuerySlowString(buf[:], 0, "b=2&a=%31", nil)
	assert.Equal(t, "a=1&b=2", string(buf[:n]))
}

func TestAppendCanonicalQuerySlowString_Policy(t *testing.T) {
	t.Parallel()
	var buf [512]byte
	policy := NewKeyPolicy(nil, map[string]bool{"q": true}, nil, nil, false, false, nil, false)
	n := appendCanonicalQuerySlowString(buf[:], 0, "q=test&utm=x&fbclid=123", policy)
	result := string(buf[:n])
	assert.Contains(t, result, "q=test")
	assert.NotContains(t, result, "utm")
	assert.NotContains(t, result, "fbclid")
}

func TestTriggerBgRefresh_304Refresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
		defer store.Close(context.Background())
		orig304 := func(ctx *fasthttp.RequestCtx) {
			if string(ctx.Request.Header.Peek(header.IfNoneMatch)) != "" {
				ctx.Response.Header.Set(header.CacheControl, "max-age=120")
				ctx.SetStatusCode(304)
				return
			}
			calls.Add(1)
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("body"))
		}
		h := NewHandler(HandlerConfig{
			Upstream:            orig304,
			Store:               store,
			FastClient:          &testFastClient{handler: orig304},
			DefaultTTL:          60 * time.Second,
			RefreshBeforeExpiry: true,
			RefreshMargin:       6 * time.Second,
			RefreshTimeout:      5 * time.Second,
			RefreshConcurrency:  4,
			RefreshMinHits:      1,
			RouteName:           "test",
		})
		defer h.Close(context.Background())
		key := BuildKey(requestInfoFromURL("GET", "http://example.com/test"), nil)
		obj := &api.Object{
			Key:        key,
			StatusCode: 200,
			Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
			Body:       []byte("body"),
			BodySize:   4,
			StoredAt:   time.Now(),
			TTL:        60 * time.Second,
			ETag:       `"v1"`,
		}
		_ = h.store.Put(context.Background(), key, obj)
		h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
		h.scheduler.Schedule(key, time.Now().Add(50*time.Millisecond))
		synctest.Sleep(200 * time.Millisecond)
		updated, _, _ := h.store.Get(context.Background(), key)
		require.NotNil(t, updated)
		assert.Equal(t, 120*time.Second, updated.TTL)
	})
}

func TestTriggerBgRefresh_RateLimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
		defer store.Close(context.Background())
		orig304 := func(ctx *fasthttp.RequestCtx) {
			if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == `"v1"` {
				ctx.SetStatusCode(fasthttp.StatusNotModified)
				return
			}
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("body"))
		}
		h := NewHandler(HandlerConfig{
			Upstream:            orig304,
			Store:               store,
			FastClient:          &testFastClient{handler: orig304},
			DefaultTTL:          60 * time.Second,
			RefreshBeforeExpiry: true,
			RefreshMargin:       6 * time.Second,
			RefreshTimeout:      5 * time.Second,
			RefreshConcurrency:  4,
			RefreshMinHits:      1,
			RouteName:           "test",
		})
		defer h.Close(context.Background())
		h.refreshLimiter = newRefreshRateLimiter(0)
		key := BuildKey(requestInfoFromURL("GET", "http://example.com/test"), nil)
		obj := &api.Object{
			Key:        key,
			StatusCode: 200,
			Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
			Body:       []byte("body"),
			BodySize:   4,
			StoredAt:   time.Now(),
			TTL:        60 * time.Second,
			ETag:       `"v1"`,
		}
		_ = h.store.Put(context.Background(), key, obj)
		h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
		h.scheduler.Schedule(key, time.Now().Add(50*time.Millisecond))
		synctest.Sleep(200 * time.Millisecond)
		assert.Equal(t, 1, h.refreshRegistry.Len())
	})
}

func TestTriggerBgRefresh_SemaphoreFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
		defer store.Close(context.Background())
		orig304 := func(ctx *fasthttp.RequestCtx) {
			if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == `"v1"` {
				ctx.SetStatusCode(fasthttp.StatusNotModified)
				return
			}
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("body"))
		}
		h := NewHandler(HandlerConfig{
			Upstream:            orig304,
			Store:               store,
			FastClient:          &testFastClient{handler: orig304},
			DefaultTTL:          60 * time.Second,
			RefreshBeforeExpiry: true,
			RefreshMargin:       6 * time.Second,
			RefreshTimeout:      5 * time.Second,
			RefreshConcurrency:  4,
			RefreshMinHits:      1,
			RouteName:           "test",
		})
		defer h.Close(context.Background())
		for range cap(h.refreshSem) {
			h.refreshSem <- struct{}{}
		}
		key := BuildKey(requestInfoFromURL("GET", "http://example.com/test"), nil)
		obj := &api.Object{
			Key:        key,
			StatusCode: 200,
			Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
			Body:       []byte("body"),
			BodySize:   4,
			StoredAt:   time.Now(),
			TTL:        60 * time.Second,
			ETag:       `"v1"`,
		}
		_ = h.store.Put(context.Background(), key, obj)
		h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
		h.scheduler.Schedule(key, time.Now().Add(50*time.Millisecond))
		synctest.Sleep(200 * time.Millisecond)
		assert.Equal(t, 1, h.refreshRegistry.Len())
		for range cap(h.refreshSem) {
			<-h.refreshSem
		}
	})
}

func TestHeaderGuard_BypassWrite(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.ContentType, "text/html")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("bypass-body"))
	})
	r := testCtx("GET", "http://example.com/bypass-write")
	r.Request.Header.Set(header.CacheControl, "no-store")
	rr := r
	h.ServeRequest(rr)
	assert.Equal(t, "BYPASS", respHeader(rr, header.XCache))
	assert.Equal(t, "bypass-body", respBody(rr))
}

func TestPurge_WithVariants(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.Vary, "Accept-Encoding")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body-" + string(ctx.Request.Header.Peek(header.AcceptEncoding))))
	})
	r1 := testCtx("GET", "http://example.com/purge-var")
	r1.Request.Header.Set(header.AcceptEncoding, "gzip")
	h.ServeRequest(r1)
	r2 := testCtx("GET", "http://example.com/purge-var")
	r2.Request.Header.Set(header.AcceptEncoding, "br")
	h.ServeRequest(r2)
	key := BuildKey(requestInfoFromURL("GET", "http://example.com/purge-var"), nil)
	owned, err := h.Purge(context.Background(), key)
	require.NoError(t, err)
	require.True(t, owned)
	rr := testCtx("GET", "http://example.com/purge-var")
	h.ServeRequest(rr)
	assert.Equal(t, "MISS", respHeader(rr, header.XCache))
}

func TestPurge_NotOwned(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	key := BuildKey(requestInfoFromURL("GET", "http://example.com/"), nil)
	owned, err := h.Purge(context.Background(), key)
	require.NoError(t, err)
	require.False(t, owned)
}

func TestDoBackgroundRevalidate_DirectCall(t *testing.T) {
	t.Parallel()
	h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
		if string(ctx.Request.Header.Peek(header.IfNoneMatch)) != "" {
			ctx.Response.Header.Set(header.CacheControl, "max-age=120")
			ctx.SetStatusCode(304)
			return
		}
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	})
	url := "http://example.com/reval-direct"
	r := testCtx("GET", url)
	key := BuildKey(requestInfoFromCtx(r), nil)
	stale := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
		Body:       []byte("old"),
		BodySize:   3,
		StoredAt:   time.Now().Add(-10 * time.Second),
		TTL:        60 * time.Second,
		ETag:       `"v1"`,
	}
	_ = h.store.Put(context.Background(), key, stale)
	h.doBackgroundRevalidate(context.Background(), requestInfoFromCtx(r), key, stale)
	obj, _, _ := h.store.Get(context.Background(), key)
	require.NotNil(t, obj)
}

func TestTriggerBgRefresh_NotFound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
		defer store.Close(context.Background())
		orig304 := func(ctx *fasthttp.RequestCtx) {
			if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == `"v1"` {
				ctx.SetStatusCode(fasthttp.StatusNotModified)
				return
			}
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("body"))
		}
		h := NewHandler(HandlerConfig{
			Upstream:            orig304,
			Store:               store,
			FastClient:          &testFastClient{handler: orig304},
			DefaultTTL:          60 * time.Second,
			RefreshBeforeExpiry: true,
			RefreshMargin:       6 * time.Second,
			RefreshTimeout:      5 * time.Second,
			RefreshConcurrency:  4,
			RefreshMinHits:      1,
			RouteName:           "test",
		})
		defer h.Close(context.Background())
		key := testkey.Key(999)
		h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
		h.scheduler.Schedule(key, time.Now().Add(50*time.Millisecond))
		synctest.Sleep(200 * time.Millisecond)
		assert.Equal(t, 0, h.refreshRegistry.Len())
	})
}

func TestTriggerBgRefresh_StaleObject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
		defer store.Close(context.Background())
		orig304 := func(ctx *fasthttp.RequestCtx) {
			if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == `"v1"` {
				ctx.SetStatusCode(fasthttp.StatusNotModified)
				return
			}
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("body"))
		}
		h := NewHandler(HandlerConfig{
			Upstream:            orig304,
			Store:               store,
			FastClient:          &testFastClient{handler: orig304},
			DefaultTTL:          60 * time.Second,
			RefreshBeforeExpiry: true,
			RefreshMargin:       6 * time.Second,
			RefreshTimeout:      5 * time.Second,
			RefreshConcurrency:  4,
			RefreshMinHits:      1,
			RouteName:           "test",
		})
		defer h.Close(context.Background())
		key := BuildKey(requestInfoFromURL("GET", "http://example.com/test"), nil)
		obj := &api.Object{
			Key:        key,
			StatusCode: 200,
			Header:     headerMap(header.CacheControl, "max-age=1"),
			Body:       []byte("stale"),
			BodySize:   5,
			StoredAt:   time.Now().Add(-10 * time.Second),
			TTL:        time.Second,
		}
		_ = h.store.Put(context.Background(), key, obj)
		h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
		h.scheduler.Schedule(key, time.Now().Add(50*time.Millisecond))
		synctest.Sleep(200 * time.Millisecond)
		assert.Equal(t, 0, h.refreshRegistry.Len())
	})
}

func TestTriggerBgRefresh_FreshObject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
		defer store.Close(context.Background())
		orig304 := func(ctx *fasthttp.RequestCtx) {
			if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == `"v1"` {
				ctx.SetStatusCode(fasthttp.StatusNotModified)
				return
			}
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("body"))
		}
		h := NewHandler(HandlerConfig{
			Upstream:            orig304,
			Store:               store,
			FastClient:          &testFastClient{handler: orig304},
			DefaultTTL:          60 * time.Second,
			RefreshBeforeExpiry: true,
			RefreshMargin:       6 * time.Second,
			RefreshTimeout:      5 * time.Second,
			RefreshConcurrency:  4,
			RefreshMinHits:      1,
			RouteName:           "test",
		})
		defer h.Close(context.Background())
		key := BuildKey(requestInfoFromURL("GET", "http://example.com/test"), nil)
		obj := &api.Object{
			Key:        key,
			StatusCode: 200,
			Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
			Body:       []byte("fresh"),
			BodySize:   5,
			StoredAt:   time.Now(),
			TTL:        60 * time.Second,
			ETag:       `"v1"`,
		}
		_ = h.store.Put(context.Background(), key, obj)
		h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)
		h.scheduler.Schedule(key, time.Now().Add(50*time.Millisecond))
		synctest.Sleep(200 * time.Millisecond)
	})
}

func TestHeaderGuard_Write(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	// Create a bypass request to test headerGuard.
	r := testCtx("GET", "http://example.com/bypass")
	r.Request.Header.Set(header.CacheControl, "no-store")
	rr := r
	h.ServeRequest(rr)
	// The bypass path wraps the writer in headerGuard which sets X-Cache.
	assert.Equal(t, "BYPASS", respHeader(rr, header.XCache))
}

func TestResponseRecorder_WriteHeader(t *testing.T) {
	t.Skip("responseRecorder removed in fasthttp migration")
}

func TestResponseRecorder_Write(t *testing.T) {
	t.Skip("responseRecorder removed in fasthttp migration")
}

func TestFetchAndStoreStayinAlive_5xxFallback(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	orig304 := func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(503)
	}
	h := NewHandler(HandlerConfig{
		Upstream:    orig304,
		FastClient:  &testFastClient{handler: orig304},
		Store:       store,
		StayinAlive: true,
	})
	// Store a stale object manually.
	key := BuildKey(requestInfoFromURL("GET", "http://example.com/stayin5xx"), nil)
	stale := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=1, stale-while-revalidate=60", header.ETag, `"v1"`),
		Body:       []byte("stale-body"),
		BodySize:   9,
		StoredAt:   time.Now().Add(-10 * time.Second),
		TTL:        time.Second,
		ETag:       `"v1"`,
	}
	_ = store.Put(context.Background(), key, stale)
	// Call fetchAndStoreStayinAlive directly.
	r := testCtx("GET", "http://example.com/stayin5xx")
	ctx := r
	h.fetchAndStoreStayinAlive(ctx, key, key, stale, time.Now(), api.SourceHot, requestInfoFromCtx(ctx))
	assert.Equal(t, "STALE", string(ctx.Response.Header.Peek(header.XCache)))
	assert.Equal(t, "stale-body", string(ctx.Response.Body()))
}

func TestFetchAndStoreStayinAlive_ErrorFallback(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	orig304 := func(ctx *fasthttp.RequestCtx) {
		// Origin down: block until context cancelled (timeout).
		<-context.Background().Done()
	}
	h := NewHandler(HandlerConfig{
		Upstream:     orig304,
		FastClient:   &testFastClient{handler: orig304},
		Store:        store,
		StayinAlive:  true,
		FetchTimeout: 100 * time.Millisecond,
	})
	key := BuildKey(requestInfoFromURL("GET", "http://example.com/stayin-err"), nil)
	stale := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=1, stale-while-revalidate=60", header.ETag, `"v1"`),
		Body:       []byte("stale-body"),
		BodySize:   9,
		StoredAt:   time.Now().Add(-10 * time.Second),
		TTL:        time.Second,
		ETag:       `"v1"`,
	}
	_ = store.Put(context.Background(), key, stale)
	r := testCtx("GET", "http://example.com/stayin-err")
	ctx := r
	h.fetchAndStoreStayinAlive(ctx, key, key, stale, time.Now(), api.SourceHot, requestInfoFromCtx(ctx))
	assert.Equal(t, "STALE", string(ctx.Response.Header.Peek(header.XCache)))
}

func TestHandler_SyntheticTimeHitMiss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
		defer store.Close(context.Background())
		h := NewHandler(HandlerConfig{
			Upstream:   origin200("body"),
			FastClient: &testFastClient{handler: origin200("body")},
			Store:      store,
		})
		// First request: MISS, stores object with max-age=60.
		r1 := testCtx("GET", "http://example.com/synctime")
		rr1 := r1
		h.ServeRequest(rr1)
		require.Equal(t, "MISS", respHeader(rr1, header.XCache))

		// Advance synthetic clock by 30s — object still fresh.
		synctest.Sleep(30 * time.Second)
		r2 := testCtx("GET", "http://example.com/synctime")
		rr2 := r2
		h.ServeRequest(rr2)
		require.Equal(t, "HIT", respHeader(rr2, header.XCache))

		// Advance past TTL — object is stale, triggers revalidation.
		synctest.Sleep(40 * time.Second)
		r3 := testCtx("GET", "http://example.com/synctime")
		rr3 := r3
		h.ServeRequest(rr3)
		// Origin returns 200 with max-age=60, so it re-fetches (not HIT).
		assert.NotEqual(t, "HIT", respHeader(rr3, header.XCache))
	})
}

func TestHandler_SyntheticTimeBackgroundRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := storage.NewHotStore(storage.HotConfig{
			MaxBytes:  1 << 20,
			NumShards: 2,
		})
		defer store.Close(context.Background())
		upstream := func(ctx *fasthttp.RequestCtx) {
			if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == `"v1"` {
				ctx.Response.Header.Set(header.CacheControl, "max-age=120")
				ctx.SetStatusCode(fasthttp.StatusNotModified)
				return
			}
			ctx.Response.Header.Set(header.CacheControl, "max-age=60")
			ctx.Response.Header.Set(header.ETag, `"v1"`)
			ctx.SetStatusCode(200)
			_, _ = ctx.Write([]byte("body"))
		}
		h := NewHandler(HandlerConfig{
			Upstream:            upstream,
			FastClient:          &testFastClient{handler: upstream},
			Store:               store,
			Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
			DefaultTTL:          60 * time.Second,
			RefreshBeforeExpiry: true,
			RefreshMargin:       6 * time.Second,
			RefreshTimeout:      5 * time.Second,
			RefreshConcurrency:  4,
			RefreshMinHits:      1,
			RouteName:           "test",
		})
		defer h.Close(context.Background())

		key := BuildKey(requestInfoFromURL("GET", "http://example.com/test"), nil)
		obj := &api.Object{
			Key:        key,
			StatusCode: 200,
			Header:     headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`),
			Body:       []byte("body"),
			BodySize:   4,
			StoredAt:   time.Now(),
			TTL:        60 * time.Second,
			ETag:       `"v1"`,
		}
		_ = h.store.Put(context.Background(), key, obj)
		h.refreshRegistry.Register(key, requestInfoFromURL("GET", "http://example.com/test"), "", 0, nil)

		// Schedule refresh at now + 50ms and advance synthetic time.
		// synctest.Sleep advances the fake clock AND waits for all
		// goroutines to settle, so the background refresh completes
		// before we check the store.
		h.scheduler.Schedule(key, time.Now().Add(50*time.Millisecond))
		synctest.Sleep(200 * time.Millisecond)

		// The refresh should have completed (304 path updates TTL to 120s).
		updated, _, _ := h.store.Get(context.Background(), key)
		require.NotNil(t, updated)
		assert.Equal(t, 120*time.Second, updated.TTL)
	})
}

// ---------------------------------------------------------------------------
// SoftPurge tests
// ---------------------------------------------------------------------------

// TestSoftPurge_MarksObjectStale verifies that SoftPurge reduces the
// TTL to zero, making the object immediately stale while keeping it in
// the store (unlike Purge which deletes it).
func TestSoftPurge_MarksObjectStale(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600, stale-while-revalidate=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		_, _ = ctx.Write([]byte("cached-body"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	req := testCtx("GET", "http://example.com/soft-purge")
	h.ServeRequest(req)

	key := h.buildKey(req)
	obj, _, _ := store.Get(context.Background(), key)
	require.NotNil(t, obj)
	require.True(t, obj.Fresh(time.Now()), "object should be fresh before soft purge")

	owned, err := h.SoftPurge(context.Background(), key)
	require.NoError(t, err)
	require.True(t, owned)

	// Object must still be in the store (not deleted).
	obj2, _, _ := store.Get(context.Background(), key)
	require.NotNil(t, obj2, "object must still be in store after soft purge")
	// Object must now be stale (TTL reduced to zero).
	require.False(t, obj2.Fresh(time.Now()), "object should be stale after soft purge")
	// Object must be within the SWR window (servable while revalidating).
	require.True(t, obj2.StaleForSWR(time.Now()), "object should be in SWR window after soft purge")
	// Body must be preserved.
	require.Equal(t, "cached-body", string(obj2.Body))
}

// TestSoftPurge_UnknownKeyReturnsFalse verifies that SoftPurge on a key
// that was never cached returns owned=false with no error.
func TestSoftPurge_UnknownKeyReturnsFalse(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream: origin200("x"),
		Store:    store,
		Logger:   slog.Default(),
	})

	owned, err := h.SoftPurge(context.Background(), testkey.Key(999))
	require.NoError(t, err)
	require.False(t, owned, "should not own unknown key")
}

// TestSoftPurge_NoSWRFallsBackToDelete verifies that when an object has
// no stale-while-revalidate window, SoftPurge falls back to a hard delete
// (since the stale body would not be servable).
func TestSoftPurge_NoSWRFallsBackToDelete(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		_, _ = ctx.Write([]byte("no-swr"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	req := testCtx("GET", "http://example.com/no-swr")
	h.ServeRequest(req)

	key := h.buildKey(req)
	obj, _, _ := store.Get(context.Background(), key)
	require.NotNil(t, obj)
	require.Equal(t, time.Duration(0), obj.StaleWhileRevalidate)

	owned, err := h.SoftPurge(context.Background(), key)
	require.NoError(t, err)
	require.True(t, owned)

	// Object must be deleted (no SWR window to serve stale).
	obj2, _, _ := store.Get(context.Background(), key)
	require.Nil(t, obj2, "object should be deleted when no SWR window")
}

// TestSoftPurge_PreservesValidators verifies that ETag and Last-Modified
// are preserved after a soft purge, enabling conditional revalidation.
func TestSoftPurge_PreservesValidators(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600, stale-while-revalidate=60")
		ctx.Response.Header.Set(header.ETag, `"etag-123"`)
		ctx.Response.Header.Set(header.LastModified, "Mon, 01 Jan 2024 00:00:00 GMT")
		_, _ = ctx.Write([]byte("body"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	req := testCtx("GET", "http://example.com/validators")
	h.ServeRequest(req)

	key := h.buildKey(req)
	_, err := h.SoftPurge(context.Background(), key)
	require.NoError(t, err)

	obj, _, _ := store.Get(context.Background(), key)
	require.NotNil(t, obj)
	require.Equal(t, `"etag-123"`, obj.ETag, "ETag must be preserved")
	require.False(t, obj.LastModified.IsZero(), "LastModified must be preserved")
}

// TestSoftPurge_ServeStaleThenRevalidate verifies the end-to-end soft
// purge flow: after soft purge, the next request serves the stale body
// (STALE) and triggers a background revalidation.
func TestSoftPurge_ServeStaleThenRevalidate(t *testing.T) {
	t.Parallel()

	var originHits atomic.Int64
	orig := func(ctx *fasthttp.RequestCtx) {
		originHits.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600, stale-while-revalidate=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		_, _ = ctx.Write([]byte("original"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	req := testCtx("GET", "http://example.com/swr-flow")

	// First request: cache miss, fetches from origin.
	rr1 := req
	h.ServeRequest(rr1)
	require.Equal(t, "MISS", respHeader(rr1, header.XCache))
	require.Equal(t, int64(1), originHits.Load())

	key := h.buildKey(req)

	// Soft purge: mark the object stale.
	_, err := h.SoftPurge(context.Background(), key)
	require.NoError(t, err)

	// Second request: should serve stale body (STALE) from cache.
	rr2 := testCtx("GET", "http://example.com/swr-flow")
	h.ServeRequest(rr2)
	require.Equal(t, "STALE", respHeader(rr2, header.XCache), "should serve stale after soft purge")
	require.Equal(t, "original", respBody(rr2), "should serve the original cached body")

	// The background revalidation should have fetched from origin
	// (conditional request). Wait briefly for the background goroutine.
	// The origin should have been hit again for the revalidation.
	require.Eventually(t, func() bool {
		return originHits.Load() >= 2
	}, 2*time.Second, 10*time.Millisecond, "background revalidation should hit origin")
}

// TestSoftPurge_Variants verifies that SoftPurge marks all variants
// stale when soft-purging the primary key.
func TestSoftPurge_Variants(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600, stale-while-revalidate=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte(string(ctx.Request.Header.Peek("X-Test-Variant"))))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	reqA := testCtx("GET", "http://example.com/vary-sp")
	reqA.Request.Header.Set("X-Test-Variant", "a")
	h.ServeRequest(reqA)

	reqB := testCtx("GET", "http://example.com/vary-sp")
	reqB.Request.Header.Set("X-Test-Variant", "b")
	h.ServeRequest(reqB)

	primaryKey := h.buildKey(reqA)
	keyA := VariantKey(primaryKey, "X-Test-Variant", headerFromCtx(reqA), nil)
	keyB := VariantKey(primaryKey, "X-Test-Variant", headerFromCtx(reqB), nil)

	// All should be fresh.
	objA, _, _ := store.Get(context.Background(), keyA)
	require.NotNil(t, objA)
	require.True(t, objA.Fresh(time.Now()))
	objB, _, _ := store.Get(context.Background(), keyB)
	require.NotNil(t, objB)
	require.True(t, objB.Fresh(time.Now()))

	// Soft purge the primary key.
	owned, err := h.SoftPurge(context.Background(), primaryKey)
	require.NoError(t, err)
	require.True(t, owned)

	// All variants should be stale but still in the store.
	objA2, _, _ := store.Get(context.Background(), keyA)
	require.NotNil(t, objA2, "variant A should still be in store")
	require.False(t, objA2.Fresh(time.Now()), "variant A should be stale")
	require.True(t, objA2.StaleForSWR(time.Now()), "variant A should be in SWR window")

	objB2, _, _ := store.Get(context.Background(), keyB)
	require.NotNil(t, objB2, "variant B should still be in store")
	require.False(t, objB2.Fresh(time.Now()), "variant B should be stale")
	require.True(t, objB2.StaleForSWR(time.Now()), "variant B should be in SWR window")
}

// TestSoftPurge_AlreadyStaleObject verifies that soft-purging an
// already-stale object is a no-op that still returns owned=true.
func TestSoftPurge_AlreadyStaleObject(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	key := testkey.Key(42)
	obj := &api.Object{
		Key:                  key,
		StatusCode:           200,
		Header:               headerMap(header.CacheControl, "max-age=1, stale-while-revalidate=60", header.ETag, `"v1"`),
		Body:                 []byte("stale"),
		BodySize:             5,
		StoredAt:             time.Now().Add(-10 * time.Second),
		TTL:                  1 * time.Second,
		StaleWhileRevalidate: 60 * time.Second,
		ETag:                 `"v1"`,
	}
	require.NoError(t, store.Put(context.Background(), key, obj))
	require.False(t, obj.Fresh(time.Now()))

	h := NewHandler(HandlerConfig{
		Upstream: origin200("x"),
		Store:    store,
		Logger:   slog.Default(),
	})

	owned, err := h.SoftPurge(context.Background(), key)
	require.NoError(t, err)
	require.True(t, owned, "should own the stale object")

	// Object should still be in the store and still stale.
	obj2, _, _ := store.Get(context.Background(), key)
	require.NotNil(t, obj2)
	require.False(t, obj2.Fresh(time.Now()))
	require.True(t, obj2.StaleForSWR(time.Now()))
}

// TestSoftPurge_SIEOnlyNoSWR verifies that an object with only
// stale-if-error (no SWR) is still soft-purged (kept in store), since SIE
// allows serving the stale body when the origin returns an error.
func TestSoftPurge_SIEOnlyNoSWR(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	key := testkey.Key(77)
	obj := &api.Object{
		Key:          key,
		StatusCode:   200,
		Header:       headerMap(header.CacheControl, "max-age=3600, stale-if-error=60", header.ETag, `"v1"`),
		Body:         []byte("sie-only"),
		BodySize:     8,
		StoredAt:     time.Now(),
		TTL:          3600 * time.Second,
		StaleIfError: 60 * time.Second,
		ETag:         `"v1"`,
	}
	require.NoError(t, store.Put(context.Background(), key, obj))

	h := NewHandler(HandlerConfig{
		Upstream: origin200("x"),
		Store:    store,
		Logger:   slog.Default(),
	})

	owned, err := h.SoftPurge(context.Background(), key)
	require.NoError(t, err)
	require.True(t, owned)

	// SIE-only object should still be in the store and stale.
	obj2, _, _ := store.Get(context.Background(), key)
	require.NotNil(t, obj2, "SIE-only object should be kept in store (can serve stale on origin error)")
	require.False(t, obj2.Fresh(time.Now()), "object should be stale")
	require.True(t, obj2.StaleForSIE(time.Now()), "object should be in SIE window")
}

// TestSoftPurge_NoSWRAndNoSIE_FallsBackToDelete verifies that an object
// with neither stale-while-revalidate nor stale-if-error is hard-deleted
// by SoftPurge, since the stale body would never be servable.
func TestSoftPurge_NoSWRAndNoSIE_FallsBackToDelete(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	key := testkey.Key(88)
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.CacheControl, "max-age=3600", header.ETag, `"v1"`),
		Body:       []byte("no-grace"),
		BodySize:   8,
		StoredAt:   time.Now(),
		TTL:        3600 * time.Second,
		ETag:       `"v1"`,
	}
	require.NoError(t, store.Put(context.Background(), key, obj))

	h := NewHandler(HandlerConfig{
		Upstream: origin200("x"),
		Store:    store,
		Logger:   slog.Default(),
	})

	owned, err := h.SoftPurge(context.Background(), key)
	require.NoError(t, err)
	require.True(t, owned)

	obj2, _, _ := store.Get(context.Background(), key)
	require.Nil(t, obj2, "object with no SWR and no SIE should be deleted")
}

// errorOnPutStore wraps a real store but returns an error on Put.
type errorOnPutStore struct {
	storage.Store
	putErr error
}

func (s *errorOnPutStore) Put(_ context.Context, _ api.Key, _ *api.Object) error {
	return s.putErr
}

// TestSoftPurge_PutError verifies that SoftPurge returns the error when
// store.Put fails during the soft-purge operation.
func TestSoftPurge_PutError(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	key := testkey.Key(55)
	obj := &api.Object{
		Key:                  key,
		StatusCode:           200,
		Header:               headerMap(header.CacheControl, "max-age=3600, stale-while-revalidate=60", header.ETag, `"v1"`),
		Body:                 []byte("body"),
		BodySize:             4,
		StoredAt:             time.Now(),
		TTL:                  3600 * time.Second,
		StaleWhileRevalidate: 60 * time.Second,
		ETag:                 `"v1"`,
	}
	require.NoError(t, store.Put(context.Background(), key, obj))

	errStore := &errorOnPutStore{Store: store, putErr: errors.New("disk full")}
	h := NewHandler(HandlerConfig{
		Upstream: origin200("x"),
		Store:    errStore,
		Logger:   slog.Default(),
	})

	owned, err := h.SoftPurge(context.Background(), key)
	require.Error(t, err, "should return Put error")
	require.True(t, owned, "should still report owned=true since the key was found")
}

// TestSoftPurge_RefreshRegistryUnregistered verifies that when SoftPurge
// falls back to hard delete (no SWR/SIE), the refresh registry is also
// unregistered, preventing background refresh from resurrecting the key.
func TestSoftPurge_RefreshRegistryUnregistered(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		_, _ = ctx.Write([]byte("no-swr"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:            orig,
		FastClient:          &testFastClient{handler: orig},
		Store:               store,
		Logger:              slog.Default(),
		RefreshBeforeExpiry: true,
		RefreshMargin:       30 * time.Second,
	})

	req := testCtx("GET", "http://example.com/refresh-reg")
	h.ServeRequest(req)

	key := h.buildKey(req)
	require.NotNil(t, h.refreshRegistry)
	require.Equal(t, 1, h.refreshRegistry.Len(), "object should be registered for refresh")

	owned, err := h.SoftPurge(context.Background(), key)
	require.NoError(t, err)
	require.True(t, owned)

	require.Equal(t, 0, h.refreshRegistry.Len(), "refresh registry should be cleared after soft purge with hard delete")
}

// --- cache.key.include_headers (issue #632) ---

// TestIncludeHeaders_OriginNoVary is the acceptance test for
// cache.key.include_headers: a route whose policy includes
// Accept-Language, an origin that sends no Vary at all, must still
// store distinct variants per Accept-Language value — exactly as if
// the origin had sent "Vary: Accept-Language". A request without the
// header selects the empty-value variant (RFC 9111 Vary semantics),
// and list-value normalization collapses "en, FR" and "fr, en".
func TestIncludeHeaders_OriginNoVary(t *testing.T) {
	t.Parallel()
	var originCalls atomic.Int32
	upstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("lang=" + string(ctx.Request.Header.Peek(header.AcceptLanguage))))
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
		Policy:     NewKeyPolicy(nil, nil, nil, nil, false, false, []string{"Accept-Language"}, false),
	})

	serve := func(al string) *fasthttp.RequestCtx {
		ctx := testCtx("GET", "http://example.com/v")
		if al != "" {
			ctx.Request.Header.Set(header.AcceptLanguage, al)
		}
		h.ServeRequest(ctx)
		return ctx
	}

	// en and fr store distinct variants.
	rEn := serve("en")
	require.Equal(t, "MISS", respHeader(rEn, header.XCache))
	require.Equal(t, "lang=en", respBody(rEn))
	rFr := serve("fr")
	require.Equal(t, "MISS", respHeader(rFr, header.XCache))
	require.Equal(t, "lang=fr", respBody(rFr))

	// Each variant hits with its own body.
	rEn2 := serve("en")
	require.Equal(t, "HIT", respHeader(rEn2, header.XCache))
	require.Equal(t, "lang=en", respBody(rEn2))
	rFr2 := serve("fr")
	require.Equal(t, "HIT", respHeader(rFr2, header.XCache))
	require.Equal(t, "lang=fr", respBody(rFr2))

	// A request without the header selects the empty-value variant.
	rNone := serve("")
	require.Equal(t, "MISS", respHeader(rNone, header.XCache))
	require.Equal(t, "lang=", respBody(rNone))
	rNone2 := serve("")
	require.Equal(t, "HIT", respHeader(rNone2, header.XCache))
	require.Equal(t, "lang=", respBody(rNone2))

	// Accept-Language bucketing (plan §10): "en, FR" ties at top
	// weight, the bucket is the lexicographic winner ("en"), and the
	// outbound rewrite hands the origin the winner tag — so the
	// chain-spelling variants collapse onto the en bucket AND the
	// origin sees one spelling per bucket.
	rA := serve("en, FR")
	require.Equal(t, "HIT", respHeader(rA, header.XCache), `"en, FR" must hit the "en" bucket variant`)
	require.Equal(t, "lang=en", respBody(rA), "origin must receive the winner tag, not the raw chain")
	rB := serve("FR, en")
	require.Equal(t, "HIT", respHeader(rB, header.XCache), `"FR, en" must hit the same "en" bucket variant`)
	require.Equal(t, "lang=en", respBody(rB))
	// A distinct winner fills its own variant.
	rC := serve("de;q=1.0, fr;q=0.5")
	require.Equal(t, "MISS", respHeader(rC, header.XCache))
	require.Equal(t, "lang=de", respBody(rC))

	require.Equal(t, int32(4), originCalls.Load(), "en, fr, empty and en-FR variants fetch once each")
}

// TestIncludeHeaders_MixedWithOriginVary covers the union case: origin
// sends "Vary: Accept-Encoding" and the route includes Accept-Language —
// both fields key the variant.
func TestIncludeHeaders_MixedWithOriginVary(t *testing.T) {
	t.Parallel()
	var originCalls atomic.Int32
	upstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.Response.Header.Set(header.ETag, `"v1"`)
		ctx.Response.Header.Set(header.Vary, "Accept-Encoding")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("enc=" + string(ctx.Request.Header.Peek(header.AcceptEncoding)) +
			" lang=" + string(ctx.Request.Header.Peek(header.AcceptLanguage))))
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
		Policy:     NewKeyPolicy(nil, nil, nil, nil, false, false, []string{"Accept-Language"}, false),
	})

	serve := func(enc, lang string) *fasthttp.RequestCtx {
		ctx := testCtx("GET", "http://example.com/v")
		ctx.Request.Header.Set(header.AcceptEncoding, enc)
		if lang != "" {
			ctx.Request.Header.Set(header.AcceptLanguage, lang)
		}
		h.ServeRequest(ctx)
		return ctx
	}

	// (gzip, en) stores a variant.
	r1 := serve("gzip", "en")
	require.Equal(t, "MISS", respHeader(r1, header.XCache))
	// (gzip, fr) is a different variant: same Vary field, different
	// include field.
	r2 := serve("gzip", "fr")
	require.Equal(t, "MISS", respHeader(r2, header.XCache))
	require.Equal(t, "enc=gzip lang=fr", respBody(r2))
	// (gzip, en) hits.
	r3 := serve("gzip", "en")
	require.Equal(t, "HIT", respHeader(r3, header.XCache))
	require.Equal(t, "enc=gzip lang=en", respBody(r3))
	require.Equal(t, int32(2), originCalls.Load())
}

// TestIncludeHeaders_304RefreshKeepsUnion pins the 304 revalidation
// path: an object stored under an include-listed field must keep the
// union in VaryValue after revalidation, or the refreshed object would
// collapse onto the primary key and cross-variant contamination
// follows.
func TestIncludeHeaders_304RefreshKeepsUnion(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	h.policy = NewKeyPolicy(nil, nil, nil, nil, false, false, []string{"Accept-Language"}, false)

	// A stored object whose origin sent no Vary: the union is the
	// include list alone.
	storedHeader := headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`)
	stale := &api.Object{
		Key:        BuildKeyFromURL("http://example.com/test", nil),
		StatusCode: 200,
		Header:     storedHeader.Clone(),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now().Add(-time.Minute),
		TTL:        time.Minute,
		ETag:       `"v1"`,
		VaryValue:  "accept-language",
	}

	// 304 responses carry no Vary line at all.
	res := fetchResult{
		StatusCode: 304,
		Header:     fromHeaderMap(headerMap(header.ETag, `"v1"`, header.CacheControl, "max-age=60")),
	}
	frReq := requestInfoFromURL("GET", "http://example.com/test")
	frReq.Header.Set(header.AcceptLanguage, "fr")
	refreshed := h.refreshFrom304(stale, res, frReq, time.Now())
	require.Equal(t, "accept-language", refreshed.VaryValue,
		"a 304 without Vary must not drop the include_headers union from VaryValue")
	require.Equal(t, BuildVaryKey("accept-language", frReq.Header, nil), refreshed.VaryKey,
		"VaryValue and VaryKey must stay a matching pair across revalidation")

	// And a 304 that re-sends a partial Vary keeps the union too.
	res2 := fetchResult{
		StatusCode: 304,
		Header:     fromHeaderMap(headerMap(header.ETag, `"v1"`, header.Vary, "Accept-Encoding")),
	}
	refreshed2 := h.refreshFrom304(stale, res2, frReq, time.Now())
	require.Equal(t, "accept-encoding, accept-language", refreshed2.VaryValue)
	require.Equal(t, BuildVaryKey("accept-encoding, accept-language", frReq.Header, nil), refreshed2.VaryKey,
		"a 304 that changes Vary must recompute VaryKey from the new union, or the peer gates reject the pair")
}

// TestIncludeHeaders_304VaryStarFailsSafe pins the one path where a
// union can contain "*": a 304 runs before any cacheability gate, and
// MergeHeaders304 copies its Vary lines wholesale, so a "Vary: *"
// 304 over an include-keyed object produces a "*" union in VaryValue.
// refreshFrom304 must then blank VaryKey — the pair stays consistent
// and every variant-key constructor treats the object as unkeyable,
// so the damage is failed hits, never a cross-variant body.
func TestIncludeHeaders_304VaryStarFailsSafe(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	h.policy = NewKeyPolicy(nil, nil, nil, nil, false, false, []string{"Accept-Language"}, false)

	storedHeader := headerMap(header.CacheControl, "max-age=60", header.ETag, `"v1"`)
	stale := &api.Object{
		Key:        BuildKeyFromURL("http://example.com/test", nil),
		StatusCode: 200,
		Header:     storedHeader.Clone(),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   time.Now().Add(-time.Minute),
		TTL:        time.Minute,
		ETag:       `"v1"`,
		VaryValue:  "accept-language",
		VaryKey:    BuildVaryKey("accept-language", headerMap(header.AcceptLanguage, "fr"), nil),
	}

	res := fetchResult{
		StatusCode: 304,
		Header:     fromHeaderMap(headerMap(header.ETag, `"v1"`, header.Vary, "*")),
	}
	refreshed := h.refreshFrom304(stale, res, requestInfoFromURL("GET", "http://example.com/test"), time.Now())
	require.Equal(t, "*, accept-language", refreshed.VaryValue,
		"a 304's Vary: * merges into the union — the one documented '*' path")
	require.Empty(t, refreshed.VaryKey,
		"a '*' union must blank VaryKey so the pair never lies to the peer gates")
}

// TestIncludeHeaders_PeerVaryGateParity mirrors
// TestPeerVaryGateHeaderParity for include-keyed variants: the owner
// stores the object with the union in VaryValue and hashes it into
// VaryKey from its view of the wire bytes, while the requester-side
// gate recomputes BuildVaryKey over the stored VaryValue from its own
// view. Parity — the two views must produce identical Vary keys for
// the same wire bytes — is what makes the include-keyed variant gate
// resolve instead of rejecting every peer hit.
func TestIncludeHeaders_PeerVaryGateParity(t *testing.T) {
	t.Parallel()
	policy := NewKeyPolicy(nil, nil, nil, nil, false, false, []string{"Accept-Language", "X-Region"}, false)

	wire := "GET /v HTTP/1.1\r\nHost: example.com\r\nAccept-Language: fr\r\nX-Region: US\r\n\r\n"

	// The requester's view: the request head parsed by the h1parser
	// (the production header stage via the test bridge), the same way
	// a fast-path peer request materializes its headers.
	var scratch api.RawRequest
	require.NoError(t, h1parser.ParseHeadersForTest([]byte(wire), &scratch))
	rawView := reqHeaderMapFromRaw(&scratch)

	// The owner's view: the same wire bytes re-parsed by fasthttp —
	// handleFallThrough replays the head through Request.Read, so the
	// owner-side BuildVaryKey (buildObject, refreshFrom304) sees this
	// map.
	var rctx fasthttp.RequestCtx
	require.NoError(t, rctx.Request.Read(bufio.NewReader(strings.NewReader(wire))))
	fastView := headerFromCtx(&rctx)

	// An object stored with the union as VaryValue: origin sent
	// "Vary: Accept-Encoding", include list contributed the rest.
	varyValue := effectiveVary(headerMap(header.Vary, "Accept-Encoding"), policy)
	require.Equal(t, "accept-encoding, accept-language, x-region", varyValue)

	// The owner's stored VaryKey (buildObject) vs the requester-side
	// gate's recomputation: identical wire bytes must produce
	// identical keys from both header views.
	ownerVK := BuildVaryKey(varyValue, fastView, nil)
	gateVK := BuildVaryKey(varyValue, rawView, nil)
	require.Equal(t, ownerVK, gateVK,
		"owner (fasthttp view) and requester (h1parser raw view) must compute identical Vary keys for the same wire bytes")

	// A different Accept-Language must NOT match the stored VaryKey —
	// the cross-variant body-swap guard.
	otherWire := "GET /v HTTP/1.1\r\nHost: example.com\r\nAccept-Language: en\r\nX-Region: US\r\n\r\n"
	var other fasthttp.RequestCtx
	require.NoError(t, other.Request.Read(bufio.NewReader(strings.NewReader(otherWire))))
	otherVK := BuildVaryKey(varyValue, headerFromCtx(&other), nil)
	require.NotEqual(t, ownerVK, otherVK, "a different include-listed header value must fail the peer gate")
}

func TestHandler_StatusTTL(t *testing.T) {
	t.Parallel()
	newStatusHandler := func(neg *StatusTTL, upstream fasthttp.RequestHandler) *Handler {
		t.Helper()
		return NewHandler(HandlerConfig{
			Upstream:   upstream,
			FastClient: &testFastClient{handler: upstream},
			Store:      storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2}),
			Negative:   neg,
		})
	}
	t.Run("range_caches_503", func(t *testing.T) {
		t.Parallel()
		var originCalls int
		upstream := func(ctx *fasthttp.RequestCtx) {
			originCalls++
			ctx.SetStatusCode(503)
			_, _ = ctx.Write([]byte("overloaded"))
		}
		h := newStatusHandler(mustStatusTTL(t, map[string]time.Duration{"5xx": 10 * time.Second}), upstream)
		rr := testCtx("GET", "http://example.com/flaky")
		h.ServeRequest(rr)
		require.Equal(t, 503, respCode(rr))
		require.Equal(t, "MISS", respHeader(rr, header.XCache))

		rr2 := testCtx("GET", "http://example.com/flaky")
		h.ServeRequest(rr2)
		require.Equal(t, "HIT", respHeader(rr2, header.XCache))
		require.Equal(t, 1, originCalls)
	})

	t.Run("explicit_zero_blocks_even_with_legacy_ttl", func(t *testing.T) {
		t.Parallel()
		var originCalls int
		upstream := func(ctx *fasthttp.RequestCtx) {
			originCalls++
			ctx.SetStatusCode(404)
		}
		h := newStatusHandler(mustStatusTTL(t, map[string]time.Duration{"404": 0}), upstream)
		rr := testCtx("GET", "http://example.com/missing")
		h.ServeRequest(rr)
		require.Equal(t, 404, respCode(rr))
		rr2 := testCtx("GET", "http://example.com/missing")
		h.ServeRequest(rr2)
		require.Equal(t, "MISS", respHeader(rr2, header.XCache))
		require.Equal(t, 2, originCalls)
	})

	t.Run("scalar_shorthand_caches_404", func(t *testing.T) {
		t.Parallel()
		var originCalls int
		upstream := func(ctx *fasthttp.RequestCtx) {
			originCalls++
			ctx.SetStatusCode(404)
		}
		// negative_ttl: 30s decodes to the default error set.
		h := newStatusHandler(mustStatusTTL(t, api.DefaultNegTTLMap(30*time.Second)), upstream)
		rr := testCtx("GET", "http://example.com/missing")
		h.ServeRequest(rr)
		rr2 := testCtx("GET", "http://example.com/missing")
		h.ServeRequest(rr2)
		require.Equal(t, "HIT", respHeader(rr2, header.XCache))
		require.Equal(t, 1, originCalls)
	})
	t.Run("no_policy_never_caches_404", func(t *testing.T) {
		t.Parallel()
		var originCalls int
		upstream := func(ctx *fasthttp.RequestCtx) {
			originCalls++
			ctx.SetStatusCode(404)
		}
		h := newStatusHandler(mustStatusTTL(t, nil), upstream)
		rr := testCtx("GET", "http://example.com/missing")
		h.ServeRequest(rr)
		rr2 := testCtx("GET", "http://example.com/missing")
		h.ServeRequest(rr2)
		require.Equal(t, "MISS", respHeader(rr2, header.XCache))
		require.Equal(t, 2, originCalls)
	})
}

// --- cache.key.include_host: false (host-agnostic keys) ---

// TestExcludeHost_TwoHostsShareEntry is the end-to-end acceptance test
// for include_host: false: two requests differing only in Host share
// one stored entry — the second host's request is a HIT on the first
// host's fill, and the origin sees exactly one fetch. The stored
// X-Bouine-Host metadata keeps the filler's host (the value ban
// predicates match), pinned below.
func TestExcludeHost_TwoHostsShareEntry(t *testing.T) {
	t.Parallel()
	var originCalls atomic.Int32
	upstream := func(ctx *fasthttp.RequestCtx) {
		originCalls.Add(1)
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("body"))
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
		Policy:     NewKeyPolicy(nil, nil, nil, nil, false, false, nil, true),
	})

	serve := func(url string) *fasthttp.RequestCtx {
		ctx := testCtx("GET", url)
		h.ServeRequest(ctx)
		return ctx
	}

	r1 := serve("http://internal.example.com/p?q=1")
	require.Equal(t, "MISS", respHeader(r1, header.XCache))
	r2 := serve("http://public.example.com/p?q=1")
	require.Equal(t, "HIT", respHeader(r2, header.XCache),
		"a request under a different Host must hit the entry the first Host filled")
	require.Equal(t, "body", respBody(r2))
	require.Equal(t, int32(1), originCalls.Load(), "one entry means one origin fetch")

	// The stored metadata keeps the filler's host — what ban predicates
	// see. Fetch it via the handler's own key computation.
	key := BuildKeyFromURL("http://internal.example.com/p?q=1",
		NewKeyPolicy(nil, nil, nil, nil, false, false, nil, true))
	obj, src, err := store.Get(t.Context(), key)
	require.NoError(t, err)
	require.NotNil(t, obj)
	require.Equal(t, api.SourceHot, src)
	require.Equal(t, "internal.example.com", obj.Header.Get(header.XBouineHost),
		"X-Bouine-Host records the filler's host, not the requester's")

	// Default (host-keyed) routes on the same handler pair still split.
	// A nil-policy handler over the same store keeps two entries.
	hDefault := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      store,
	})
	d1 := testCtx("GET", "http://internal.example.com/other")
	hDefault.ServeRequest(d1)
	d2 := testCtx("GET", "http://public.example.com/other")
	hDefault.ServeRequest(d2)
	require.Equal(t, "MISS", respHeader(d2, header.XCache), "nil policy keeps host in the key")
}

// TestExcludeHost_HostStillForwarded pins that only key computation
// changes: the origin-bound request carries the client's original
// Host, so an upstream that *is* host-sensitive still sees correct
// input (it is the operator's contract that it isn't).
func TestExcludeHost_HostStillForwarded(t *testing.T) {
	t.Parallel()
	var seenHost atomic.Value
	upstream := func(ctx *fasthttp.RequestCtx) {
		seenHost.Store(string(ctx.Host()))
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte("b"))
	}
	h := NewHandler(HandlerConfig{
		Upstream:   upstream,
		FastClient: &testFastClient{handler: upstream},
		Store:      storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2}),
		Policy:     NewKeyPolicy(nil, nil, nil, nil, false, false, nil, true),
	})
	ctx := testCtx("GET", "http://kept.example.com/x")
	h.ServeRequest(ctx)
	require.Equal(t, "kept.example.com", seenHost.Load().(string),
		"include_host: false must not rewrite the origin-bound Host")
}

// TestHandler_PurgeDeletesPeerPutVariants pins the ADR-0068 purge
// reachability fix (issue #824): a variant that lands on the owner via
// the write-to-owner RPC (StoreFromPeer) must be tracked in the
// primary's variant set, so a cluster-wide URL purge deletes it too.
// Before the fix the owner never tracked peer-put variants — the fill
// ran on another node — and the purge left them live.
func TestHandler_PurgeDeletesPeerPutVariants(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte("peer-variant-body"))
	}

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
	})

	req := testCtx("GET", "http://example.com/vary")
	req.Request.Header.Set("X-Test-Variant", "peer")
	primaryKey := h.buildKey(req)
	hdr := headerFromCtx(req)
	varyKey := BuildVaryKey("X-Test-Variant", hdr, nil)
	variantKey := VariantKey(primaryKey, "X-Test-Variant", hdr, nil)

	obj := &api.Object{
		Key:        variantKey,
		VaryKey:    varyKey,
		VaryValue:  "X-Test-Variant",
		PairedKey:  primaryKey,
		StatusCode: 200,
		TTL:        time.Hour,
		StoredAt:   time.Now(),
		Header:     header.Map{},
	}
	h.StoreFromPeer(context.Background(), obj)

	// A second variant of the same primary arrives on a later peer-put.
	// This is where the purge hole lived: the registration probe saw no
	// local primary (the resolver lives on the primary's owner, a
	// different node), read the set as a stale incarnation, and wiped
	// the first variant out of the set — leaving it invisible to the
	// cluster-wide URL purge.
	objB := &api.Object{
		Key:        variantKey,
		VaryKey:    varyKey,
		VaryValue:  "X-Test-Variant",
		PairedKey:  primaryKey,
		StatusCode: 200,
		TTL:        time.Hour,
		StoredAt:   time.Now(),
		Header:     header.Map{},
	}
	objB.Key[0] ^= 0xFF
	h.StoreFromPeer(context.Background(), objB)

	// Registration precondition: BOTH peer-put variants must be tracked
	// under the primary key even though this handler holds no primary.
	h.variantMu.Lock()
	tracked := len(h.variantSets[primaryKey])
	h.variantMu.Unlock()
	require.Equal(t, 2, tracked, "both peer-put variants must be registered under their primary key")

	owned, err := h.Purge(context.Background(), primaryKey)
	require.NoError(t, err)
	require.True(t, owned, "purge must own the key with tracked peer-put variants")

	if obj2, _, _ := store.Get(context.Background(), variantKey); obj2 != nil {
		t.Fatal("peer-put variant still in store after Purge")
	}
	if obj2, _, _ := store.Get(context.Background(), objB.Key); obj2 != nil {
		t.Fatal("second peer-put variant still in store after Purge")
	}
}

// TestHandler_PurgeDeletesPeerPutVariantsPastCap pins the second half of
// ADR-0068's purge-reachability fix: peer-put registration ALWAYS
// succeeds, including past the MaxVariants cap. PeerPutHandler.Handle
// stores the object before the registration callback runs, so a
// refused registration would leave a stored-but-untracked variant —
// servable via the two-step resolution, invisible to the cluster-wide
// URL purge (RFC 9111 §4.4). Before the fix, StoreFromPeer discarded
// the reservation result and a past-cap variant fell through exactly
// that hole. Local fills keep the cap as a storage refusal (pinned by
// TestMaxVariants_CapIsEnforced); only the peer-put path tracks past
// it, because only there the store is already fait accompli.
func TestHandler_PurgeDeletesPeerPutVariantsPastCap(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	h := NewHandler(HandlerConfig{
		Upstream:    func(ctx *fasthttp.RequestCtx) {},
		Store:       store,
		Logger:      slog.Default(),
		MaxVariants: 2, // three peer-put variants must exceed it
	})

	req := testCtx("GET", "http://example.com/cap")
	primaryKey := h.buildKey(req)
	hdr := headerFromCtx(req)
	varyKey := BuildVaryKey("X-Test-Variant", hdr, nil)

	keys := make([]api.Key, 3)
	for i := range keys {
		variantKey := VariantKey(primaryKey, "X-Test-Variant", hdr, nil)
		variantKey[15] = byte(i) //nolint:gosec // loop index < 3
		keys[i] = variantKey
		h.StoreFromPeer(context.Background(), &api.Object{
			Key:        variantKey,
			VaryKey:    varyKey,
			VaryValue:  "X-Test-Variant",
			PairedKey:  primaryKey,
			StatusCode: 200,
			TTL:        time.Hour,
			StoredAt:   time.Now(),
			Header:     header.Map{},
		})
	}

	h.variantMu.Lock()
	tracked := len(h.variantSets[primaryKey])
	h.variantMu.Unlock()
	require.Equal(t, 3, tracked,
		"all three peer-put variants must be tracked even past the MaxVariants cap of 2")

	owned, err := h.Purge(context.Background(), primaryKey)
	require.NoError(t, err)
	require.True(t, owned)

	for i, k := range keys {
		if obj, _, _ := store.Get(context.Background(), k); obj != nil {
			t.Fatalf("past-cap peer-put variant %d still in store after Purge", i)
		}
	}
}

// TestReserveVariantSlot_ClusterReconcileKeepsLiveVariants pins the
// ADR-0068 cluster-mode reconciliation semantics that the past-cap e2e
// (TestStrong_PurgePeerPutVariantsPastCap) caught being wrong: on a
// node that stores a primary's VARIANTS but not the PRIMARY itself
// (the ring assigns them independently), a later local fill must not
// wipe the variant set wholesale — the stored, purge-trackable variants
// would become untracked and survive a cluster-wide URL purge. Only
// variants gone from the local store may be pruned. Single-node mode
// keeps the wholesale wipe (an absent primary there really does retire
// the whole set) — pinned by TestMaxVariants_PrimaryKeyEvictionResetsSet.
func TestReserveVariantSlot_ClusterReconcileKeepsLiveVariants(t *testing.T) {
	t.Parallel()

	orig := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, "X-Test-Variant")
		_, _ = ctx.Write([]byte("body"))
	}
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	remoteOwner := func(api.Key) (api.PeerInfo, bool) {
		return api.PeerInfo{Addr: "owner:1"}, false
	}
	h := NewHandler(HandlerConfig{
		Upstream:   orig,
		FastClient: &testFastClient{handler: orig},
		Store:      store,
		Logger:     slog.Default(),
		OwnerFn:    remoteOwner,
	})

	req := testCtx("GET", "http://example.com/reconcile")
	req.Request.Header.Set("X-Test-Variant", "a")
	primaryKey := h.buildKey(req)
	hdr := headerFromCtx(req)
	liveA := VariantKey(primaryKey, "X-Test-Variant", hdr, nil)
	liveB := VariantKey(primaryKey, "X-Test-Variant", hdr, nil)
	liveB[15] ^= 0xFF
	dead := VariantKey(primaryKey, "X-Test-Variant", hdr, nil)
	dead[15] ^= 0xAA

	// Two variants LIVE in this node's store (it owns their keys), one
	// set entry stale (its variant was evicted). The primary is NOT
	// stored here — this node is not the primary's owner.
	objA := &api.Object{Key: liveA, StatusCode: 200, TTL: time.Hour, StoredAt: time.Now(), Header: header.Map{}}
	require.NoError(t, store.Put(context.Background(), liveA, objA))
	objB := &api.Object{Key: liveB, StatusCode: 200, TTL: time.Hour, StoredAt: time.Now(), Header: header.Map{}}
	require.NoError(t, store.Put(context.Background(), liveB, objB))

	h.variantMu.Lock()
	h.variantSets[primaryKey] = map[api.Key]struct{}{liveA: {}, liveB: {}, dead: {}}
	h.variantMu.Unlock()

	// A local fill for a fourth variant triggers the reconciliation.
	// The primary is absent locally, but the two LIVE variants must
	// survive the sweep; only the dead entry goes.
	fourth := VariantKey(primaryKey, "X-Test-Variant", hdr, nil)
	fourth[15] ^= 0x55
	require.True(t, h.reserveVariantSlot(context.Background(), primaryKey, fourth))

	h.variantMu.Lock()
	set := h.variantSets[primaryKey]
	h.variantMu.Unlock()
	require.Contains(t, set, liveA, "a live stored variant must stay purge-tracked in cluster mode")
	require.Contains(t, set, liveB, "a live stored variant must stay purge-tracked in cluster mode")
	require.NotContains(t, set, dead, "an evicted variant must be pruned")
	require.Contains(t, set, fourth)
}

// TestReserveVariantSlot_ConcurrentReconcileNoMapRace is the regression
// test for issue #880: on a cluster-mode node that stores a primary's
// VARIANTS but not the PRIMARY (the ring assigns their owners
// independently), every local fill runs reconcileStaleIncarnation, which
// releases variantMu around the store probes. Before the fix it
// iterated the live variant set with the lock released — and SoftPurge
// did the same — while concurrent fills registered variants under the
// lock; Go raises an unrecoverable "concurrent map iteration and map
// write" fatal there, killing the process. This stress loop runs the
// production melee (fills + soft purges on the same primary) and must
// stay silent under -race.
func TestReserveVariantSlot_ConcurrentReconcileNoMapRace(t *testing.T) {
	t.Parallel()

	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 4 << 20})
	remoteOwner := func(api.Key) (api.PeerInfo, bool) {
		return api.PeerInfo{Addr: "owner:1"}, false
	}
	h := NewHandler(HandlerConfig{
		Upstream:    func(ctx *fasthttp.RequestCtx) {},
		FastClient:  &testFastClient{handler: func(ctx *fasthttp.RequestCtx) {}},
		Store:       store,
		Logger:      slog.Default(),
		OwnerFn:     remoteOwner,
		MaxVariants: 64,
	})

	req := testCtx("GET", "http://example.com/race")
	primaryKey := h.buildKey(req)
	hdr := headerFromCtx(req)

	// The primary is NOT in the local store (this node is not its
	// owner) but the variant set is non-empty with LIVE entries, so
	// every local fill takes the reconciliation path and every soft
	// purge sweeps the same set.
	const live = 24
	tracked := make([]api.Key, 0, live)
	for i := range live {
		k := VariantKey(primaryKey, "X-Test-Variant", hdr, nil)
		k[15] ^= byte(i + 1)
		require.NoError(t, store.Put(context.Background(), k, &api.Object{
			Key: k, StatusCode: 200, TTL: time.Hour,
			StoredAt: time.Now(), Header: header.Map{},
		}))
		tracked = append(tracked, k)
	}
	h.variantMu.Lock()
	h.variantSets[primaryKey] = map[api.Key]struct{}{}
	for _, k := range tracked {
		h.variantSets[primaryKey][k] = struct{}{}
	}
	h.variantMu.Unlock()

	const goroutines = 8
	const rounds = 64
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := range rounds {
				// Fresh variant key per round: not yet in the set, so
				// the fill registers it (a map write) under the lock.
				fresh := VariantKey(primaryKey, "X-Test-Variant", hdr, nil)
				fresh[15] ^= byte(100 + g*rounds + r)
				h.reserveVariantSlot(context.Background(), primaryKey, fresh)
				h.SoftPurge(context.Background(), primaryKey)
			}
		}()
	}
	wg.Wait()

	h.variantMu.Lock()
	set := h.variantSets[primaryKey]
	h.variantMu.Unlock()
	require.NotNil(t, set, "the variant set must survive the concurrent fills and soft purges")
}

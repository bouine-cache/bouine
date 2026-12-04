package cache

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// TestHandler_PostResponseStoredUnderRFC7231 pins which unsafe-method
// responses are stored under the GET key (RFC 7231 §9.3.3): only a
// cacheable 200 to a POST that carries explicit freshness and names the
// request URI in Content-Location.
func TestHandler_PostResponseStoredUnderRFC7231(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		maxObjectSize int64
		method        string
		target        string
		status        int
		respHeader    map[string]string
		reqHeader     [2]string
		stored        bool
	}{
		{
			name:          "body over max_object_size",
			maxObjectSize: 8,
			method:        fasthttp.MethodPost,
			target:        "http://example.com/res",
			status:        fasthttp.StatusOK,
			respHeader:    map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/res"},
		},
		{
			name:       "request asking nothing be stored",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/res"},
			reqHeader:  [2]string{header.CacheControl, "no-store"},
		},
		{
			name:       "max-age and matching location",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/res"},
			stored:     true,
		},
		{
			name:       "absolute matching location",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "http://example.com/res"},
			stored:     true,
		},
		{
			name:       "Expires instead of max-age",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.Expires: "Fri, 04 Dec 2098 13:00:00 GMT", header.ContentLocation: "/res"},
			stored:     true,
		},
		{
			name:       "s-maxage only",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "s-maxage=60", header.ContentLocation: "/res"},
			stored:     true,
		},
		{
			name:       "authorized request with public",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "public, max-age=60", header.ContentLocation: "/res"},
			reqHeader:  [2]string{header.Authorization, "Bearer a"},
			stored:     true,
		},
		{
			name:       "no Content-Location",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60"},
		},
		{
			name:       "location names another path",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/other"},
		},
		{
			name:       "location names another host",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "http://other.example/res"},
		},
		{
			name:       "location names another query",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res?x=1",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/res?y=2"},
		},
		{
			name:       "unparseable location",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "http://[::1"},
		},
		{
			name:       "no explicit freshness",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.LastModified: "Fri, 04 Dec 2026 12:00:00 GMT", header.ContentLocation: "/res"},
		},
		{
			name:       "invalid Expires",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.Expires: "soon", header.ContentLocation: "/res"},
		},
		{
			name:       "no-store despite matching location",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "no-store, max-age=60", header.ContentLocation: "/res"},
		},
		{
			name:       "private despite matching location",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "private, max-age=60", header.ContentLocation: "/res"},
		},
		{
			name:       "Vary star despite matching location",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/res", header.Vary: "*"},
		},
		{
			name:       "CDN-Cache-Control no-store despite max-age",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.CDNCacheControl: "no-store", header.ContentLocation: "/res"},
		},
		{
			name:       "authorized request without public",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/res"},
			reqHeader:  [2]string{header.Authorization, "Bearer a"},
		},
		{
			name:       "Set-Cookie despite matching location",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/res", header.SetCookie: "sid=a"},
		},
		{
			name:       "201 despite matching location",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusCreated,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/res"},
		},
		{
			name:       "304",
			method:     fasthttp.MethodPost,
			target:     "http://example.com/res",
			status:     fasthttp.StatusNotModified,
			respHeader: map[string]string{header.ContentLocation: "/res"},
		},
		{
			name:       "PUT despite matching location",
			method:     fasthttp.MethodPut,
			target:     "http://example.com/res",
			status:     fasthttp.StatusOK,
			respHeader: map[string]string{header.CacheControl: "max-age=60", header.ContentLocation: "/res"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			upstream := func(ctx *fasthttp.RequestCtx) {
				if string(ctx.Method()) == fasthttp.MethodGet {
					ctx.SetStatusCode(fasthttp.StatusOK)
					_, _ = ctx.WriteString("get-body")
					return
				}
				for name, value := range tc.respHeader {
					ctx.Response.Header.Set(name, value)
				}
				ctx.SetStatusCode(tc.status)
				_, _ = ctx.WriteString("post-body")
			}
			h := testHandler(t, upstream)
			h.maxObjectSize = tc.maxObjectSize

			var post *fasthttp.RequestCtx
			if tc.reqHeader[0] != "" {
				post = testCtxWithHeader(tc.method, tc.target, tc.reqHeader[0], tc.reqHeader[1])
			} else {
				post = testCtx(tc.method, tc.target)
			}
			h.ServeRequest(post)
			require.Equal(t, tc.status, respCode(post))

			get := testCtx(fasthttp.MethodGet, tc.target)
			h.ServeRequest(get)

			if !tc.stored {
				require.Equal(t, "MISS", respHeader(get, header.XCache))
				require.Equal(t, "get-body", respBody(get))
				return
			}
			require.Equal(t, "HIT", respHeader(get, header.XCache))
			require.Equal(t, "post-body", respBody(get))
		})
	}
}

// TestBuildLocationKey_UnparseableTarget pins that a request target that
// does not parse yields no key instead of a nil dereference.
func TestBuildLocationKey_UnparseableTarget(t *testing.T) {
	t.Parallel()

	h := testHandler(t, func(*fasthttp.RequestCtx) {})
	for _, target := range []string{"http://[::1", "http://%"} {
		ctx := testCtx(fasthttp.MethodPost, target)
		locKey, _ := h.buildLocationKey(ctx, "/res")
		assert.True(t, locKey.IsZero(), "target %q", target)
	}
}

// TestHandler_LocatedResponseToUnparseableTarget pins that a request whose
// target does not parse, answered with a Location or Content-Location
// header, is proxied instead of crashing the process.
func TestHandler_LocatedResponseToUnparseableTarget(t *testing.T) {
	t.Parallel()

	for _, located := range []string{header.Location, header.ContentLocation} {
		h := testHandler(t, func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusFound)
			ctx.Response.Header.Set(located, "/login")
		})

		ctx := testCtx(fasthttp.MethodPost, "http://[::1")
		require.NotPanics(t, func() { h.ServeRequest(ctx) })
		assert.Equal(t, fasthttp.StatusFound, respCode(ctx), "located by %s", located)
	}
}

package serve

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/valyala/fasthttp"
)

// TestStripPrefixFastHTTP pins the prefix-strip wrapper over one
// table: the stripped path reaches the origin, a trailing-slash prefix
// keeps the leading slash, non-matching paths pass through untouched,
// and the query string survives both the strip and the
// exact-prefix-becomes-root cases.
func TestStripPrefixFastHTTP(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		prefix  string
		uri     string
		want    string
		fullURI bool // assert the full RequestURI (path+query); else the bare path
	}{
		{name: "Strips", prefix: "/api/v1", uri: "/api/v1/users/123", want: "/users/123"},
		{name: "PreservesLeadingSlash", prefix: "/api/v1/", uri: "/api/v1/", want: "/"},
		{name: "NoMatchPassthrough", prefix: "/api/v1", uri: "/other/path", want: "/other/path"},
		{name: "PreservesQuery", prefix: "/api/v1", uri: "/api/v1/users?q=1", want: "/users?q=1", fullURI: true},
		{name: "ExactPrefixBecomesRoot", prefix: "/api/v1", uri: "/api/v1?q=1", want: "/?q=1", fullURI: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got string
			h := stripPrefixFastHTTP(tc.prefix, func(ctx *fasthttp.RequestCtx) {
				if tc.fullURI {
					got = string(ctx.RequestURI())
				} else {
					got = string(ctx.Path())
				}
			})

			ctx := &fasthttp.RequestCtx{}
			ctx.Request.SetRequestURI(tc.uri)
			h(ctx)
			assert.Equal(t, tc.want, got)
		})
	}
}

package pprofwrapper

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

func serve(t *testing.T, h fasthttp.RequestHandler, path string) *fasthttp.RequestCtx {
	t.Helper()
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod("GET")
	ctx.Request.SetRequestURI(path)
	h(ctx)
	return ctx
}

// TestIndex pins the index handler: serves 200 with the pprof index page.
func TestIndex(t *testing.T) {
	t.Parallel()
	ctx := serve(t, Index(), "/debug/pprof/")
	assert.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	assert.Contains(t, string(ctx.Response.Body()), "profile")
}

// TestMap pins the sub-handler map: every documented /debug/pprof/ path is
// present and serves 200 on a safe input (cmdline is the only one whose
// output is deterministic; the profile handlers need a duration, so they
// are checked for presence and non-panic only).
func TestMap(t *testing.T) {
	t.Parallel()
	m := Map()
	want := []string{
		"/debug/pprof/cmdline", "/debug/pprof/profile", "/debug/pprof/symbol",
		"/debug/pprof/trace", "/debug/pprof/heap", "/debug/pprof/goroutine",
		"/debug/pprof/block", "/debug/pprof/mutex", "/debug/pprof/threadcreate",
	}
	for _, p := range want {
		require.Contains(t, m, p)
	}

	ctx := serve(t, m["/debug/pprof/cmdline"], "/debug/pprof/cmdline")
	assert.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	assert.NotEmpty(t, ctx.Response.Body(), "cmdline must echo the test binary path")

	// The pprof.Handler-based entries must be non-nil handlers; invoking the
	// heap handler with no ?debug param returns a binary profile (200).
	ctx = serve(t, m["/debug/pprof/heap"], "/debug/pprof/heap")
	assert.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	assert.NotEmpty(t, ctx.Response.Body())
}

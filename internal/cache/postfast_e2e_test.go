package cache

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/pkg/header"
)

// TestPostDirect_RealPoolE2E drives the full invalidateAndProxy flow with a
// real PoolFastClient direct fetch against a real origin — the unit tests'
// spy cannot catch fetch-layer integration faults.
func TestPostDirect_RealPoolE2E(t *testing.T) {
	t.Parallel()
	var gotMethod, gotBody string
	srv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		gotMethod = string(ctx.Method())
		gotBody = string(ctx.Request.Body())
		ctx.Response.Header.Set("X-Origin-Marker", "yes")
		_, _ = ctx.Write([]byte("put-ok"))
	})
	pool, err := origin.NewPool(origin.PoolConfig{
		Name:    "post-e2e",
		Targets: []string{srv.Addr},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close(t.Context()) })

	h := NewHandler(HandlerConfig{
		Upstream:    origin200("slow-path-fallback"),
		FastClient:  &testFastClient{handler: origin200("ordinary-flow")},
		DirectFetch: pool.FastClient(),
		Store:       storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2}),
	})

	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod("PUT")
	ctx.Request.SetRequestURI("/config")
	ctx.Request.Header.SetHost("example.com")
	ctx.Request.Header.Set("Content-Type", "application/json")
	ctx.Request.SetBody([]byte(`{"scenario":"heuristic"}`))
	h.invalidateAndProxy(ctx)

	assert.Equal(t, 200, ctx.Response.StatusCode(), "body: %s", ctx.Response.Body())
	assert.Equal(t, "put-ok", string(ctx.Response.Body()))
	assert.Equal(t, "MISS", string(ctx.Response.Header.Peek(header.XCache)))
	assert.Equal(t, "yes", string(ctx.Response.Header.Peek("X-Origin-Marker")))
	assert.Equal(t, "PUT", gotMethod)
	assert.Equal(t, `{"scenario":"heuristic"}`, gotBody)
}

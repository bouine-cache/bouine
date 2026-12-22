package cache

import (
	"strconv"
	"testing"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"
)

// newWriteInvalidationBenchHandler returns a handler whose origin answers every method with
// a plain 200; onInvalidated is the CDN propagation callback, nil when none is attached.
func newWriteInvalidationBenchHandler(onInvalidated func(url string)) *Handler {
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte(`{"ok":true}`))
	}
	return NewHandler(HandlerConfig{
		Upstream:      upstream,
		FastClient:    &benchFastClient{handler: upstream},
		Store:         storage.NewHotStore(storage.HotConfig{MaxBytes: 256 << 20, NumShards: 16}),
		OnInvalidated: onInvalidated,
	})
}

func runWriteInvalidation(b *testing.B, h *Handler) {
	first := testCtx("POST", "http://bench.local/item/0")
	h.ServeRequest(first)
	if first.Response.StatusCode() != 200 {
		b.Fatalf("write must reach the origin and succeed, got %d", first.Response.StatusCode())
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		ctx := rctxPool.Get().(*fasthttp.RequestCtx)
		ctx.Request.Header.SetMethod("POST")
		ctx.Request.SetRequestURI("http://bench.local/item/" + strconv.Itoa(i))
		h.ServeRequest(ctx)
		ctx.Request.Reset()
		ctx.Response.Reset()
		ctx.ResetUserValues()
		rctxPool.Put(ctx)
	}
}

// BenchmarkGate_Handler_WriteInvalidation measures a successful unsafe-method request, which
// purges the GET-equivalent key locally and on peers (RFC 9111 §4.4), with no CDN callback.
func BenchmarkGate_Handler_WriteInvalidation(b *testing.B) {
	runWriteInvalidation(b, newWriteInvalidationBenchHandler(nil))
}

// BenchmarkGate_Handler_WriteInvalidation_CDN is the same request with a CDN callback attached,
// as the engine always attaches one. The budget is one allocation above the previous benchmark:
// the absolute URL handed to the callback. The callback's own work is measured in internal/cdn.
func BenchmarkGate_Handler_WriteInvalidation_CDN(b *testing.B) {
	runWriteInvalidation(b, newWriteInvalidationBenchHandler(func(string) {}))
}

package cache

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

func BenchmarkGate_Handler_CacheHit_ReusableWriter(b *testing.B) {
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.ETag, `"bench"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(make([]byte, 1024))
	}
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  256 << 20,
		NumShards: 16,
	})
	h := NewHandler(HandlerConfig{Upstream: upstream, FastClient: &testFastClient{handler: upstream}, Store: store})

	ctx := testCtx("GET", "http://bench.local/hit")
	serveRequest(h, ctx)
	if respHeader(ctx, header.XCache) != "MISS" {
		b.Fatal("warmup should be MISS")
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		ctx.Response.Reset()
		h.ServeRequest(ctx)
	}
}

// BenchmarkGate_Handler_SlabHit measures a hit through the full handler on a store that copies
// bodies out on Get (the slab): the copy comes from a pool and is taken into the response before it
// goes back, so the hit allocates nothing, as without the slab. The store is built through
// NewHotStoreSimulatedSlab so the path runs on every platform.
func BenchmarkGate_Handler_SlabHit(b *testing.B) {
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.ETag, `"bench"`)
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(make([]byte, 1024))
	}
	store := storage.NewHotStoreSimulatedSlab(storage.HotConfig{
		MaxBytes:  256 << 20,
		NumShards: 16,
	})
	h := NewHandler(HandlerConfig{Upstream: upstream, FastClient: &testFastClient{handler: upstream}, Store: store})

	ctx := testCtx("GET", "http://bench.local/hit")
	serveRequest(h, ctx)
	if respHeader(ctx, header.XCache) != "MISS" {
		b.Fatal("warmup should be MISS")
	}
	// The first hit finds the stored object not visited yet and gets a clone of it; the ones after
	// it get the stored object with the body apart, as a hit in production does.
	ctx.Response.Reset()
	h.ServeRequest(ctx)
	if respHeader(ctx, header.XCache) != "HIT" {
		b.Fatal("second request should be HIT")
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		ctx.Response.Reset()
		h.ServeRequest(ctx)
	}
}

func BenchmarkHandler_CacheMiss(b *testing.B) {
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "no-store")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(make([]byte, 1024))
	}
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  256 << 20,
		NumShards: 16,
	})
	h := NewHandler(HandlerConfig{Upstream: upstream, FastClient: &testFastClient{handler: upstream}, Store: store})

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		ctx := testCtx("GET", "http://bench.local/miss")
		h.ServeRequest(ctx)
	}
}

func BenchmarkGate_Handler_CacheMiss_Cacheable(b *testing.B) {
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.ETag, `"bench"`)
		ctx.Response.Header.Set(header.LastModified, "Mon, 01 Jan 2024 00:00:00 GMT")
		ctx.Response.Header.Set("Content-Type", "application/json")
		ctx.Response.Header.Set("X-Content-Type-Options", "nosniff")
		ctx.Response.Header.Set("X-Frame-Options", "DENY")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(make([]byte, 1024))
	}
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  256 << 20,
		NumShards: 16,
	})
	h := NewHandler(HandlerConfig{Upstream: upstream, FastClient: &benchFastClient{handler: upstream}, Store: store})

	base := "http://bench.local/miss/"

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		ctx := rctxPool.Get().(*fasthttp.RequestCtx)
		ctx.Request.Header.SetMethod("GET")
		ctx.Request.SetRequestURI(base + strconv.Itoa(i))
		h.ServeRequest(ctx)
		ctx.Request.Reset()
		ctx.Response.Reset()
		ctx.ResetUserValues()
		rctxPool.Put(ctx)
	}
}

func BenchmarkHandler_CacheMiss_Vary(b *testing.B) {
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.ETag, `"bench"`)
		ctx.Response.Header.Set(header.LastModified, "Mon, 01 Jan 2024 00:00:00 GMT")
		ctx.Response.Header.Set("Content-Type", "application/json")
		ctx.Response.Header.Set("X-Content-Type-Options", "nosniff")
		ctx.Response.Header.Set("X-Frame-Options", "DENY")
		ctx.Response.Header.Set(header.Vary, "Accept-Encoding")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write(make([]byte, 1024))
	}
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  256 << 20,
		NumShards: 16,
	})
	h := NewHandler(HandlerConfig{Upstream: upstream, FastClient: &testFastClient{handler: upstream}, Store: store})

	base := "http://bench.local/vary/"

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		ctx := testCtx("GET", base+strconv.Itoa(i))
		ctx.Request.Header.Set("Accept-Encoding", "gzip")
		h.ServeRequest(ctx)
	}
}

func BenchmarkBuildKey_LongURL(b *testing.B) {
	longPath := strings.Repeat("a", 5000)
	ri := requestInfoFromURL("GET", "http://example.com/"+longPath+"?b=2&a=1&c=3&d=4")

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_ = BuildKey(ri, nil)
	}
}

func BenchmarkGate_Evaluate_Hit(b *testing.B) {
	ri := requestInfoFromURL("GET", "http://example.com/")
	obj := freshObj(60)

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_ = Evaluate(ri, obj, obj.StoredAt)
	}
}

var _ storage.Store = (*storage.HotStore)(nil)

// BenchmarkFastPath_StaleHitRevalSaturated measures a stale hit while every background
// revalidation slot is taken, as when the origin hangs: the hit still serves, and must not copy
// the request for a revalidation that cannot start.
func BenchmarkFastPath_StaleHitRevalSaturated(b *testing.B) {
	origin := func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusNotModified)
	}
	h := NewHandler(HandlerConfig{
		Upstream:   origin,
		FastClient: &benchFastClient{handler: origin},
		Store:      storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20}),
	})
	b.Cleanup(func() { _ = h.Close(context.Background()) })
	fp := NewFastPathHandler(h).WithOnStale(h.TriggerBgRevalidateFromFastPath)
	req := &api.RawRequest{Method: "GET", Path: "/swr", Host: "example.com", Scheme: "http"}
	key := buildKeyFromRaw(req, nil)
	stale := freshObj(60 * time.Second)
	stale.Key = key
	stale.StoredAt = time.Now().Add(-70 * time.Second)
	stale.StaleWhileRevalidate = 60 * time.Second
	if err := h.store.Put(context.Background(), key, stale); err != nil {
		b.Fatalf("Put failed: %v", err)
	}
	for len(h.revalSem) < cap(h.revalSem) {
		h.revalSem <- struct{}{}
	}

	now := time.Now()
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		resp, ok := fp.TryHit(req, now)
		if !ok {
			b.Fatal("TryHit returned false")
		}
		fp.Release(resp)
	}
}

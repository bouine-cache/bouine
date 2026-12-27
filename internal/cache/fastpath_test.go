package cache

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"runtime"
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

func TestFastPathHandler_TryHit(t *testing.T) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	// Build a RawRequest that matches the cached object's key.
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}

	// Compute key the same way TryHit does.
	key := buildKeyFromRaw(req, nil)

	// Populate the store with a cached object.
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	err := store.Put(context.Background(), key, obj)
	require.NoError(t, err, "Put failed")

	now := time.Now()
	resp, ok := fp.TryHit(req, now)
	require.True(t, ok)
	require.NotNil(t, resp)
	assert.Equal(t, 200, resp.StatusCode)
	assert.Equal(t, "HIT", resp.CacheResult)
	assert.Equal(t, 13, resp.BytesOut)

	// Verify the response contains the body.
	if len(resp.Buffers) < 3 {
		t.Fatalf("Buffers has %d elements, want >= 3", len(resp.Buffers))
	}
	body := resp.Buffers[2]
	assert.Equal(t, "Hello, World!", string(body))

	// Release the pooled response.
	fp.Release(resp)
}

func TestFastPathHandler_Miss(t *testing.T) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	req := &api.RawRequest{
		Method: "GET",
		Path:   "/nonexistent",
		Host:   "example.com",
		Scheme: "http",
	}

	resp, ok := fp.TryHit(req, time.Now())
	require.False(t, ok)
	require.Nil(t, resp)
}

func TestFastPathHandler_ConditionalHeadersFallthrough(t *testing.T) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	// Request with If-None-Match should not qualify for fast path.
	req := &api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}
	req.Headers[0] = api.RawHeader{Key: "If-None-Match", Value: `"abc123"`}
	req.NHeaders = 1

	resp, ok := fp.TryHit(req, time.Now())
	require.False(t, ok)
	require.Nil(t, resp)
}

func TestFastPathHandler_NoCacheFallthrough(t *testing.T) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	req := &api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}
	req.Headers[0] = api.RawHeader{Key: "Cache-Control", Value: "no-cache"}
	req.NHeaders = 1

	resp, ok := fp.TryHit(req, time.Now())
	require.False(t, ok)
	_ = resp
}

func TestFastPathHandler_HEADRequest(t *testing.T) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	obj := &api.Object{
		Key:        testkey.Key(1),
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	// Build key matching "HEAD /" — HEAD is normalized to GET for key building.
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "HEAD",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj.Key = key
	err := store.Put(context.Background(), key, obj)
	require.NoError(t, err, "Put failed")

	req := &api.RawRequest{
		Method: "HEAD",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}

	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	assert.Equal(t, 0, resp.BytesOut)
	// Body should be nil for HEAD.
	if len(resp.Buffers) >= 3 && resp.Buffers[2] != nil {
		t.Errorf("body should be nil for HEAD request")
	}
	fp.Release(resp)
}

func TestFastPathHandler_StaleHit(t *testing.T) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	// Object that is stale but within SWR window.
	obj := &api.Object{
		Key:                  testkey.Key(1),
		StatusCode:           200,
		Header:               headerMap("Content-Type", "text/html", "Content-Length", "5"),
		Body:                 []byte("stale"),
		BodySize:             5,
		StoredAt:             time.Now().Add(-10 * time.Second),
		TTL:                  1 * time.Second,
		StaleWhileRevalidate: 60 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj.Key = key
	err := store.Put(context.Background(), key, obj)
	require.NoError(t, err, "Put failed")

	req := &api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}

	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	assert.Equal(t, "STALE", resp.CacheResult)
	fp.Release(resp)
}

// TestFastPathHandler_StaleHitTriggersSWR verifies the fast-path SWR
// hook: a StaleHit on an object with a stale-while-revalidate window
// must invoke onStale with the lookup key, so the engine-wired handler
// can trigger background revalidation. Without this, fast-path stale
// objects would never refresh (the miss path revalidates; the fast
// path previously only serialized).
func TestFastPathHandler_StaleHitTriggersSWR(t *testing.T) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})

	var mu sync.Mutex
	var gotKey api.Key
	var gotObj *api.Object
	var callCount int
	fp := NewFastPathHandlerFromStore(store).WithOnStale(func(_ *api.RawRequest, key api.Key, obj *api.Object) {
		mu.Lock()
		defer mu.Unlock()
		callCount++
		gotKey = key
		gotObj = obj
	})

	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj := &api.Object{
		Key:                  key,
		StatusCode:           200,
		Header:               headerMap("Content-Type", "text/html", "Content-Length", "5"),
		Body:                 []byte("stale"),
		BodySize:             5,
		StoredAt:             time.Now().Add(-10 * time.Second),
		TTL:                  1 * time.Second,
		StaleWhileRevalidate: 60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), key, obj))

	req := &api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}

	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	fp.Release(resp)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 1, callCount, "StaleHit within the SWR window must fire onStale exactly once")
	assert.Equal(t, key, gotKey, "the lookup (variant) key must be passed")
	// Get returns a cache-owned copy of the stored object (never the
	// caller's Put pointer), so assert the stale content, not identity.
	require.NotNil(t, gotObj)
	assert.Equal(t, obj.Key, gotObj.Key)
	assert.Equal(t, obj.Body, gotObj.Body)
	assert.Equal(t, obj.StatusCode, gotObj.StatusCode)
	assert.Equal(t, obj.StaleWhileRevalidate, gotObj.StaleWhileRevalidate)
}

// TestFastPathHandler_HitDoesNotTriggerSWR verifies the onStale hook
// fires only on StaleHit, not on fresh HITs.
func TestFastPathHandler_HitDoesNotTriggerSWR(t *testing.T) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})

	var mu sync.Mutex
	var calls int
	fp := NewFastPathHandlerFromStore(store).WithOnStale(func(_ *api.RawRequest, _ api.Key, _ *api.Object) {
		mu.Lock()
		defer mu.Unlock()
		calls++
	})

	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "5"),
		Body:       []byte("fresh"),
		BodySize:   5,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), key, obj))

	req := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: "http"}
	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	fp.Release(resp)

	mu.Lock()
	defer mu.Unlock()
	assert.Zero(t, calls, "a fresh HIT must not fire onStale")
}

// pooledAllocLimit is how many allocations a test may see per call on a path that hands pooled
// buffers back, for each buffer: none. The race detector discards one buffer in four at random on
// its way back to a pool, so under it the next call may have to make new ones.
func pooledAllocLimit(pooledBuffers int) float64 {
	if !raceBuild {
		return 0
	}
	return float64(2 * pooledBuffers)
}

// TestFastPath_SlabHitDoesNotAllocate pins what a hit costs on a store that copies bodies out on
// Get (the slab): nothing. The copy comes from a pool and goes back with Release, and the store
// hands the fast path the stored object itself, so the response head is composed once per object
// and second and cached on it, as without the slab. Not parallel: AllocsPerRun cannot run during
// parallel tests.
func TestFastPath_SlabHitDoesNotAllocate(t *testing.T) {
	store := storage.NewHotStoreSimulatedSlab(storage.HotConfig{MaxBytes: 1 << 20})
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	fp := NewFastPathHandlerFromStore(store)

	obj := &api.Object{
		Key:        testkey.Key(1),
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj.Key = key
	require.NoError(t, store.Put(context.Background(), key, obj))
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: "http"}
	now := time.Now()
	// The first hit finds the entry not visited yet and takes Get's clone, which owns its body.
	resp, ok := fp.TryHit(req, now)
	require.True(t, ok)
	fp.Release(resp)

	resp, ok = fp.TryHit(req, now)
	require.True(t, ok)
	require.Equal(t, obj.Body, resp.Buffers[2])
	require.NotNil(t, resp.BodyPtr, "the body served is the store's copy, which Release hands back")
	fp.Release(resp)
	assert.Nil(t, resp.BodyPtr, "Release hands the copy back")

	// A head the fast path composes on the fly, for a second the object has no composed head for
	// yet, comes with the copy as well.
	resp, ok = fp.TryHit(req, now.Add(time.Minute))
	require.True(t, ok)
	require.NotNil(t, resp.BodyPtr, "a response composed on the fly owns the copy")
	fp.Release(resp)
	assert.Nil(t, resp.BodyPtr)

	// No assertion runs inside the measured call: its arguments would be counted too.
	hit := func() {
		resp, ok := fp.TryHit(req, now)
		if !ok {
			t.Fatal("the stored object must hit")
		}
		fp.Release(resp)
	}
	assert.LessOrEqual(t, testing.AllocsPerRun(100, hit), pooledAllocLimit(2),
		"a slab hit allocates nothing of its own")
}

// TestFastPath_SlabHeadRequestReturnsCopy: a HEAD hit sends no body, and still hands the copy the
// store made back on Release, so a HEAD hit costs nothing to repeat.
func TestFastPath_SlabHeadRequestReturnsCopy(t *testing.T) {
	store := storage.NewHotStoreSimulatedSlab(storage.HotConfig{MaxBytes: 1 << 20})
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	fp := NewFastPathHandlerFromStore(store)

	head := &api.RawRequest{Method: "HEAD", Path: "/head", Host: "example.com", Scheme: "http"}
	obj := freshObj(time.Minute)
	obj.Key = buildKeyFromRaw(head, nil)
	require.NoError(t, store.Put(context.Background(), obj.Key, obj))

	// The first hit finds the entry not visited yet and takes Get's clone.
	resp, ok := fp.TryHit(head, time.Now())
	require.True(t, ok)
	fp.Release(resp)

	resp, ok = fp.TryHit(head, time.Now())
	require.True(t, ok)
	require.Empty(t, resp.Buffers[2], "a HEAD response carries no body")
	require.Zero(t, resp.BytesOut)
	require.NotNil(t, resp.BodyPtr)
	fp.Release(resp)
	assert.Nil(t, resp.BodyPtr)

	hit := func() {
		resp, ok := fp.TryHit(head, time.Now())
		if !ok {
			t.Fatal("the stored object must hit")
		}
		fp.Release(resp)
	}
	assert.LessOrEqual(t, testing.AllocsPerRun(100, hit), pooledAllocLimit(2),
		"a slab HEAD hit allocates nothing of its own")
}

// TestFastPath_SlabStaleHookGetsOwningObject: the stale hook may keep its object past the hit, so
// on a store that hands the body apart it gets one that owns the body. The hit's copy goes back to
// its pool at Release and later hits overwrite it; the hooked body stays intact.
func TestFastPath_SlabStaleHookGetsOwningObject(t *testing.T) {
	store := storage.NewHotStoreSimulatedSlab(storage.HotConfig{MaxBytes: 1 << 20})
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	var hooked *api.Object
	var hookKey api.Key
	fp := NewFastPathHandlerFromStore(store).WithOnStale(func(_ *api.RawRequest, key api.Key, stale *api.Object) {
		hooked, hookKey = stale, key
	})

	req := &api.RawRequest{Method: "GET", Path: "/stale-slab", Host: "example.com", Scheme: "http"}
	key := buildKeyFromRaw(req, nil)
	stale := freshObj(time.Minute)
	stale.Key = key
	stale.StoredAt = time.Now().Add(-70 * time.Second)
	stale.StaleWhileRevalidate = time.Minute
	stale.Body = []byte("stale slab body")
	require.NoError(t, store.Put(context.Background(), key, stale))

	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	require.Equal(t, "STALE", resp.CacheResult)
	fp.Release(resp)

	require.NotNil(t, hooked, "a stale hit fires the hook")
	assert.Equal(t, key, hookKey)
	require.Equal(t, stale.Body, hooked.Body)

	other := &api.RawRequest{Method: "GET", Path: "/stale-slab-other", Host: "example.com", Scheme: "http"}
	fresh := freshObj(time.Minute)
	fresh.Key = buildKeyFromRaw(other, nil)
	fresh.Body = bytes.Repeat([]byte("X"), len(stale.Body))
	require.NoError(t, store.Put(context.Background(), fresh.Key, fresh))
	for range 20 {
		resp, hit := fp.TryHit(other, time.Now())
		require.True(t, hit)
		fp.Release(resp)
	}
	assert.Equal(t, stale.Body, hooked.Body, "the hook keeps a body of its own, not the hit's copy")
}

// TestHandler_SlabHitDoesNotAllocate pins what a plain hit costs through the full handler on a
// store that copies bodies out on Get (the slab): nothing. The handler serves the stored object
// with the body apart, so its response header is built once and cached on the object, as without
// the slab, and it takes the copy into the response: the copy goes back to its pool when the
// request ends. Not parallel: AllocsPerRun cannot run during parallel tests.
func TestHandler_SlabHitDoesNotAllocate(t *testing.T) {
	origin := func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(200) }
	h := NewHandler(HandlerConfig{
		Upstream:   origin,
		FastClient: &testFastClient{handler: origin},
		Store:      storage.NewHotStoreSimulatedSlab(storage.HotConfig{MaxBytes: 1 << 20}),
	})
	t.Cleanup(func() { require.NoError(t, h.Close(context.Background())) })

	ctx := testCtx("GET", "http://example.com/slab-hit")
	key := h.buildKey(ctx)
	obj := freshObj(time.Minute)
	obj.Key = key
	require.NoError(t, h.store.Put(context.Background(), key, obj))

	serve := func() {
		ctx.Response.Reset()
		h.ServeRequest(ctx)
	}
	serve()
	require.Equal(t, 200, ctx.Response.StatusCode())
	require.Equal(t, "HIT", string(ctx.Response.Header.Peek("X-Cache")))
	require.Equal(t, obj.Body, ctx.Response.Body())

	assert.LessOrEqual(t, testing.AllocsPerRun(100, serve), pooledAllocLimit(2),
		"a slab hit through the handler allocates nothing of its own")
	serve()
	require.Equal(t, obj.Body, ctx.Response.Body())

	// The response must not depend on the copy: later hits of the same size class take its buffer
	// back and fill it with their own body.
	served := append([]byte(nil), ctx.Response.Body()...)
	other := testCtx("GET", "http://example.com/slab-hit-other")
	otherKey := h.buildKey(other)
	otherObj := freshObj(time.Minute)
	otherObj.Key = otherKey
	otherObj.Body = bytes.Repeat([]byte("X"), len(obj.Body))
	require.NoError(t, h.store.Put(context.Background(), otherKey, otherObj))
	for range 20 {
		other.Response.Reset()
		h.ServeRequest(other)
		require.Equal(t, otherObj.Body, other.Response.Body())
	}
	assert.Equal(t, served, ctx.Response.Body(), "a response outlives the reuse of its copy's buffer")
}

// TestFastPath_SlabStoreServesVariantBody: the body a store hands apart is the one of the object
// selected for the request, the variant on a Vary hit. The primary object's copy goes back at
// once, so repeating the hit allocates nothing.
func TestFastPath_SlabStoreServesVariantBody(t *testing.T) {
	store := storage.NewHotStoreSimulatedSlab(storage.HotConfig{MaxBytes: 1 << 20})
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	fp := NewFastPathHandlerFromStore(store)

	reqBase := &api.RawRequest{Method: "GET", Path: "/vary-slab", Host: "example.com", Scheme: "http"}
	primary := buildKeyFromRaw(reqBase, nil)
	require.NoError(t, store.Put(context.Background(), primary, &api.Object{
		Key:        primary,
		StatusCode: 200,
		Header:     headerMap(header.Vary, "Accept-Encoding"),
		VaryValue:  "Accept-Encoding",
		Body:       []byte("primary"),
		BodySize:   7,
		StoredAt:   time.Now(),
		TTL:        time.Minute,
	}))
	reqGzip := &api.RawRequest{
		Method: "GET", Path: "/vary-slab", Host: "example.com", Scheme: "http", NHeaders: 1,
	}
	reqGzip.Headers[0] = api.RawHeader{Key: "Accept-Encoding", Value: "gzip"}
	variant := VariantKeyFromRaw(primary, "Accept-Encoding", reqGzip, nil)
	require.NoError(t, store.Put(context.Background(), variant, &api.Object{
		Key:        variant,
		StatusCode: 200,
		Header:     headerMap(header.Vary, "Accept-Encoding", header.ContentLength, "6"),
		VaryValue:  "Accept-Encoding",
		Body:       []byte("vbody"),
		BodySize:   6,
		StoredAt:   time.Now(),
		TTL:        time.Minute,
	}))

	hit := func() {
		resp, ok := fp.TryHit(reqGzip, time.Now())
		if !ok {
			t.Fatal("the variant must hit")
		}
		fp.Release(resp)
	}
	for range 3 {
		hit()
	}
	resp, ok := fp.TryHit(reqGzip, time.Now())
	require.True(t, ok)
	require.Equal(t, []byte("vbody"), resp.Buffers[2])
	fp.Release(resp)
	// One allocation is the variant hit's own, on a plain store as well.
	assert.LessOrEqual(t, testing.AllocsPerRun(100, hit), float64(1)+pooledAllocLimit(3),
		"a variant hit on a copying store leaves no copy behind")
}

// TestFastPath_SlabDeclinedHitsReturnTheCopy: when the fast path declines a request after the
// store copied a body out, the copy goes straight back, so repeating the request allocates nothing.
func TestFastPath_SlabDeclinedHitsReturnTheCopy(t *testing.T) {
	cases := []struct {
		name string
		obj  func() *api.Object
		path string
	}{
		{
			name: "stored partial",
			obj: func() *api.Object {
				obj := freshObj(time.Minute)
				obj.StatusCode = fasthttp.StatusPartialContent
				return obj
			},
			path: "/slab-partial",
		},
		{
			name: "stale beyond its lifetime",
			obj: func() *api.Object {
				obj := freshObj(time.Minute)
				obj.ETag = ""
				obj.StoredAt = time.Now().Add(-time.Hour)
				return obj
			},
			path: "/slab-expired",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := storage.NewHotStoreSimulatedSlab(storage.HotConfig{MaxBytes: 1 << 20})
			t.Cleanup(func() { _ = store.Close(context.Background()) })
			fp := NewFastPathHandlerFromStore(store)

			req := &api.RawRequest{Method: "GET", Path: tc.path, Host: "example.com", Scheme: "http"}
			obj := tc.obj()
			obj.Key = buildKeyFromRaw(req, nil)
			obj.Body = []byte("declined body")
			obj.BodySize = int64(len(obj.Body))
			require.NoError(t, store.Put(context.Background(), obj.Key, obj))

			// The first request finds the entry not visited yet and takes Get's clone.
			_, ok := fp.TryHit(req, time.Now())
			require.False(t, ok, "the fast path must decline")

			declined := func() {
				resp, ok := fp.TryHit(req, time.Now())
				if ok {
					fp.Release(resp)
					t.Fatal("the fast path must decline")
				}
			}
			declined()
			assert.LessOrEqual(t, testing.AllocsPerRun(100, declined), pooledAllocLimit(1),
				"a declined request hands its copy back instead of leaving it behind")
		})
	}
}

// TestFastPath_SlabBodySurvivesSlotReuse guards the bodyStore contract on a real slab: the fast
// path serves the body the store handed apart, never the stored one, which eviction recycles. The
// entry is evicted and its slab slot refilled with other bytes before the response body is read.
// Linux only: elsewhere the slab is never installed.
func TestFastPath_SlabBodySurvivesSlotReuse(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	ctx := context.Background()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, Slab: true})
	t.Cleanup(func() { _ = store.Close(ctx) })
	fp := NewFastPathHandlerFromStore(store)

	body := bytes.Repeat([]byte("A"), 200)
	fill := func(k api.Key, c byte) *api.Object {
		return &api.Object{
			Key:        k,
			StatusCode: 200,
			Header:     headerMap("Content-Length", "200"),
			Body:       bytes.Repeat([]byte{c}, 200),
			BodySize:   200,
			StoredAt:   time.Now(),
			TTL:        time.Minute,
		}
	}
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: "http"}
	key := buildKeyFromRaw(req, nil)
	others := make([]api.Key, 32)
	for i := range others {
		others[i] = testkey.Key(uint64(100000 + i))
	}
	now := time.Now()

	for round := range 50 {
		require.NoError(t, store.Put(ctx, key, fill(key, 'A')))
		resp, hit := fp.TryHit(req, now)
		require.True(t, hit, "round %d: the stored object must hit", round)
		require.NoError(t, store.Delete(ctx, key))
		for _, other := range others {
			require.NoError(t, store.Put(ctx, other, fill(other, 'B')))
		}
		require.Equal(t, body, resp.Buffers[2],
			"round %d: the response body outlives its slab slot", round)
		fp.Release(resp)
		for _, other := range others {
			require.NoError(t, store.Delete(ctx, other))
		}
	}
}

// TestHandler_SlabStaleRefreshKeepsBody guards the slow path's stale refresh on a real slab: the
// background revalidation keeps its object past the hit, so it must own its body while eviction
// recycles the slab slot under it. Linux only: elsewhere the slab is never installed.
func TestHandler_SlabStaleRefreshKeepsBody(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		started := make(chan struct{})
		origin := func(ctx *fasthttp.RequestCtx) {
			if string(ctx.Request.Header.Peek(header.IfNoneMatch)) == "" {
				ctx.SetStatusCode(200)
				return
			}
			close(started)
			<-release
			ctx.SetStatusCode(fasthttp.StatusNotModified)
		}
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, Slab: true})
		h := NewHandler(HandlerConfig{
			Upstream:   origin,
			FastClient: &testFastClient{handler: origin},
			Store:      store,
		})
		defer func() {
			_ = h.Close(context.Background())
			_ = store.Close(context.Background())
		}()

		ctx := testCtx("GET", "http://example.com/slab-stale")
		key := h.buildKey(ctx)
		body := bytes.Repeat([]byte("A"), 200)
		stale := freshObj(time.Minute)
		stale.Key = key
		stale.Body = body
		stale.StoredAt = time.Now().Add(-70 * time.Second)
		stale.StaleWhileRevalidate = time.Minute
		require.NoError(t, h.store.Put(context.Background(), key, stale))

		h.ServeRequest(ctx)
		require.Equal(t, "STALE", string(ctx.Response.Header.Peek("X-Cache")))
		require.Equal(t, body, ctx.Response.Body())
		<-started
		synctest.Wait()

		// The conditional fetch is in flight: recycle the stale body's slab slot under it. The
		// slab fills each region by bump and only then reuses freed slots, so this fills one region.
		require.NoError(t, store.Delete(context.Background(), key))
		for i := range 1100 {
			other := testkey.Key(uint64(200000 + i))
			require.NoError(t, store.Put(context.Background(), other, &api.Object{
				Key:        other,
				StatusCode: 200,
				Header:     headerMap("Content-Length", "200"),
				Body:       bytes.Repeat([]byte("B"), 200),
				BodySize:   200,
				StoredAt:   time.Now(),
				TTL:        time.Minute,
			}))
		}
		close(release)
		synctest.Wait()

		refreshed, _, err := h.store.Get(context.Background(), key)
		require.NoError(t, err)
		require.NotNil(t, refreshed, "the 304 refresh stores the refreshed object")
		require.Equal(t, body, refreshed.Body, "the refresh keeps the stale body it was handed")
	})
}

func BenchmarkGate_FastPath_Hit(b *testing.B) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	obj := &api.Object{
		Key:        testkey.Key(1),
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj.Key = key
	if err := store.Put(context.Background(), key, obj); err != nil {
		b.Fatalf("Put failed: %v", err)
	}

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	now := time.Now()

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		resp, ok := fp.TryHit(req, now)
		if !ok {
			b.Fatal("TryHit returned false")
		}
		fp.Release(resp)
	}
}

// BenchmarkGate_FastPath_SlabHit measures a fast-path hit on a store that copies bodies out on
// Get (the slab). The store hands the fast path the stored object itself, with the body in a copy
// from a pool that goes back with the response, so the response head is composed once per object
// and second and cached on it and the hit allocates nothing, as without the slab. The store is
// built through NewHotStoreSimulatedSlab so the path runs on every platform.
func BenchmarkGate_FastPath_SlabHit(b *testing.B) {
	store := storage.NewHotStoreSimulatedSlab(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	obj := &api.Object{
		Key:        testkey.Key(1),
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj.Key = key
	if err := store.Put(context.Background(), key, obj); err != nil {
		b.Fatalf("Put failed: %v", err)
	}

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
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

func BenchmarkGate_FastPath_Hit_SyncCDC(b *testing.B) {
	// ADR-0063: the downstream_freshness: sync fast path must stay at
	// zero allocations — the synthesized CDN-Cache-Control is appended
	// to the dynamic head (per composed second, like Age) with
	// stack-buffer int formatting, and the origin's CDC-family lines are
	// excluded from the cached static head once at serialization.
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)
	fp.syncCDC = true

	obj := &api.Object{
		Key:        testkey.Key(1),
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj.Key = key
	if err := store.Put(context.Background(), key, obj); err != nil {
		b.Fatalf("Put failed: %v", err)
	}

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	now := time.Now()

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		resp, ok := fp.TryHit(req, now)
		if !ok {
			b.Fatal("TryHit returned false")
		}
		fp.Release(resp)
	}
}

func BenchmarkGate_FastPath_PeerHit(b *testing.B) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	var ownerFnCalls int
	fp := NewFastPathHandlerFromStore(store)
	// The peer objects are pre-built and cycled by pointer: production
	// decodes a fresh object per fetch before the branch (DecodeObject),
	// so the decode cost is excluded — what is measured is the branch
	// itself: owner check, variant gate, transient-field derivation,
	// serialization. The rotation defeats the composed-head/serializedHead
	// per-object caches, matching single-use production objects; the
	// serialize path stays zero-alloc (pooled header buffer).
	objs := make([]api.Object, 4096)
	for i := range objs {
		objs[i] = api.Object{
			StatusCode: 200,
			Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
			Body:       []byte("Hello, World!"),
			BodySize:   13,
			StoredAt:   time.Now(),
			TTL:        600 * time.Second,
		}
	}
	var objIdx atomic.Int64
	fp.WithPeerFetch(
		func(key api.Key) (api.PeerInfo, bool) {
			ownerFnCalls++
			return api.PeerInfo{Addr: "10.0.0.2:8081"}, false
		},
		func(_ context.Context, _ api.PeerInfo, key api.Key, varyKey string) (*api.Object, error) {
			obj := &objs[int(objIdx.Add(1))&(len(objs)-1)]
			obj.Key = key
			obj.VaryKey = varyKey
			return obj, nil
		},
	)

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	now := time.Now()

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		resp, ok := fp.TryHit(req, now)
		if !ok {
			b.Fatal("TryHit returned false")
		}
		if resp.CacheResult != "HIT" {
			b.Fatalf("CacheResult = %q, want HIT", resp.CacheResult)
		}
		if resp.Source != string(api.SourcePeer) {
			b.Fatalf("Source = %q, want peer", resp.Source)
		}
		fp.Release(resp)
	}
	if ownerFnCalls == 0 {
		b.Fatal("ownerFn was never consulted")
	}
}

// BenchmarkGate_FastPath_PeerHitVary gates the variant gate: the peer
// answers with a Vary-carrying object, so every iteration pays the
// #630 response-side gate (varyKeyMatches over the RawRequest). The
// gate reads the raw headers in place and hashes into a stack buffer,
// so the budget is 0: a regression back to materializing the header
// map or the hex key fails the gate.
func BenchmarkGate_FastPath_PeerHitVary(b *testing.B) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)
	objs := make([]api.Object, 4096)
	for i := range objs {
		objs[i] = api.Object{
			StatusCode: 200,
			Header: headerMap("Content-Type", "text/html", "Content-Length", "13",
				header.Vary, "X-Region"),
			VaryValue: "X-Region",
			Body:      []byte("Hello, World!"),
			BodySize:  13,
			StoredAt:  time.Now(),
			TTL:       600 * time.Second,
		}
	}
	var objIdx atomic.Int64
	varyKeyUS := BuildVaryKey("X-Region", headerMap("X-Region", "US"), nil)
	fp.WithPeerFetch(
		func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "10.0.0.2:8081"}, false
		},
		func(_ context.Context, _ api.PeerInfo, key api.Key, varyKey string) (*api.Object, error) {
			obj := &objs[int(objIdx.Add(1))&(len(objs)-1)]
			obj.Key = key
			obj.VaryKey = varyKeyUS
			return obj, nil
		},
	)

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-vary",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
		NHeaders:    1,
	}
	req.Headers[0] = api.RawHeader{Key: "X-Region", Value: "US"}
	req.RecomputeScanFlags()
	now := time.Now()

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		resp, ok := fp.TryHit(req, now)
		if !ok {
			b.Fatal("TryHit returned false")
		}
		fp.Release(resp)
	}
}

func BenchmarkFastPath_Fallthrough(b *testing.B) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/nonexistent",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	now := time.Now()

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		_, ok := fp.TryHit(req, now)
		if ok {
			b.Fatal("TryHit returned true for miss")
		}
	}
}

func BenchmarkBuildKeyFromRaw(b *testing.B) {
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/api/v1/products",
		Query:       "page=1&sort=price",
		Host:        "example.com",
		Scheme:      "https",
		HTTPVersion: "HTTP/1.1",
	}

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		_ = buildKeyFromRaw(req, nil)
	}
}

// BenchmarkFastPath_ParseAndHit measures the combined cost of request
// parsing (simulated by constructing a RawRequest) + TryHit + Release.
// This approximates the full H1 fast-path hit cost excluding network I/O.
// The h1parser package adds ~114 ns for actual byte-level parsing on top.
func BenchmarkFastPath_ParseAndHit(b *testing.B) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	obj := &api.Object{
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj.Key = key
	if err := store.Put(context.Background(), key, obj); err != nil {
		b.Fatalf("Put failed: %v", err)
	}

	now := time.Now()

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		// Simulate parsed request (h1parser adds ~114ns for real parsing).
		req := &api.RawRequest{
			Method:      "GET",
			Path:        "/",
			Host:        "example.com",
			Scheme:      "http",
			HTTPVersion: "HTTP/1.1",
		}
		resp, ok := fp.TryHit(req, now)
		if !ok {
			b.Fatal("TryHit returned false")
		}
		fp.Release(resp)
	}
}

// TestFastPathHandler_WriteAndReuse verifies that after WriteTo consumes
// the Buffers slice, the response can be released to the pool and reused
// on the next TryHit without allocating a new Buffers backing array.
// This is the regression test for the net.Buffers.WriteTo consume bug.
func TestFastPathHandler_WriteAndReuse(t *testing.T) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	obj := &api.Object{
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj.Key = key
	err := store.Put(context.Background(), key, obj)
	require.NoError(t, err, "Put failed")

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	now := time.Now()

	for i := 0; i < 3; i++ {
		resp, ok := fp.TryHit(req, now)
		require.True(t, ok)

		// Simulate WriteTo via a pipe — this consumes the Buffers slice.
		r, w := net.Pipe()
		go func() {
			_, err := resp.Buffers.WriteTo(w)
			w.Close()
			if err != nil {
				t.Errorf("WriteTo error on iteration %d: %v", i, err)
			}
		}()

		written, err := io.ReadAll(r)
		r.Close()
		require.NoErrorf(t, err, "ReadAll error on iteration %d", i)

		// After WriteTo, Buffers should be consumed (len=0).
		assert.Len(t, resp.Buffers, 0)

		// Verify the response bytes are correct.
		assert.True(t, bytes.Contains(written, []byte("Hello, World!")))
		assert.True(t, bytes.Contains(written, []byte("HTTP/1.1 200")))

		fp.Release(resp)
	}
}

// BenchmarkGate_FastPath_HitWithWrite measures the full hit path including
// net.Buffers.WriteTo — the operation that consumes the Buffers slice.
// This is the real production path: TryHit → WriteTo → Release → reuse.
// allocs/op must be 0 to prove pool reuse survives WriteTo consumption.
func BenchmarkGate_FastPath_HitWithWrite(b *testing.B) {
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	obj := &api.Object{
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET",
		Path:   "/",
		Host:   "example.com",
		Scheme: "http",
	}, nil)
	obj.Key = key
	if err := store.Put(context.Background(), key, obj); err != nil {
		b.Fatalf("Put failed: %v", err)
	}

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	now := time.Now()

	// Pre-warm the pool with one cycle through WriteTo.
	resp, ok := fp.TryHit(req, now)
	if !ok {
		b.Fatal("TryHit returned false")
	}
	r, w := net.Pipe()
	go func() { _, _ = resp.Buffers.WriteTo(w); w.Close() }()
	_, _ = io.ReadAll(r)
	r.Close()
	fp.Release(resp)

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		resp, ok := fp.TryHit(req, now)
		if !ok {
			b.Fatal("TryHit returned false")
		}
		// WriteTo consumes the Buffers slice — this is what the production
		// path does and what BenchmarkFastPath_Hit fails to test.
		_, err := resp.Buffers.WriteTo(io.Discard)
		if err != nil {
			b.Fatalf("WriteTo error: %v", err)
		}
		fp.Release(resp)
	}
}

func TestEvaluateFastPath_NoStore(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req.Headers[0] = api.RawHeader{Key: header.CacheControl, Value: "no-store"}
	req.NHeaders = 1
	obj := &api.Object{StoredAt: time.Now(), TTL: 60 * time.Second}
	d := evaluate(obj, Directives{NoStore: true}, respGateFromObject(obj), time.Now())
	assert.Equal(t, Bypass, d.Decision)
}

func TestEvaluateFastPath_NoCache(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req.Headers[0] = api.RawHeader{Key: header.CacheControl, Value: "no-cache"}
	req.NHeaders = 1
	obj := &api.Object{StoredAt: time.Now(), TTL: 60 * time.Second, ETag: `"v1"`}
	d := evaluate(obj, Directives{NoCache: true}, respGateFromObject(obj), time.Now())
	assert.Equal(t, Revalidate, d.Decision)
}

func TestEvaluateFastPath_MustRevalidate(t *testing.T) {
	t.Parallel()
	obj := &api.Object{
		StoredAt:           time.Now().Add(-2 * time.Second),
		TTL:                time.Second,
		CacheControl:       "max-age=1, must-revalidate",
		RespMustRevalidate: true,
	}
	d := evaluate(obj, Directives{}, respGateFromObject(obj), time.Now())
	// No validators (no ETag/Last-Modified): must-revalidate degrades to a
	// full refetch — conditional revalidation is impossible.
	assert.Equal(t, Miss, d.Decision)

	obj.ETag = `"v1"`
	d = evaluate(obj, Directives{}, respGateFromObject(obj), time.Now())
	assert.Equal(t, Revalidate, d.Decision)
}

func TestEvaluateFastPath_MaxStale(t *testing.T) {
	t.Parallel()
	obj := &api.Object{
		StoredAt: time.Now().Add(-10 * time.Second),
		TTL:      time.Second,
	}
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req.Headers[0] = api.RawHeader{Key: header.CacheControl, Value: "max-stale=60"}
	req.NHeaders = 1
	d := evaluate(obj, Directives{MaxStaleSet: true, MaxStale: 60 * time.Second}, respGateFromObject(obj), time.Now())
	assert.Equal(t, StaleHit, d.Decision)
}

func TestEvaluateFastPath_Fresh(t *testing.T) {
	t.Parallel()
	obj := &api.Object{StoredAt: time.Now(), TTL: 60 * time.Second}
	d := evaluate(obj, Directives{}, respGateFromObject(obj), time.Now())
	assert.Equal(t, Hit, d.Decision)
}

func TestEvaluateFastPath_NilObj(t *testing.T) {
	t.Parallel()
	d := evaluate(nil, Directives{}, respGateFromObject(nil), time.Now())
	assert.Equal(t, Miss, d.Decision)
}

func TestVariantKeyFromRaw_VaryStar(t *testing.T) {
	t.Parallel()
	primary := testkey.Key(100)
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	assert.Equal(t, primary, VariantKeyFromRaw(primary, "*", req, nil))
}

func TestVariantKeyFromRaw_EmptyVary(t *testing.T) {
	t.Parallel()
	primary := testkey.Key(100)
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	assert.Equal(t, primary, VariantKeyFromRaw(primary, "", req, nil))
}

func TestVariantKeyFromRaw_DifferentHeaders(t *testing.T) {
	t.Parallel()
	primary := testkey.Key(100)
	req1 := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req1.Headers[0] = api.RawHeader{Key: "Accept-Encoding", Value: "gzip"}
	req1.NHeaders = 1
	req2 := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req2.Headers[0] = api.RawHeader{Key: "Accept-Encoding", Value: "br"}
	req2.NHeaders = 1
	k1 := VariantKeyFromRaw(primary, "Accept-Encoding", req1, nil)
	k2 := VariantKeyFromRaw(primary, "Accept-Encoding", req2, nil)
	assert.NotEqual(t, k2, k1)
	assert.NotEqual(t, primary, k1)
}

func TestVariantKeyFromRaw_PolicyExclusion(t *testing.T) {
	t.Parallel()
	primary := testkey.Key(100)
	policy := NewKeyPolicy(nil, nil, map[string]bool{"x-request-id": true}, nil, false, false, nil, false)
	req1 := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req1.Headers[0] = api.RawHeader{Key: "X-Request-Id", Value: "abc"}
	req1.NHeaders = 1
	req2 := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req2.Headers[0] = api.RawHeader{Key: "X-Request-Id", Value: "xyz"}
	req2.NHeaders = 1
	k1 := VariantKeyFromRaw(primary, "X-Request-Id", req1, policy)
	k2 := VariantKeyFromRaw(primary, "X-Request-Id", req2, policy)
	assert.Equal(t, k2, k1)
	assert.Equal(t, primary, k1)
}

func TestVariantKeyFromRaw_TooManyFields(t *testing.T) {
	t.Parallel()
	primary := testkey.Key(100)
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	// >16 Vary fields → falls back to the alloc path (variantKeySlow),
	// matching VariantKey/VariantKeyFast — not the old mirror's silent
	// return of the primary key, which could select the wrong variant.
	vary := ""
	for i := range 20 {
		if i > 0 {
			vary += ", "
		}
		vary += "X-H" + string(rune('0'+i))
	}
	k := VariantKeyFromRaw(primary, vary, req, nil)
	assert.NotEqual(t, primary, k, "too-many-fields must fall back to the alloc path, not collapse to the primary key")
}

func TestQualifiesForFastPath_IfRange(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req.Headers[0] = api.RawHeader{Key: "If-Range", Value: `"etag"`}
	req.NHeaders = 1
	req.RecomputeScanFlags()
	ok := qualifiesForFastPath(req, Directives{})
	assert.False(t, ok)
}

func TestQualifiesForFastPath_IfMatch(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req.Headers[0] = api.RawHeader{Key: "If-Match", Value: `"etag"`}
	req.NHeaders = 1
	req.RecomputeScanFlags()
	ok := qualifiesForFastPath(req, Directives{})
	assert.False(t, ok)
}

func TestQualifiesForFastPath_TransferEncoding(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req.Headers[0] = api.RawHeader{Key: header.TransferEncoding, Value: "chunked"}
	req.NHeaders = 1
	req.RecomputeScanFlags()
	ok := qualifiesForFastPath(req, Directives{})
	assert.False(t, ok)
}

func TestQualifiesForFastPath_PragmaNoCache(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "x.com", Scheme: "http"}
	req.Headers[0] = api.RawHeader{Key: header.Pragma, Value: "no-cache"}
	req.NHeaders = 1
	req.RecomputeScanFlags()
	ok := qualifiesForFastPath(req, Directives{})
	assert.False(t, ok)
}

func TestShouldSkipHeader(t *testing.T) {
	t.Parallel()
	noCache := map[string]bool{"Set-Cookie": true}
	assert.True(t, shouldSkipHeader(header.XBouinePath, noCache))
	assert.True(t, shouldSkipHeader(header.Connection, noCache))
	assert.True(t, shouldSkipHeader(header.TE, noCache))
	assert.True(t, shouldSkipHeader(header.Trailer, noCache))
	assert.True(t, shouldSkipHeader(header.Upgrade, noCache))
	assert.True(t, shouldSkipHeader(header.Age, noCache))
	assert.True(t, shouldSkipHeader("Set-Cookie", noCache))
	assert.False(t, shouldSkipHeader("Content-Type", noCache))
}

func TestSkipStaticHeader(t *testing.T) {
	t.Parallel()
	noCache := map[string]bool{}
	assert.True(t, skipStaticHeader(header.XCache, noCache, nil, false))
	assert.True(t, skipStaticHeader(header.Warning, noCache, nil, false))
	assert.False(t, skipStaticHeader("Content-Type", noCache, nil, false))
}

// TestSkipStaticHeader_ConnectionListed pins the fast path's share of
// RFC 9110 §7.6.1 (the cache-tests headers-omit-headers-listed-in-Connection
// case): fields named in the stored response's Connection header must be
// excluded from the serialized head, exactly as the slow path's
// stripConnectionListedHeaders deletes them. With the fast path now the
// default (ADR-0069), a divergence here is a conformance regression.
func TestSkipStaticHeader_ConnectionListed(t *testing.T) {
	t.Parallel()
	noCache := map[string]bool{}
	// InternKey canonicalizes both the listed names and the stored
	// header keys, so the match is case-insensitive: a Connection list
	// of "a, b" skips a stored "A" header.
	connListed := map[string]bool{"A": true, "B": true}
	assert.True(t, skipStaticHeader("A", noCache, connListed, false))
	assert.True(t, skipStaticHeader("B", noCache, connListed, false))
	assert.False(t, skipStaticHeader("C", noCache, connListed, false),
		"unlisted headers must survive the Connection list")
	assert.False(t, skipStaticHeader("A", noCache, nil, false),
		"without a Connection list the header is served")
}

// TestParseConnectionListedHeaders pins the Connection-list parser the
// skip set is built from: flag-gated, interned keys, nil for the common
// no-Connection case so the hit path stays allocation-free.
func TestParseConnectionListedHeaders(t *testing.T) {
	t.Parallel()
	t.Run("no_connection_header", func(t *testing.T) {
		t.Parallel()
		obj := &api.Object{Header: header.NewMap(2)}
		assert.Nil(t, parseConnectionListedHeaders(obj))
	})
	t.Run("flag_without_header", func(t *testing.T) {
		t.Parallel()
		obj := &api.Object{Header: header.NewMap(2)}
		obj.HasConnectionList = true
		assert.Nil(t, parseConnectionListedHeaders(obj))
	})
	t.Run("listed_fields", func(t *testing.T) {
		t.Parallel()
		obj := &api.Object{Header: header.NewMap(2)}
		obj.HasConnectionList = true
		obj.Header.Set(header.Connection, "a, b")
		got := parseConnectionListedHeaders(obj)
		assert.True(t, got["A"], "listed names canonicalize to match stored keys")
		assert.True(t, got["B"])
		assert.False(t, got["C"])
	})
}

func TestParseNoCacheFieldNames(t *testing.T) {
	t.Parallel()
	t.Run("empty", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, parseNoCacheFieldNames(""))
	})
	t.Run("no_no_cache", func(t *testing.T) {
		t.Parallel()
		assert.Nil(t, parseNoCacheFieldNames("max-age=60"))
	})
	t.Run("with_fields", func(t *testing.T) {
		t.Parallel()
		m := parseNoCacheFieldNames(`no-cache="Set-Cookie, Content-Encoding"`)
		require.NotNil(t, m)
		assert.True(t, m["Set-Cookie"])
		assert.True(t, m["Content-Encoding"])
	})
}

func TestAppendCanonicalPath_Empty(t *testing.T) {
	t.Parallel()
	var buf [64]byte
	assert.Equal(t, "/", string(buf[:appendCanonicalPath(buf[:], 0, "")]))
}

func TestAppendCanonicalPath_DuplicateSlashes(t *testing.T) {
	t.Parallel()
	var buf [64]byte
	assert.Equal(t, "/a/b", string(buf[:appendCanonicalPath(buf[:], 0, "/a//b")]))
}

func TestRelease_NilResponse(t *testing.T) {
	t.Parallel()
	store := newTestStore()
	fp := NewFastPathHandlerFromStore(store)
	fp.Release(nil) // must not panic
}

func TestRelease_OversizedBuffer(t *testing.T) {
	t.Parallel()
	store := newTestStore()
	fp := NewFastPathHandlerFromStore(store)
	// Create a response with an oversized buffer.
	resp := &api.FastPathResponse{
		StatusCode: 200,
	}
	resp.HeaderBuf = make([]byte, 2*1024*1024) // 2 MiB > maxFastPathHeaderBytes
	fp.Release(resp)
}

func newTestStore() *storage.HotStore {
	return storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
}

func TestSerializeResponse_HeadTooLarge(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)
	// Create an object with many headers to exceed the max header bytes.
	hdr := header.Map{}
	for i := range 200 {
		hdr.Set("X-Huge-"+string(rune('a'+i%26))+string(rune('a'+i/26)), strings.Repeat("x", 100))
	}
	obj := &api.Object{
		Key:        testkey.Key(1),
		StatusCode: 200,
		Header:     hdr,
		Body:       []byte("hello"),
		BodySize:   5,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	_ = store.Put(context.Background(), testkey.Key(1), obj)
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: "http"}
	resp, ok := fp.TryHit(req, time.Now())
	// Should still get a response (fallback path).
	if ok && resp != nil {
		fp.Release(resp)
	}
}

func TestAppendResponseHeaders_Fallback(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)
	// Create an object with a serialized head that is nil (not pre-computed).
	req := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: "http"}
	key := buildKeyFromRaw(req, nil)
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.ContentType, "text/html", header.ContentLength, "5"),
		Body:       []byte("hello"),
		BodySize:   5,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	// SerializedHead is nil by default (not pre-computed) — forces fallback path.
	_ = store.Put(context.Background(), key, obj)
	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	require.NotNil(t, resp)
	assert.Equal(t, 200, resp.StatusCode)
	fp.Release(resp)
}

func TestNewFastPathHandler(t *testing.T) {
	t.Parallel()
	h := testHandler(t, origin200("body"))
	fp := NewFastPathHandler(h)
	require.NotNil(t, fp)
	// Verify it shares the same store.
	key := BuildKey(requestInfoFromHTTP("http://example.com/test", "/test", header.Map{}), nil)
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.ContentLength, "5"),
		Body:       []byte("hello"),
		BodySize:   5,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	_ = h.store.Put(context.Background(), key, obj)
	req := &api.RawRequest{Method: "GET", Path: "/test", Host: "example.com", Scheme: "http"}
	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok)
	require.NotNil(t, resp)
	fp.Release(resp)
}

// TestFastPathHandler_VaryHit verifies that TryHit resolves Vary variants
// correctly: a request matching the stored variant's Vary key is served
// from the fast path, and a request with a different Accept-Encoding
// (no matching variant) misses.
func TestFastPathHandler_VaryHit(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	// Build a primary key for "GET /vary-example host example.com".
	reqBase := &api.RawRequest{
		Method: "GET",
		Path:   "/vary-example",
		Host:   "example.com",
		Scheme: "http",
	}
	primary := buildKeyFromRaw(reqBase, nil)

	// Store the primary object with a Vary header.
	primaryObj := &api.Object{
		Key:        primary,
		StatusCode: 200,
		Header:     headerMap(header.Vary, "Accept-Encoding"),
		VaryValue:  "Accept-Encoding",
		Body:       []byte("primary"),
		BodySize:   7,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), primary, primaryObj))

	// Build a variant key for Accept-Encoding: gzip.
	reqGzip := &api.RawRequest{
		Method:   "GET",
		Path:     "/vary-example",
		Host:     "example.com",
		Scheme:   "http",
		NHeaders: 1,
	}
	reqGzip.Headers[0] = api.RawHeader{Key: "Accept-Encoding", Value: "gzip"}
	varyKeyGzip := VariantKeyFromRaw(primary, "Accept-Encoding", reqGzip, nil)

	// Store the gzip variant under its variant key.
	gzipObj := &api.Object{
		Key:        varyKeyGzip,
		StatusCode: 200,
		Header: headerMap(header.Vary, "Accept-Encoding",
			header.ContentLength, "10"),
		VaryValue: "Accept-Encoding",
		Body:      []byte("gzip-body!"),
		BodySize:  10,
		StoredAt:  time.Now(),
		TTL:       60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), varyKeyGzip, gzipObj))

	// TryHit with Accept-Encoding: gzip — should find the variant and serve it.
	resp, ok := fp.TryHit(reqGzip, time.Now())
	require.True(t, ok, "TryHit should serve the gzip variant")
	require.NotNil(t, resp)
	assert.Equal(t, 200, resp.StatusCode)
	assert.Equal(t, "HIT", resp.CacheResult)
	assert.Equal(t, 10, resp.BytesOut)
	// Verify the body is the gzip variant, not the primary.
	require.GreaterOrEqual(t, len(resp.Buffers), 3)
	assert.Equal(t, "gzip-body!", string(resp.Buffers[2]))
	// Verify the Vary header is present in the serialized response headers.
	assert.Contains(t, string(resp.Buffers[1]), "Vary: Accept-Encoding")
	fp.Release(resp)

	// TryHit with Accept-Encoding: br — no variant stored, should miss.
	reqBr := &api.RawRequest{
		Method:   "GET",
		Path:     "/vary-example",
		Host:     "example.com",
		Scheme:   "http",
		NHeaders: 1,
	}
	reqBr.Headers[0] = api.RawHeader{Key: "Accept-Encoding", Value: "br"}
	resp2, ok := fp.TryHit(reqBr, time.Now())
	assert.False(t, ok, "TryHit should miss for br variant (not stored)")
	assert.Nil(t, resp2)
}

// TestFastPathHandler_VaryStaleHit verifies that a stale-but-SWR variant
// is served as STALE through the fast path.
func TestFastPathHandler_VaryStaleHit(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	reqBase := &api.RawRequest{
		Method: "GET",
		Path:   "/vary-stale",
		Host:   "example.com",
		Scheme: "http",
	}
	primary := buildKeyFromRaw(reqBase, nil)

	primaryObj := &api.Object{
		Key:        primary,
		StatusCode: 200,
		Header:     headerMap(header.Vary, "Accept-Encoding"),
		VaryValue:  "Accept-Encoding",
		Body:       []byte("primary"),
		BodySize:   7,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), primary, primaryObj))

	reqGzip := &api.RawRequest{
		Method:   "GET",
		Path:     "/vary-stale",
		Host:     "example.com",
		Scheme:   "http",
		NHeaders: 1,
	}
	reqGzip.Headers[0] = api.RawHeader{Key: "Accept-Encoding", Value: "gzip"}
	varyKeyGzip := VariantKeyFromRaw(primary, "Accept-Encoding", reqGzip, nil)

	// Store a stale-but-SWR gzip variant.
	gzipObj := &api.Object{
		Key:        varyKeyGzip,
		StatusCode: 200,
		Header: headerMap(header.Vary, "Accept-Encoding",
			header.ContentLength, "11"),
		VaryValue:            "Accept-Encoding",
		Body:                 []byte("stale-gzip!"),
		BodySize:             11,
		StoredAt:             time.Now().Add(-10 * time.Second),
		TTL:                  1 * time.Second,
		StaleWhileRevalidate: 60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), varyKeyGzip, gzipObj))

	resp, ok := fp.TryHit(reqGzip, time.Now())
	require.True(t, ok, "TryHit should serve stale gzip variant within SWR window")
	assert.Equal(t, "STALE", resp.CacheResult)
	assert.Equal(t, 11, resp.BytesOut)
	fp.Release(resp)
}

// TestFastPathHandler_VaryVariantMiss verifies that TryHit returns false
// when the primary object has a Vary header but the specific variant is
// not in the store (variant miss).
func TestFastPathHandler_VaryVariantMiss(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	reqBase := &api.RawRequest{
		Method: "GET",
		Path:   "/vary-miss",
		Host:   "example.com",
		Scheme: "http",
	}
	primary := buildKeyFromRaw(reqBase, nil)

	// Store only the primary (with Vary header) — no variants.
	primaryObj := &api.Object{
		Key:        primary,
		StatusCode: 200,
		Header:     headerMap(header.Vary, "Accept-Encoding"),
		VaryValue:  "Accept-Encoding",
		Body:       []byte("primary"),
		BodySize:   7,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), primary, primaryObj))

	// Verify the primary is in the store (so a miss means the variant
	// wasn't found, not that the primary was missing).
	gotObj, _, err := store.Get(context.Background(), primary)
	require.NoError(t, err)
	require.NotNil(t, gotObj, "primary must be in store for the miss to be meaningful")

	// Request with Accept-Encoding: gzip — variant key != primary, variant
	// not in store → TryHit should return false (miss).
	reqGzip := &api.RawRequest{
		Method:   "GET",
		Path:     "/vary-miss",
		Host:     "example.com",
		Scheme:   "http",
		NHeaders: 1,
	}
	reqGzip.Headers[0] = api.RawHeader{Key: "Accept-Encoding", Value: "gzip"}
	resp, ok := fp.TryHit(reqGzip, time.Now())
	assert.False(t, ok, "TryHit should miss when variant is not stored")
	assert.Nil(t, resp)
}

// TestFastPathHandler_VaryMultiField verifies that TryHit resolves
// Vary with multiple fields correctly. Two requests that differ only
// in the order of Vary field values must produce different variant
// keys if the values differ, and the same key if the values match.
func TestFastPathHandler_VaryMultiField(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	reqBase := &api.RawRequest{
		Method: "GET",
		Path:   "/vary-multi",
		Host:   "example.com",
		Scheme: "http",
	}
	primary := buildKeyFromRaw(reqBase, nil)

	primaryObj := &api.Object{
		Key:        primary,
		StatusCode: 200,
		Header:     headerMap(header.Vary, "Accept-Encoding, Accept-Language"),
		VaryValue:  "Accept-Encoding, Accept-Language",
		Body:       []byte("primary"),
		BodySize:   7,
		StoredAt:   time.Now(),
		TTL:        60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), primary, primaryObj))

	// Build variant key for Accept-Encoding: gzip, Accept-Language: en.
	reqGzipEn := &api.RawRequest{
		Method:   "GET",
		Path:     "/vary-multi",
		Host:     "example.com",
		Scheme:   "http",
		NHeaders: 2,
	}
	reqGzipEn.Headers[0] = api.RawHeader{Key: "Accept-Encoding", Value: "gzip"}
	reqGzipEn.Headers[1] = api.RawHeader{Key: "Accept-Language", Value: "en"}
	varyKeyGzipEn := VariantKeyFromRaw(primary, "Accept-Encoding, Accept-Language", reqGzipEn, nil)

	// Store the gzip+en variant.
	variantObj := &api.Object{
		Key:        varyKeyGzipEn,
		StatusCode: 200,
		Header: headerMap(header.Vary, "Accept-Encoding, Accept-Language",
			header.ContentLength, "8"),
		VaryValue: "Accept-Encoding, Accept-Language",
		Body:      []byte("gzip-en!"),
		BodySize:  8,
		StoredAt:  time.Now(),
		TTL:       60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), varyKeyGzipEn, variantObj))

	// TryHit with gzip+en — should serve the variant.
	resp, ok := fp.TryHit(reqGzipEn, time.Now())
	require.True(t, ok, "TryHit should serve the gzip+en variant")
	assert.Equal(t, "HIT", resp.CacheResult)
	assert.Equal(t, 8, resp.BytesOut)
	require.GreaterOrEqual(t, len(resp.Buffers), 3)
	assert.Equal(t, "gzip-en!", string(resp.Buffers[2]))
	fp.Release(resp)

	// TryHit with gzip+fr — different variant, not stored → miss.
	reqGzipFr := &api.RawRequest{
		Method:   "GET",
		Path:     "/vary-multi",
		Host:     "example.com",
		Scheme:   "http",
		NHeaders: 2,
	}
	reqGzipFr.Headers[0] = api.RawHeader{Key: "Accept-Encoding", Value: "gzip"}
	reqGzipFr.Headers[1] = api.RawHeader{Key: "Accept-Language", Value: "fr"}
	resp2, ok := fp.TryHit(reqGzipFr, time.Now())
	assert.False(t, ok, "TryHit should miss for gzip+fr variant (not stored)")
	assert.Nil(t, resp2)
}

// TestFastPathHandler_VarySameKey verifies that when the variant key
// equals the primary key (e.g. Vary header is empty after policy
// exclusion), TryHit serves the primary object directly without a
// second store.Get.
func TestFastPathHandler_VarySameKey(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	policy := NewKeyPolicy(nil, nil, map[string]bool{"x-trace-id": true}, nil, false, false, nil, false)
	fp := &FastPathHandler{store: store, policy: policy}

	reqBase := &api.RawRequest{
		Method: "GET",
		Path:   "/vary-same",
		Host:   "example.com",
		Scheme: "http",
	}
	primary := buildKeyFromRaw(reqBase, nil)

	primaryObj := &api.Object{
		Key:        primary,
		StatusCode: 200,
		Header: headerMap(header.Vary, "X-Trace-Id",
			header.ContentLength, "4"),
		VaryValue: "X-Trace-Id",
		Body:      []byte("body"),
		BodySize:  4,
		StoredAt:  time.Now(),
		TTL:       60 * time.Second,
	}
	require.NoError(t, store.Put(context.Background(), primary, primaryObj))

	// Request with X-Trace-Id — policy excludes it, so variant key == primary.
	req := &api.RawRequest{
		Method:   "GET",
		Path:     "/vary-same",
		Host:     "example.com",
		Scheme:   "http",
		NHeaders: 1,
	}
	req.Headers[0] = api.RawHeader{Key: "X-Trace-Id", Value: "abc123"}

	resp, ok := fp.TryHit(req, time.Now())
	require.True(t, ok, "TryHit should serve primary when variant key == primary")
	assert.Equal(t, "HIT", resp.CacheResult)
	assert.Equal(t, 4, resp.BytesOut)
	fp.Release(resp)
}

// TestFastPathHandler_BuildKeyFromRawOverflow verifies that buildKeyFromRaw
// correctly falls back to the heap buffer when the canonical key exceeds
// the 512-byte stack buffer.
func TestFastPathHandler_BuildKeyFromRawOverflow(t *testing.T) {
	t.Parallel()
	// Construct a path that exceeds 512 bytes when combined with scheme+host+query.
	longPath := "/" + strings.Repeat("a", 600)
	req := &api.RawRequest{
		Method: "GET",
		Path:   longPath,
		Host:   "example.com",
		Scheme: "http",
	}
	key := buildKeyFromRaw(req, nil)
	assert.False(t, key.IsZero(), "overflow key should not be zero")
}

// TestFastPathHandler_SchemeDefault verifies that an empty scheme
// defaults to "http" in buildKeyFromRaw.
func TestFastPathHandler_SchemeDefault(t *testing.T) {
	t.Parallel()
	reqHTTP := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: "http"}
	reqEmpty := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: ""}
	assert.Equal(t, buildKeyFromRaw(reqHTTP, nil), buildKeyFromRaw(reqEmpty, nil))
}

func TestFastPathHandler_ComposedHeadCache(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	obj := &api.Object{
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET", Path: "/", Host: "example.com", Scheme: "http",
	}, nil)
	obj.Key = key
	require.NoError(t, store.Put(context.Background(), key, obj))

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	now := time.Now()

	// First hit composes and caches the head. Bytes are captured before
	// Release — the pooled struct may be reused by the next TryHit.
	resp1, ok := fp.TryHit(req, now)
	require.True(t, ok)
	require.Contains(t, string(resp1.BuffersArr[1]), "Connection: keep-alive")
	status1 := string(resp1.BuffersArr[0])
	headers1 := string(resp1.BuffersArr[1])
	fp.Release(resp1)

	// Second hit within the same second must reuse the cached composed
	// head: identical bytes, still a valid response, and the pool header
	// buffer untouched (BufPtr nil — the composed head owns its bytes).
	// The identical timestamp is used so the second cannot roll over.
	resp2, ok := fp.TryHit(req, now)
	require.True(t, ok)
	require.Nil(t, resp2.BufPtr, "composed-head hit must not consume a pool buffer")
	require.Nil(t, resp2.HeaderBuf, "composed-head hit must not carry a pool buffer")
	assert.Equal(t, status1, string(resp2.BuffersArr[0]))
	assert.Equal(t, headers1, string(resp2.BuffersArr[1]))
	assert.Equal(t, "Hello, World!", string(resp2.BuffersArr[2]))
	fp.Release(resp2)

	// A different second recomposes (Age changes), and a Connection:
	// close request gets the close variant — different trailer, and
	// CloseConn set so callers close after the flush.
	resp3, ok := fp.TryHit(req, now.Add(1500*time.Millisecond))
	require.True(t, ok)
	fp.Release(resp3)

	reqClose := *req
	reqClose.ConnectionClose = true
	resp4, ok := fp.TryHit(&reqClose, now.Add(1500*time.Millisecond))
	require.True(t, ok)
	assert.True(t, resp4.CloseConn, "close-request hit must carry CloseConn")
	require.Contains(t, string(resp4.BuffersArr[1]), "Connection: close")
	require.NotContains(t, string(resp4.BuffersArr[1]), "Connection: keep-alive")
	fp.Release(resp4)

	// The keep-alive variant must not have been poisoned by the close
	// variant composing on the same object.
	resp5, ok := fp.TryHit(req, now.Add(1500*time.Millisecond))
	require.True(t, ok)
	assert.False(t, resp5.CloseConn)
	require.Contains(t, string(resp5.BuffersArr[1]), "Connection: keep-alive")
	fp.Release(resp5)
}

func TestFastPathHandler_HeadRequestComposedHead(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)

	obj := &api.Object{
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", "Content-Length", "13"),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	key := buildKeyFromRaw(&api.RawRequest{
		Method: "GET", Path: "/", Host: "example.com", Scheme: "http",
	}, nil)
	obj.Key = key
	require.NoError(t, store.Put(context.Background(), key, obj))

	getReq := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: "http"}
	headReq := &api.RawRequest{Method: "HEAD", Path: "/", Host: "example.com", Scheme: "http"}
	now := time.Now()

	// A GET composes the head and caches it. The status/header bytes are
	// captured before Release: the pooled response struct may be reused
	// by the very next TryHit, and reading its fields afterwards would
	// compare the struct against itself.
	respGet, ok := fp.TryHit(getReq, now)
	require.True(t, ok)
	assert.Equal(t, 13, respGet.BytesOut)
	getStatus := string(respGet.BuffersArr[0])
	getHeaders := string(respGet.BuffersArr[1])
	fp.Release(respGet)

	// A HEAD in the same second reuses the composed head bytes but
	// elides the body.
	respHead, ok := fp.TryHit(headReq, now)
	require.True(t, ok)
	assert.Equal(t, getStatus, string(respHead.BuffersArr[0]))
	assert.Equal(t, getHeaders, string(respHead.BuffersArr[1]))
	assert.Nil(t, respHead.BuffersArr[2], "HEAD must not serve a body")
	assert.Zero(t, respHead.BytesOut)
	fp.Release(respHead)
}

// peerHeaderMap13 is the common peer-fetched object header set (13-byte
// body). Content-Length must be present so serializeHead can elide it
// in favour of appendDynamicHeaders' Content-Length from BodySize.
func peerHeaderMap13() header.Map {
	return headerMap("Content-Type", "text/html", header.ContentLength, "13")
}

// newPeerFastPathHandler wires a FastPathHandler against a stub ownerFn
// that always reports a remote owner plus a stub peerFetch returning the
// given object. The stubs record the last (key, varyKey) pair and the
// fetch count for assertions.
type peerFetchStub struct {
	fp      *FastPathHandler
	mu      sync.Mutex
	key     api.Key
	varyKey string
	calls   int
	obj     *api.Object
	err     error
}

func newPeerFetchStub(obj *api.Object) *peerFetchStub {
	s := &peerFetchStub{obj: obj}
	s.fp = NewFastPathHandlerFromStore(storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20}))
	s.fp.WithPeerFetch(
		func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "10.0.0.2:8081"}, false
		},
		func(_ context.Context, _ api.PeerInfo, key api.Key, varyKey string) (*api.Object, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.key = key
			s.varyKey = varyKey
			s.calls++
			if s.err != nil {
				return nil, s.err
			}
			return s.obj, nil
		},
	)
	return s
}

func (s *peerFetchStub) snapshot() (api.Key, string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.key, s.varyKey, s.calls
}

// requestInfoFromCtxRaw builds a RequestInfo from a RawRequest so tests
// can compute BuildVaryKey exactly as the wire peers do (header.Map).
// Test-only: it copies the raw headers into a header.Map.
func requestInfoFromCtxRaw(req *api.RawRequest) RequestInfo {
	return RequestInfo{
		Header: rawHeaderMap(req),
	}
}

// rawHeaderMap converts a RawRequest's headers into a sorted header.Map
// the way the production peer branch does (reqHeaderMapFromRaw interns
// keys so wire-typed casing matches the fasthttp-normalized slow path).
func rawHeaderMap(req *api.RawRequest) header.Map {
	return reqHeaderMapFromRaw(req)
}

// TestFastPathHandler_PeerHit verifies the acceptance criteria of issue
// #636: on a local miss with a remote owner, the fast path consults the
// owner, peer-fetches, and serves the object with source "peer" —
// with the variant assertion derived from the request's selecting
// headers ("" for a plain key, the recomputed variant key when the peer
// object Varies). Freshness and the response CC are evaluated like any
// fast-path hit.
func TestFastPathHandler_PeerHit(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	key := buildKeyFromRaw(req, nil)
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     peerHeaderMap13(),
		Body:       []byte("Hello, World!"),
		BodySize:   13,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	stub := newPeerFetchStub(obj)

	resp, ok := stub.fp.TryHit(req, time.Now())
	require.True(t, ok, "peer fetch must be served as a fast-path hit")
	require.NotNil(t, resp)
	assert.Equal(t, 200, resp.StatusCode)
	assert.Equal(t, "HIT", resp.CacheResult)
	assert.Equal(t, string(api.SourcePeer), resp.Source)
	assert.Equal(t, 13, resp.BytesOut)
	require.GreaterOrEqual(t, len(resp.Buffers), 3)
	assert.Equal(t, "Hello, World!", string(resp.Buffers[2]))
	assert.NotContains(t, string(resp.Buffers[1]), "X-Cache-Source")
	fpKey, varyAssertion, calls := stub.snapshot()
	assert.Equal(t, key, fpKey)
	assert.Equal(t, "", varyAssertion, "plain key miss sends an empty Vary assertion")
	assert.Equal(t, 1, calls)
	stub.fp.Release(resp)
}

// TestFastPathHandler_PeerHitStale pins the stale branch: a peer object
// inside its SWR window is served as STALE through the fast path,
// mirroring the slow path's servePeerHit. No SWR background revalidation
// fires — revalidation is the owner's responsibility (issue #509).
func TestFastPathHandler_PeerHitStale(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-stale",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	key := buildKeyFromRaw(req, nil)
	obj := &api.Object{
		Key:                  key,
		StatusCode:           200,
		Header:               peerHeaderMap13(),
		Body:                 []byte("Hello, World!"),
		BodySize:             13,
		StoredAt:             time.Now().Add(-90 * time.Second),
		TTL:                  60 * time.Second,
		StaleWhileRevalidate: 600 * time.Second,
	}
	stub := newPeerFetchStub(obj)

	resp, ok := stub.fp.TryHit(req, time.Now())
	require.True(t, ok, "stale-within-SWR peer object must be served")
	require.NotNil(t, resp)
	assert.Equal(t, "STALE", resp.CacheResult)
	assert.Equal(t, string(api.SourcePeer), resp.Source)
	assert.Contains(t, string(resp.Buffers[1]), `110 - "Response is Stale"`)
	stub.fp.Release(resp)
}

// TestFastPathHandler_PeerMissFallsThrough pins the fallback contract:
// a peer miss (nil, nil) returns (nil, false) so the L1 parser
// hands the request to the slow path, which falls through to origin —
// exactly the pre-change behaviour for local misses.
func TestFastPathHandler_PeerMissFallsThrough(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-miss",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	obj := &api.Object{Key: buildKeyFromRaw(req, nil)}
	stub := newPeerFetchStub(obj)
	stub.mu.Lock()
	stub.obj = nil // peer miss
	stub.mu.Unlock()

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok, "peer miss must fall through to the slow path")
	assert.Nil(t, resp)
}

// TestFastPathHandler_PeerErrorFallsThrough pins the error contract:
// peer-fetch network errors are treated as misses (origin fallback), as
// on the slow path (handler.go handleCacheMiss).
func TestFastPathHandler_PeerErrorFallsThrough(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-err",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	obj := &api.Object{Key: buildKeyFromRaw(req, nil)}
	stub := newPeerFetchStub(obj)
	stub.mu.Lock()
	stub.err = context.DeadlineExceeded
	stub.mu.Unlock()

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok)
	assert.Nil(t, resp)
}

// TestFastPathHandler_PeerNotOwnerSkipsFetch pins the owner check: keys
// this node owns never trigger a peer RPC (mirror of handleCacheMiss).
func TestFastPathHandler_PeerNotOwnerSkipsFetch(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-local",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	obj := &api.Object{Key: buildKeyFromRaw(req, nil)}
	stub := newPeerFetchStub(obj)
	stub.fp.WithPeerFetch(
		func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "10.0.0.2:8081"}, true // local
		},
		func(_ context.Context, _ api.PeerInfo, _ api.Key, _ string) (*api.Object, error) {
			t.Error("peerFetch must not be called for locally owned keys")
			return nil, nil
		},
	)

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok)
	assert.Nil(t, resp)
}

// TestFastPathHandler_PeerNilFetchFallsThrough pins the nil peerFetch
// contract: handlers wired without a fetcher (single-node, eventual
// mode) behave exactly as before — miss falls through.
func TestFastPathHandler_PeerNilFetchFallsThrough(t *testing.T) {
	t.Parallel()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
	fp := NewFastPathHandlerFromStore(store)
	fp.WithPeerFetch(
		func(key api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "10.0.0.2:8081"}, false
		},
		nil,
	)

	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-nil",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	resp, ok := fp.TryHit(req, time.Now())
	assert.False(t, ok)
	assert.Nil(t, resp)
}

// TestFastPathHandler_PeerWrongVariantFallsBack is the fast-path
// counterpart of TestHandleCacheMiss_PeerFetchWrongVariant (issue #630):
// the peer answers a variant-selecting request with another variant's
// body (or the primary-key resolver whose VaryKey is blank by
// protocol). The recomputed Vary assertion mismatches the returned
// VaryKey, so the fast path must NOT serve the foreign body — it falls
// back to the slow path, which re-fetches from origin.
func TestFastPathHandler_PeerWrongVariantFallsBack(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-wrong-variant",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
		NHeaders:    1,
	}
	req.Headers[0] = api.RawHeader{Key: "X-Region", Value: "US"}
	req.RecomputeScanFlags()

	// The peer serves a body cached for a different market: the stored
	// VaryKey corresponds to the fr request, not ours.
	otherReq := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-wrong-variant",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
		NHeaders:    1,
	}
	otherReq.Headers[0] = api.RawHeader{Key: "X-Region", Value: "fr"}
	obj := &api.Object{
		StatusCode: 200,
		Header:     peerHeaderMap13(),
		VaryValue:  "X-Region",
		VaryKey:    BuildVaryKey("X-Region", requestInfoFromCtxRaw(otherReq).Header, nil),
		Body:       []byte("foreign-market"),
		BodySize:   14,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	stub := newPeerFetchStub(obj)

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok, "foreign variant body must not be served from the fast path")
	assert.Nil(t, resp)
}

// TestFastPathHandler_PeerMatchingVariantServed pins the response-side
// variant gate on the peer branch: a peer answer for a plain-key fetch
// that carries a Vary dimension matching the request's selecting
// headers is served with the peer source. The fetch itself asserts ""
// (accept-any — a plain miss has no stored resolver to read an
// assertion from), so the gate below is the only defense.
func TestFastPathHandler_PeerMatchingVariantServed(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-right-variant",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
		NHeaders:    1,
	}
	req.Headers[0] = api.RawHeader{Key: "X-Region", Value: "US"}
	req.RecomputeScanFlags()
	obj := &api.Object{
		StatusCode: 200,
		Header:     headerMap("Content-Type", "text/html", header.ContentLength, "9", header.Vary, "X-Region"),
		VaryValue:  "X-Region",
		VaryKey:    BuildVaryKey("X-Region", requestInfoFromCtxRaw(req).Header, nil),
		Body:       []byte("us-market"),
		BodySize:   9,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	stub := newPeerFetchStub(obj)

	resp, ok := stub.fp.TryHit(req, time.Now())
	require.True(t, ok, "matching variant must be served from the fast path")
	require.NotNil(t, resp)
	assert.Equal(t, "HIT", resp.CacheResult)
	assert.Equal(t, string(api.SourcePeer), resp.Source)
	assert.Equal(t, "us-market", string(resp.Buffers[2]))

	_, varyAssertion, _ := stub.snapshot()
	assert.Equal(t, "", varyAssertion, "plain-key miss asserts accept-any")
	stub.fp.Release(resp)
}

// TestFastPathHandler_PeerStaleNotServedWhenRevalidationRequired pins
// RFC 9111 §5.2.2.2 on the peer path: a stale must-revalidate object
// from a peer is not served (falls through), matching the shared evaluate.
func TestFastPathHandler_PeerStaleNotServedWhenRevalidationRequired(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-must-reval",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	key := buildKeyFromRaw(req, nil)
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header: headerMap("Content-Type", "text/html", header.ContentLength, "13",
			header.CacheControl, "max-age=60, must-revalidate"),
		CacheControl:       "max-age=60, must-revalidate",
		RespMustRevalidate: true,
		Body:               []byte("Hello, World!"),
		BodySize:           13,
		StoredAt:           time.Now().Add(-90 * time.Second),
		TTL:                60 * time.Second,
	}
	stub := newPeerFetchStub(obj)

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok, "stale must-revalidate peer object must fall through")
	assert.Nil(t, resp)
}

// TestFastPathHandler_PeerMissFlagsOwnerMiss pins the slow-path hint:
// a definitive owner miss (nil object, nil error) sets
// RawRequest.OwnerMiss so the slow path (handleCacheMiss) skips the
// duplicate owner lookup + peer RPC and goes straight to origin.
func TestFastPathHandler_PeerMissFlagsOwnerMiss(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-miss-hint",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	obj := &api.Object{Key: buildKeyFromRaw(req, nil)}
	stub := newPeerFetchStub(obj)
	stub.mu.Lock()
	stub.obj = nil // peer miss
	stub.mu.Unlock()

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok)
	assert.Nil(t, resp)
	assert.True(t, req.OwnerMiss, "definitive owner miss must flag RawRequest.OwnerMiss")
}

// TestFastPathHandler_ResolverAnswerSetsOwnerResolver pins the ADR-0068
// transfer: when the owner answers the fast path's bare primary-key ask
// with the metadata-only resolver, the fast path hands it to the slow
// path via RawRequest.OwnerResolver so the two-step variant resolution
// runs WITHOUT repeating the identical bare ask. No boolean hint is
// set — the object itself is the hint, and its Key is the identity
// proof the slow path verifies before reuse.
func TestFastPathHandler_ResolverAnswerSetsOwnerResolver(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/resolver-transfer",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	key := buildKeyFromRaw(req, nil)
	resolver := &api.Object{
		Key:        key,
		PairedKey:  api.Key{0x2a},
		VaryValue:  "X-Test-Variant",
		StatusCode: 200,
		StoredAt:   time.Now(),
		TTL:        time.Minute,
	}
	resolver.Header = header.NewMap(1)
	resolver.Header.AppendEntry("Cache-Control", "max-age=60")
	stub := newPeerFetchStub(resolver)

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok, "a metadata-only resolver is never servable from the fast path")
	assert.Nil(t, resp)
	require.NotNil(t, req.OwnerResolver, "the fetched resolver must be handed to the slow path")
	assert.Same(t, resolver, req.OwnerResolver)
	assert.True(t, isPeerResolverMetadata(req.OwnerResolver))
	assert.False(t, req.OwnerMiss, "a resolver answer is not a definitive miss")
	assert.False(t, req.OwnerGateReject, "a resolver answer is not a gate rejection")
	assert.False(t, req.OwnerShed)
}

// TestFastPathHandler_PeerErrorDoesNotFlagOwnerMiss pins that a
// peer-fetch error never sets the hint: the slow path's second attempt
// is a legitimate retry for transient failures.
func TestFastPathHandler_PeerErrorDoesNotFlagOwnerMiss(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-err-hint",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	obj := &api.Object{Key: buildKeyFromRaw(req, nil)}
	stub := newPeerFetchStub(obj)
	stub.mu.Lock()
	stub.err = context.DeadlineExceeded
	stub.mu.Unlock()

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok)
	assert.Nil(t, resp)
	assert.False(t, req.OwnerMiss, "peer-fetch error must not flag OwnerMiss (slow path retries)")
}

// TestFastPathHandler_PeerShedFlagsOwnerShed pins that a peer-fetch shed
// (ErrPeerFetchShed) sets RawRequest.OwnerShed so the slow path skips
// the peer retry and goes straight to origin.
func TestFastPathHandler_PeerShedFlagsOwnerShed(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-shed-hint",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	obj := &api.Object{Key: buildKeyFromRaw(req, nil)}
	stub := newPeerFetchStub(obj)
	stub.mu.Lock()
	stub.err = api.ErrPeerFetchShed
	stub.mu.Unlock()

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok)
	assert.Nil(t, resp)
	assert.True(t, req.OwnerShed, "peer fetch shed must flag RawRequest.OwnerShed")
	assert.False(t, req.OwnerMiss, "peer fetch shed must not flag OwnerMiss")
}

// TestFastPathHandler_PeerGateRejectionDoesNotFlagOwnerMiss pins that a
// Vary-gate rejection never sets the hint: the peer answered with an
// object, so this is not a definitive miss — the slow path's gate runs
// with the route's key policy and may legitimately accept what the
// policy-less fast-path gate rejected (see peerGateMatchesVary).
func TestFastPathHandler_PeerGateRejectionDoesNotFlagOwnerMiss(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-wrong-variant-hint",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
		NHeaders:    1,
	}
	req.Headers[0] = api.RawHeader{Key: "X-Region", Value: "US"}
	req.RecomputeScanFlags()

	otherReq := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-wrong-variant-hint",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
		NHeaders:    1,
	}
	otherReq.Headers[0] = api.RawHeader{Key: "X-Region", Value: "fr"}
	obj := &api.Object{
		StatusCode: 200,
		Header:     peerHeaderMap13(),
		VaryValue:  "X-Region",
		VaryKey:    BuildVaryKey("X-Region", requestInfoFromCtxRaw(otherReq).Header, nil),
		Body:       []byte("foreign-market"),
		BodySize:   14,
		StoredAt:   time.Now(),
		TTL:        600 * time.Second,
	}
	stub := newPeerFetchStub(obj)

	resp, ok := stub.fp.TryHit(req, time.Now())
	assert.False(t, ok, "foreign variant body must not be served from the fast path")
	assert.Nil(t, resp)
	assert.False(t, req.OwnerMiss, "gate rejection must not flag OwnerMiss (different semantics)")
	assert.True(t, req.OwnerGateReject,
		"gate rejection must flag OwnerGateReject (nil-policy slow path skips the duplicate RPC)")
}

// TestFastPathHandler_PeerDecodedObjectTransientFields pins the wire
// codec contract: a peer-fetched object arrives with the transient
// fields (CacheControl, RespNoCache, HasDate) zeroed — exactly what
// storage.DecodeObject produces. tryPeerFetch must re-derive them from
// the headers so a no-cache peer body is never served as a HIT (RFC
// 9111 §5.2.2.4) and a Date-less body synthesizes its own Date.
func TestFastPathHandler_PeerDecodedObjectTransientFields(t *testing.T) {
	t.Parallel()
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/peer-decoded",
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	key := buildKeyFromRaw(req, nil)

	// Simulate the wire: CacheControl/RespNoCache/RespMustRevalidate/HasDate
	// zeroed, only the raw headers travel (peerfetch.go Fetch → DecodeObject).
	obj := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header: headerMap("Content-Type", "text/html",
			header.ContentLength, "13",
			header.CacheControl, "max-age=600"),
		Body:     []byte("Hello, World!"),
		BodySize: 13,
		StoredAt: time.Now(),
		TTL:      600 * time.Second,
	}
	stub := newPeerFetchStub(obj)

	resp, ok := stub.fp.TryHit(req, time.Now())
	require.True(t, ok, "fresh decoded peer object must be served")
	require.NotNil(t, resp)
	assert.Equal(t, "HIT", resp.CacheResult)
	assert.Contains(t, string(resp.Buffers[1]), "Date: ")
	assert.False(t, obj.RespNoCache, "derived flags must not leak as stale state")
	stub.fp.Release(resp)

	// The same wire form with no-cache in the headers must be rejected —
	// the derivation must run BEFORE the freshness gate.
	objNoCache := &api.Object{
		Key:        key,
		StatusCode: 200,
		Header: headerMap("Content-Type", "text/html",
			header.ContentLength, "13",
			header.CacheControl, "no-cache"),
		Body:     []byte("Hello, World!"),
		BodySize: 13,
		StoredAt: time.Now(),
		TTL:      600 * time.Second,
	}
	stub2 := newPeerFetchStub(objNoCache)
	resp2, ok2 := stub2.fp.TryHit(req, time.Now())
	assert.False(t, ok2, "decoded peer object with no-cache must fall through")
	assert.Nil(t, resp2)
}

// TestPeerVaryGateHeaderParity pins the two-parsers contract the
// peer-branch variant gate depends on (issue #630): peerObj.VaryKey was
// computed by the OWNER from its fasthttp-parsed request (headerFromCtx
// over RequestHeader.All), while the gate recomputes it from the
// h1parser's raw header view (reqHeaderMapFromRaw). Both parsers must
// agree for the same wire bytes, or every Vary'd peer hit silently
// falls through (correct but dead acceleration).
//
// Pinned agreements:
//   - non-canonical key casing (both paths canonicalize before lookup:
//     fasthttp normalizes on parse, the raw path via header.InternKey)
//   - leading OWS in values (both parsers strip it: h1parser skips
//     spaces after the colon, fasthttp's headerScanner trims both ends)
//   - trailing OWS in values (h1parser keeps it, fasthttp trims it;
//     reqHeaderMapFromRaw right-trims to close the gap)
//   - duplicate Vary-relevant headers (both views keep the entries;
//     Map.Get returns the first occurrence in each)
//
// With all cases pinned, the two views are byte-identical for
// BuildVaryKey purposes — which is what makes the slow path's
// gate-rejection skip (api.RawRequest.OwnerGateReject) sound.
func TestPeerVaryGateHeaderParity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		wire string
	}{
		{
			name: "canonical key",
			wire: "GET /v HTTP/1.1\r\nHost: example.com\r\nX-Region: US\r\n\r\n",
		},
		{
			name: "non-canonical key casing",
			wire: "GET /v HTTP/1.1\r\nHost: example.com\r\nx-region: US\r\n\r\n",
		},
		{
			name: "leading OWS in value",
			wire: "GET /v HTTP/1.1\r\nHost: example.com\r\nX-Region: \tUS\r\n\r\n",
		},
		{
			name: "trailing OWS in value",
			wire: "GET /v HTTP/1.1\r\nHost: example.com\r\nX-Region: US \t\r\n\r\n",
		},
		{
			name: "duplicate vary header first wins",
			wire: "GET /v HTTP/1.1\r\nHost: example.com\r\nX-Region: US\r\nX-Region: EU\r\n\r\n",
		},
		{
			name: "list-valued vary field",
			wire: "GET /v HTTP/1.1\r\nHost: example.com\r\nAccept-Encoding: gzip, br\r\n\r\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The h1parser view: parse the request head with the real
			// production header stage (parseHeaders is package-private
			// upstream; ParseHeadersForTest is the bridge).
			var scratch api.RawRequest
			require.NoError(t, h1parser.ParseHeadersForTest([]byte(tt.wire), &scratch))
			req := &scratch

			fastView := reqHeaderMapFromRaw(req)

			// The owner's view: the same wire bytes re-parsed by
			// fasthttp (handleFallThrough replays the head through
			// Request.Read, the owner sees this map).
			var rctx fasthttp.RequestCtx
			require.NoError(t, rctx.Request.Read(bufio.NewReader(bytes.NewReader([]byte(tt.wire)))))
			fasthttpView := headerFromCtx(&rctx)

			raw := BuildVaryKey("X-Region", fastView, nil)
			slow := BuildVaryKey("X-Region", fasthttpView, nil)
			assert.Equal(t, slow, raw,
				"raw and fasthttp views must compute identical Vary keys for the same wire bytes")
		})
	}
}

// TestFastPathHitEmitsSingleDateLine pins the doorman "duplicate
// header" regression (ADR-0053): a fast-path hit over an object whose
// HasDate flag was lost on the wire (peer-put decode of a pre-v6 blob)
// used to emit the stored Date from the static head AND a synthesized
// one from appendDynamicHeaders. Whatever the flags say, the composed
// wire head must contain exactly one Date line.
func TestFastPathHitEmitsSingleDateLine(t *testing.T) {
	t.Parallel()
	countDateLines := func(head []byte) int {
		return strings.Count(string(head), "\r\nDate: ")
	}

	t.Run("object with a stored Date and HasDate true", func(t *testing.T) {
		t.Parallel()
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
		fp := NewFastPathHandlerFromStore(store)
		req := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: "http"}
		key := buildKeyFromRaw(req, nil)
		hm := header.NewMap(4)
		hm.Set(header.Date, "Thu, 01 Oct 2026 13:12:02 GMT")
		hm.Set(header.CacheControl, "public, max-age=600")
		hm.Set(header.ContentType, "text/html")
		obj := &api.Object{
			Key:        key,
			StatusCode: 200,
			Header:     hm,
			Body:       []byte("hello"),
			BodySize:   5,
			StoredAt:   time.Now(),
			TTL:        60 * time.Second,
			HasDate:    true,
		}
		require.NoError(t, store.Put(context.Background(), key, obj))
		resp, ok := fp.TryHit(req, time.Now())
		require.True(t, ok)
		require.NotNil(t, resp)
		assert.Equal(t, 1, countDateLines(resp.HeaderBuf),
			"the stored origin Date must be the only Date line on the wire")
		fp.Release(resp)
	})

	t.Run("object whose HasDate flag was lost on the wire (pre-v6 decode)", func(t *testing.T) {
		t.Parallel()
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
		fp := NewFastPathHandlerFromStore(store)
		req := &api.RawRequest{Method: "GET", Path: "/", Host: "example.com", Scheme: "http"}
		key := buildKeyFromRaw(req, nil)
		hm := header.NewMap(4)
		hm.Set(header.Date, "Thu, 01 Oct 2026 13:12:02 GMT")
		hm.Set(header.CacheControl, "public, max-age=600")
		hm.Set(header.ContentType, "text/html")
		// HasDate deliberately false while the map still carries Date:
		// exactly what the v5 wire decode produced on the owner after a
		// peer put (ADR-0053). The head must still contain only one Date.
		obj := &api.Object{
			Key:        key,
			StatusCode: 200,
			Header:     hm,
			Body:       []byte("hello"),
			BodySize:   5,
			StoredAt:   time.Now(),
			TTL:        60 * time.Second,
		}
		require.NoError(t, store.Put(context.Background(), key, obj))
		resp, ok := fp.TryHit(req, time.Now())
		require.True(t, ok)
		require.NotNil(t, resp)
		assert.Equal(t, 1, countDateLines(resp.HeaderBuf),
			"a lost HasDate flag must not duplicate the Date line (doorman duplicate-header storm)")
		fp.Release(resp)
	})
}

// TestFastPathHandler_ConfigDerivedSkipsBareAsk pins the ADR-0071
// fast-path gate: on a route whose KeyPolicy alone determines the Vary
// list, the primary key only ever holds the metadata-only resolver, so
// the bare ask can never return a body — tryPeerFetch must skip it
// entirely (no RPC, no owner hints: the owner was not asked) and let the
// slow path run the derived variant-key ask. A route without key headers
// keeps the bare ask and its OwnerMiss hint.
func TestFastPathHandler_ConfigDerivedSkipsBareAsk(t *testing.T) {
	t.Parallel()

	type ask struct {
		key       api.Key
		assertion string
	}
	newCase := func(t *testing.T, policy *KeyPolicy) (asks []ask, ok bool, req *api.RawRequest) {
		t.Helper()
		store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20})
		ownerFn := func(api.Key) (api.PeerInfo, bool) {
			return api.PeerInfo{Addr: "owner:1"}, false
		}
		peerFetch := func(_ context.Context, _ api.PeerInfo, key api.Key, assertion string) (*api.Object, error) {
			asks = append(asks, ask{key: key, assertion: assertion})
			return nil, nil
		}
		h := NewHandler(HandlerConfig{
			Store:     store,
			Policy:    policy,
			OwnerFn:   ownerFn,
			PeerFetch: peerFetch,
		})
		fp := NewFastPathHandler(h).WithPeerFetch(ownerFn, peerFetch)
		req = &api.RawRequest{
			Method:      "GET",
			Path:        "/derived",
			Host:        "example.com",
			Scheme:      "http",
			HTTPVersion: "HTTP/1.1",
			NHeaders:    1,
		}
		req.Headers[0] = api.RawHeader{Key: "X-Test-Variant", Value: "a"}
		resp, hit := fp.TryHit(req, time.Now())
		require.Nil(t, resp)
		return asks, hit, req
	}

	asks, hit, req := newCase(t, NewKeyPolicy(nil, nil, nil, nil, false, false, []string{"X-Test-Variant"}, false))
	require.False(t, hit)
	require.Empty(t, asks,
		"no bare ask on a config-derived route: the slow path runs the derived variant-key ask")
	require.Nil(t, req.OwnerResolver, "no resolver was fetched, so none is transferred")
	require.False(t, req.OwnerMiss, "the owner was not asked — no miss hint may suppress the slow path")

	asks, hit, _ = newCase(t, nil)
	require.False(t, hit)
	require.Len(t, asks, 1, "a route without key headers keeps the bare primary-key ask")
	require.False(t, asks[0].key.IsZero(), "the bare ask carries the primary key")
	require.Empty(t, asks[0].assertion, "the cold ask carries no assertion — no local Vary context")
}

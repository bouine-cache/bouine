package cache

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// sentinelBody stands in for the body of an object whose body the store handed apart, where the
// slab leaves memory that eviction recycles: a path that serves or keeps the stored body instead
// of the copy shows it.
var sentinelBody = []byte("the stored body was read")

// sentinelStore is a store that hands the body apart as a slab-backed hot store does, then gives
// the object the sentinel as its own Body.
type sentinelStore struct {
	storage.Store
}

func newSentinelStore(t *testing.T) *sentinelStore {
	t.Helper()
	inner := storage.NewHotStoreSimulatedSlab(storage.HotConfig{MaxBytes: 1 << 20})
	t.Cleanup(func() { _ = inner.Close(context.Background()) })
	return &sentinelStore{Store: inner}
}

// GetWithBody leaves obj.Body unreadable on purpose: only the copy may be served from here on.
func (s *sentinelStore) GetWithBody(ctx context.Context, key api.Key) (*api.Object, *[]byte, api.Source, error) {
	obj, body, src, err := s.Store.(bodyStore).GetWithBody(ctx, key)
	if body == nil {
		return obj, body, src, err
	}
	return obj.CloneForReturn(sentinelBody), body, src, err
}

// visit marks the stored object visited, so the next lookup hands its body apart: a lookup that
// finds it unvisited answers with a clone that owns its body.
func visit(t *testing.T, s *sentinelStore, key api.Key) {
	t.Helper()
	obj, _, err := s.Get(context.Background(), key)
	require.NoError(t, err)
	require.NotNil(t, obj)
}

// TestFastPath_BodyHandedApartIsServed: the fast path serves the copy the store handed apart, on
// its first response for an object and on the later ones, never the stored body.
func TestFastPath_BodyHandedApartIsServed(t *testing.T) {
	store := newSentinelStore(t)
	fp := NewFastPathHandlerFromStore(store)

	req := &api.RawRequest{Method: "GET", Path: "/handed-apart", Host: "example.com", Scheme: "http"}
	obj := freshObj(time.Minute)
	obj.Key = buildKeyFromRaw(req, nil)
	require.NoError(t, store.Put(context.Background(), obj.Key, obj))
	visit(t, store, obj.Key)

	for range 3 {
		resp, ok := fp.TryHit(req, time.Now())
		require.True(t, ok)
		assert.Equal(t, obj.Body, resp.Buffers[2], "the response serves the copy")
		fp.Release(resp)
	}
}

// handedApartCase is one request served by the full handler from an object whose body the store
// handed apart.
type handedApartCase struct {
	name    string
	object  func(key api.Key) *api.Object
	origin  fasthttp.RequestHandler
	request func(url string) *fasthttp.RequestCtx
	owner   bool
	status  int
	result  string
	body    string
}

func freshGet(url string) *fasthttp.RequestCtx {
	return testCtx("GET", url)
}

func rangeGet(url string) *fasthttp.RequestCtx {
	return testCtxWithHeader("GET", url, header.Range, "bytes=1-3")
}

// TestHandler_BodyHandedApartIsServed: every path of the full handler that serves, or keeps to
// serve later, an object whose body the store handed apart uses the copy, never the stored body.
func TestHandler_BodyHandedApartIsServed(t *testing.T) {
	unavailable := func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusServiceUnavailable) }
	freshOrigin := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(fasthttp.StatusOK)
		_, _ = ctx.Write([]byte("new"))
	}
	storedAgo := func(age time.Duration) func(key api.Key) *api.Object {
		return func(key api.Key) *api.Object {
			obj := freshObj(time.Minute)
			obj.Key = key
			obj.StoredAt = time.Now().Add(-age)
			return obj
		}
	}
	staleWithinSWR := func(key api.Key) *api.Object {
		obj := storedAgo(70 * time.Second)(key)
		obj.StaleWhileRevalidate = time.Minute
		return obj
	}
	cases := []handedApartCase{
		{
			name: "hit", object: storedAgo(0), request: freshGet,
			status: fasthttp.StatusOK, result: "HIT", body: "cached",
		},
		{
			name: "range", object: storedAgo(0), request: rangeGet,
			status: fasthttp.StatusPartialContent, result: "HIT", body: "ach",
		},
		{
			name: "stale while revalidating", object: staleWithinSWR, origin: freshOrigin, request: freshGet,
			status: fasthttp.StatusOK, result: "STALE", body: "cached",
		},
		{
			name: "revalidation fails on the owner", object: storedAgo(70 * time.Second), origin: unavailable,
			request: freshGet, owner: true,
			status: fasthttp.StatusOK, result: "STALE", body: "cached",
		},
		{
			name: "revalidation fails on a non-owner", object: storedAgo(70 * time.Second), origin: unavailable,
			request: freshGet, owner: false,
			status: fasthttp.StatusOK, result: "STALE", body: "cached",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newSentinelStore(t)
			cfg := HandlerConfig{
				Upstream: tc.origin, FastClient: &testFastClient{handler: tc.origin}, Store: store,
			}
			if !tc.owner {
				cfg.OwnerFn = func(api.Key) (api.PeerInfo, bool) {
					return api.PeerInfo{Addr: "owner:8080"}, false
				}
				cfg.PeerFetch = func(context.Context, api.PeerInfo, api.Key, string) (*api.Object, error) {
					return nil, errors.New("owner unreachable")
				}
			}
			h := NewHandler(cfg)
			t.Cleanup(func() { require.NoError(t, h.Close(context.Background())) })

			ctx := tc.request("http://example.com/handed-apart/" + tc.name)
			obj := tc.object(h.buildKey(ctx))
			require.NoError(t, h.store.Put(context.Background(), obj.Key, obj))
			visit(t, store, obj.Key)

			h.ServeRequest(ctx)
			assert.Equal(t, tc.status, respCode(ctx))
			assert.Equal(t, tc.result, respHeader(ctx, header.XCache))
			assert.Equal(t, tc.body, respBody(ctx), "the response carries the copy the store handed apart")
		})
	}
}

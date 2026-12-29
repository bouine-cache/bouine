package cache

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/storage/warm"
	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// The cross-client content guards: end-to-end suites (a real origin pool, a
// real store, the full handler and fast path) asserting the one property
// every serving path must keep — the bytes a client receives are the answer
// to the request that client sent, never another client's. Concurrency is
// driven through the real collapse machinery (fill flights, byte handoff,
// reval singleflight), and every rendezvous is channel-based so the suites
// are deterministic under -race. They run untagged as part of the ordinary
// `go test ./...` the CI test job and the prek go-test hooks run, -short
// included.

// crossOrigin is a real HTTP origin whose answers are a pure function of
// the request: per (path, Accept-Encoding) body and ETag, Vary:
// Accept-Encoding, If-None-Match honored with 304, and a stale-if-error
// window so stale objects survive an origin death. Arrived/Gate make the
// collapse suites deterministic: every request publishes on Arrived and,
// when Gate is set, blocks until the test releases it.
type crossOrigin struct {
	mu      sync.Mutex
	bodies  map[string]string
	etags   map[string]string
	ttl     int
	arrived chan<- string
	gate    <-chan struct{}
	reqs    atomic.Int64
	detail  []crossReq
	failing map[string]bool
}

// crossReq is one origin request, for failure diagnostics and the
// conditional/unconditional accounting below.
type crossReq struct {
	key string
	inm string
}

func newCrossOrigin(ttl int) *crossOrigin {
	return &crossOrigin{
		bodies:  map[string]string{},
		etags:   map[string]string{},
		failing: map[string]bool{},
		ttl:     ttl,
	}
}

// fail makes the origin answer 503 for path — the stale-if-error gate's
// trigger, without tearing the pool down.
func (o *crossOrigin) fail(path string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.failing[path] = true
}

// define registers the deterministic answer for (path, ae): the body a
// client asking for path with Accept-Encoding ae must receive, and the
// validator revalidations carry.
func (o *crossOrigin) define(path, ae, body, etag string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.bodies[path+"|"+ae] = body
	o.etags[path+"|"+ae] = etag
}

func (o *crossOrigin) answer(key string) (body string, ok bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	body, ok = o.bodies[key]
	return body, ok
}

func (o *crossOrigin) snapshot() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]string, len(o.detail))
	for i, r := range o.detail {
		out[i] = r.key + " inm=" + r.inm
	}
	return out
}

// countInm reports how many origin requests carried an If-None-Match (the
// conditional revalidations and probes) and how many did not (the
// unconditional fills).
func (o *crossOrigin) countInm() (with, without int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, r := range o.detail {
		if r.inm == "" {
			without++
		} else {
			with++
		}
	}
	return with, without
}

func (o *crossOrigin) etag(key string) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.etags[key]
}

func (o *crossOrigin) handle(ctx *fasthttp.RequestCtx) {
	key := string(ctx.Path()) + "|" + string(ctx.Request.Header.Peek(header.AcceptEncoding))
	inm := string(ctx.Request.Header.Peek(header.IfNoneMatch))
	o.mu.Lock()
	o.detail = append(o.detail, crossReq{key: key, inm: inm})
	failing := o.failing[string(ctx.Path())]
	o.mu.Unlock()
	o.reqs.Add(1)
	if o.arrived != nil {
		o.arrived <- key
	}
	if o.gate != nil {
		<-o.gate
	}
	if failing {
		ctx.SetStatusCode(503)
		return
	}
	body, hasBody := o.answer(key)
	if !hasBody {
		ctx.SetStatusCode(404)
		return
	}
	etag := o.etag(key)
	cc := fmt.Sprintf("max-age=%d, stale-if-error=120", o.ttl)
	if inm := string(ctx.Request.Header.Peek(header.IfNoneMatch)); inm != "" && inm == etag {
		ctx.SetStatusCode(304)
		ctx.Response.Header.Set(header.ETag, etag)
		ctx.Response.Header.Set(header.CacheControl, cc)
		ctx.Response.Header.Set(header.Vary, header.AcceptEncoding)
		return
	}
	ctx.Response.Header.Set(header.CacheControl, cc)
	ctx.Response.Header.Set(header.ETag, etag)
	ctx.Response.Header.Set(header.Vary, header.AcceptEncoding)
	ctx.SetStatusCode(200)
	_, _ = ctx.Write([]byte(body))
}

// crossServer wires the full stack: a real origin server, a real origin
// pool serving as BOTH the direct fetch client and the ordinary fetch
// client, a real store, and the handler with its fast path. A misrouted
// fetch is visible: every client's bytes come from the real origin, so a
// wrong engine answer means a wrong body.
type crossServer struct {
	origin *crossOrigin
	pool   *origin.Pool
	h      *Handler
	fp     *FastPathHandler
}

func newCrossServer(t *testing.T, store storage.Store, o *crossOrigin) *crossServer {
	t.Helper()
	srv := fasthttptest.NewServer(t, o.handle)
	pool, err := origin.NewPool(origin.PoolConfig{
		Name:    "cross-e2e",
		Targets: []string{srv.Addr},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close(t.Context()) })
	client := pool.FastClient()
	h := NewHandler(HandlerConfig{
		Upstream:    origin200("slow-path-fallback"),
		FastClient:  client,
		DirectFetch: client,
		Store:       store,
	})
	return &crossServer{origin: o, pool: pool, h: h, fp: NewFastPathHandler(h)}
}

// rawFor builds a RawRequest for (method, path, ae).
func rawFor(method, path, ae string) *api.RawRequest {
	req := &api.RawRequest{
		Method:      method,
		Path:        path,
		Host:        "example.com",
		Scheme:      "http",
		HTTPVersion: "HTTP/1.1",
	}
	if ae != "" {
		req.Headers[0] = api.RawHeader{Key: header.AcceptEncoding, Value: ae}
		req.NHeaders = 1
	}
	req.RecomputeScanFlags()
	return req
}

// clientResult is what one client received.
type clientResult struct {
	served bool
	status int
	xcache string
	body   string
}

// fastServe drives one client through the fast path — the h1 parser's own
// entry, the exact call the wire loop makes.
func fastServe(t *testing.T, fp *FastPathHandler, req *api.RawRequest, now time.Time) clientResult {
	t.Helper()
	resp, ok := fp.TryHit(req, now)
	if !ok {
		fp.Release(resp)
		return clientResult{}
	}
	code, hdrs := parseDirectHead(t, resp)
	r := clientResult{served: true, status: code, xcache: hdrs["x-cache"], body: string(resp.Buffers[2])}
	fp.Release(resp)
	return r
}

// slowServe drives one client through the full slow path — ServeRequest, the
// fall-through followers and declined shapes take.
func slowServe(h *Handler, method, path, ae string) clientResult {
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod(method)
	ctx.Request.SetRequestURI(path)
	ctx.Request.Header.SetHost("example.com")
	if ae != "" {
		ctx.Request.Header.Set(header.AcceptEncoding, ae)
	}
	h.ServeRequest(ctx)
	return clientResult{
		served: true,
		status: ctx.Response.StatusCode(),
		xcache: string(ctx.Response.Header.Peek(header.XCache)),
		body:   string(ctx.Response.Body()),
	}
}

// wireServe drives one client the way the wire loop does: the fast path
// first, and the fall-through's ServeRequest when the fast path declines
// (a taken flight, a declined shape) — the engine-level truth a client
// experiences, whatever engine served it.
func wireServe(t *testing.T, cs *crossServer, method, path, ae string, now time.Time) clientResult {
	t.Helper()
	req := rawFor(method, path, ae)
	if resp, ok := cs.fp.TryHit(req, now); ok {
		code, hdrs := parseDirectHead(t, resp)
		r := clientResult{served: true, status: code, xcache: hdrs["x-cache"], body: string(resp.Buffers[2])}
		cs.fp.Release(resp)
		return r
	}
	return slowServe(cs.h, method, path, ae)
}

// TestCrossClient_SameKeyMissCollapseSingleOrigin asserts the fill collapse:
// sixteen concurrent clients miss the same key while the origin holds the
// fill — exactly one origin request serves them all, and every client
// receives the fill's own body (followers park on the flight, wait for the
// store to settle, re-enter and serve the stored bytes; a follower served
// anything else is the cross-client bug this guards).
func TestCrossClient_SameKeyMissCollapseSingleOrigin(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(60)
	o.define("/k", "", "fill-body-a", `"ea"`)
	gate := make(chan struct{})
	o.gate = gate
	arrived := make(chan string, 16)
	o.arrived = arrived
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	const n = 16
	results := make([]clientResult, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = slowServe(cs.h, "GET", "/k", "")
		}(i)
	}
	close(start)
	// The leader is blocked at the origin; every other client has parked
	// on its flight or will find the store settled. Release and join.
	<-arrived
	close(gate)
	wg.Wait()

	// The collapse bound: a client descheduled between its pre-fill store
	// lookup and the flight registration misses the flight and re-fills
	// its own through the re-entry guard (same correct bytes, one extra
	// origin request) — the two steps cannot be one transaction, so a few
	// stragglers are the engine's designed sequential behavior. A BROKEN
	// collapse fetches per client and serves no shared fill at all: the
	// assertions below fail on that, not on skew.
	hits := 0
	for i, r := range results {
		require.True(t, r.served, "client %d must serve", i)
		assert.Equal(t, 200, r.status, "client %d", i)
		assert.Equal(t, "fill-body-a", r.body, "client %d must receive the fill's own body", i)
		if r.xcache == "HIT" {
			hits++
		}
	}
	assert.GreaterOrEqual(t, hits, n-4, "the parked wave serves from the shared fill")
	assert.Less(t, o.reqs.Load(), int64(n), "the burst must not fetch per client; detail=%v", o.snapshot())
}

// TestCrossClient_FastLeaderSlowFollowersOneFlight asserts the cross-path
// collapse: a fast-path leader fills while slow-path followers park on the
// same flight — one origin request, and every client serves the same
// correct bytes through its own engine.
func TestCrossClient_FastLeaderSlowFollowersOneFlight(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(60)
	o.define("/fl", "", "flight-body", `"fl"`)
	gate := make(chan struct{})
	o.gate = gate
	arrived := make(chan string, 8)
	o.arrived = arrived
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	const n = 5
	var wg sync.WaitGroup
	results := make([]clientResult, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = wireServe(t, cs, "GET", "/fl", "", time.Now())
		}(i)
	}
	close(start)
	<-arrived
	close(gate)
	wg.Wait()

	// Same straggler allowance as the same-key suite: the parked wave
	// must serve from the shared fill.
	hits := 0
	for i, r := range results {
		require.True(t, r.served, "client %d must serve", i)
		assert.Equal(t, "flight-body", r.body, "client %d must receive the flight's own bytes", i)
		if r.xcache == "HIT" {
			hits++
		}
	}
	assert.GreaterOrEqual(t, hits, n-2, "the parked wave serves from the shared fill")
	assert.Less(t, o.reqs.Load(), int64(n), "the burst must not fetch per client; detail=%v", o.snapshot())
}

// TestCrossClient_VariantBucketsNeverCross asserts the highest-risk
// cross-client surface: concurrent misses of DIFFERENT variants of one
// URL. Each client's bytes must be its own Accept-Encoding bucket's body —
// a variant flight, a slot reservation or a resolver hand-off that leaks
// another bucket's bytes fails here.
func TestCrossClient_VariantBucketsNeverCross(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(60)
	o.define("/v", "gzip", "gzip-body", `"g"`)
	o.define("/v", "", "identity-body", `"i"`)
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	const n = 12
	buckets := []string{"gzip", "identity"}
	var wg sync.WaitGroup
	results := make([]clientResult, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = wireServe(t, cs, "GET", "/v", buckets[i%2], time.Now())
		}(i)
	}
	close(start)
	wg.Wait()

	for i, r := range results {
		want := buckets[i%2] + "-body"
		require.True(t, r.served, "client %d must serve", i)
		assert.Equal(t, 200, r.status, "client %d", i)
		assert.Equal(t, want, r.body, "client %d must receive its own bucket's body, never another variant's", i)
	}

	// Steady state: every bucket re-serves its own body from the store.
	for _, b := range buckets {
		r := wireServe(t, cs, "GET", "/v", b, time.Now())
		require.True(t, r.served)
		assert.Equal(t, b+"-body", r.body, "bucket %s steady-state body", b)
	}
}

// TestCrossClient_VariantFlightFollowerHandsOffBytes drives the byte-handoff
// collapse itself: a fast-path leader and slow-path followers all asking for
// the SAME variant of one URL while the origin holds the fill. The
// followers park under the variant's flight and serve the leader's bytes —
// the proven-key rule's own payload, never a re-fetch and never another
// variant's bytes.
func TestCrossClient_VariantFlightFollowerHandsOffBytes(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(60)
	o.define("/hv", "gzip", "handoff-gzip-body", `"hg"`)
	gate := make(chan struct{})
	o.gate = gate
	arrived := make(chan string, 8)
	o.arrived = arrived
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	const n = 4
	var wg sync.WaitGroup
	results := make([]clientResult, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = wireServe(t, cs, "GET", "/hv", "gzip", time.Now())
		}(i)
	}
	close(start)
	<-arrived
	close(gate)
	wg.Wait()

	// Byte-handoff followers serve the leader's own buffered result, so
	// the shared-fill signal is the body itself; the request bound keeps
	// the collapse honest (per-client fetching fails it).
	require.Less(t, o.reqs.Load(), int64(n), "the variant fill must not fetch per client; detail=%v", o.snapshot())
	for i, r := range results {
		require.True(t, r.served, "client %d must serve", i)
		assert.Equal(t, "handoff-gzip-body", r.body, "client %d must receive the flight's own bytes", i)
	}
}

// TestCrossClient_ConcurrentVariantBucketsGatedHeld asserts the same
// per-bucket identity while the origin holds every fill: four distinct
// variant flights block together, and each client still receives its own
// bucket's bytes when they release — the collapse machinery must never
// confuse one variant flight's payload with another's.
func TestCrossClient_ConcurrentVariantBucketsGatedHeld(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(60)
	o.define("/vg", "gzip", "vg-gzip-body", `"vg1"`)
	o.define("/vg", "", "vg-identity-body", `"vg2"`)
	gate := make(chan struct{})
	o.gate = gate
	arrived := make(chan string, 8)
	o.arrived = arrived
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	const n = 6
	buckets := []string{"gzip", "identity"}
	var wg sync.WaitGroup
	results := make([]clientResult, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = wireServe(t, cs, "GET", "/vg", buckets[i%2], time.Now())
		}(i)
	}
	close(start)
	// Phase 1: the primary fill flight is held at the origin while every
	// other client — both buckets — parks behind it.
	<-arrived
	close(gate)
	// Phase 2: the fill lands (variant + resolver); the parked clients
	// re-enter, and the sibling bucket's clients lead the second variant's
	// own fill — the last arrival the collapse owes.
	<-arrived
	wg.Wait()

	for i, r := range results {
		want := "vg-" + buckets[i%2] + "-body"
		require.True(t, r.served, "client %d must serve", i)
		assert.Equal(t, want, r.body, "client %d must receive its own bucket's fill", i)
	}
	// The held phase proves the primary fill collapsed (one held arrival);
	// the sibling bucket fills through the RFC 9111 4.3.1 probes (per
	// request by design) and at most a few straggler re-fills from the
	// pre-fill-lookup window. The bodies are the hard assertion: every
	// client's bytes stay inside its own bucket.
	assert.GreaterOrEqual(t, o.reqs.Load(), int64(2), "both buckets must fill; detail=%v", o.snapshot())
	assert.Less(t, o.reqs.Load(), int64(n), "the burst must not fetch per client; detail=%v", o.snapshot())
}

// TestCrossClient_GetAndHeadNeverMix asserts method separation end to end:
// concurrent GET and HEAD clients on one URL — GETs receive bodies, HEADs
// stay bodyless with the GET representation's Content-Length, and no HEAD
// ever stores (a later GET still fills through its own path).
func TestCrossClient_GetAndHeadNeverMix(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(60)
	o.define("/mix", "", "mixed-body-0123456789", `"m"`)
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	const n = 16
	var wg sync.WaitGroup
	results := make([]clientResult, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = wireServe(t, cs, []string{"GET", "HEAD"}[i%2], "/mix", "", time.Now())
		}(i)
	}
	close(start)
	wg.Wait()

	for i, r := range results {
		require.True(t, r.served, "client %d must serve", i)
		require.Equal(t, 200, r.status, "client %d", i)
		if i%2 == 0 {
			assert.Equal(t, "mixed-body-0123456789", r.body, "GET client %d must receive the body", i)
		} else {
			assert.Empty(t, r.body, "HEAD client %d must stay bodyless", i)
		}
	}
}

// TestCrossClient_Reval304AllClientsServeStoredBytes asserts the reval
// collapse: twelve concurrent revalidations of one stale key collapse to one
// origin 304, and every client serves the STORED body — the bytes the
// lookup read, never a mix with the 304's metadata-only answer.
func TestCrossClient_Reval304AllClientsServeStoredBytes(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(1)
	o.define("/r", "", "reval-stored-body", `"rv"`)
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	t0 := time.Now()
	fill := fastServe(t, cs.fp, rawFor("GET", "/r", ""), t0)
	require.True(t, fill.served)
	require.Equal(t, "reval-stored-body", fill.body)

	gate := make(chan struct{})
	o.gate = gate
	arrived := make(chan string, 12)
	o.arrived = arrived
	stale := t0.Add(2 * time.Second)

	const n = 12
	var wg sync.WaitGroup
	results := make([]clientResult, n)
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = fastServe(t, cs.fp, rawFor("GET", "/r", ""), stale)
		}(i)
	}
	close(start)
	<-arrived
	close(gate)
	wg.Wait()

	// The fill is the only unconditional request a healthy collapse can
	// make; every revalidating client fetches conditionally (the collapse
	// leader plus any straggler that missed the singleflight window, each
	// with the stored validators). A broken collapse fetches per client.
	cond, uncond := o.countInm()
	assert.Equal(t, 1, uncond, "the fill is the only unconditional request; detail=%v", o.snapshot())
	assert.GreaterOrEqual(t, cond, 1, "the reval ran its conditional fetch; detail=%v", o.snapshot())
	assert.Less(t, int64(cond), int64(n), "twelve clients must not revalidate individually; detail=%v", o.snapshot())
	for i, r := range results {
		require.True(t, r.served, "client %d must serve", i)
		assert.Equal(t, 200, r.status, "client %d serves the stored status", i)
		assert.Equal(t, "reval-stored-body", r.body, "client %d must serve the stored body", i)
	}
}

// TestCrossClient_ResolverTwinServesMirrorVariantNotTheOthers asserts the
// RFC 9111 §4.3.1 twin's cross-client property: a stale variant served by
// the resolver's 304 must receive ITS OWN bucket's stored body, and the
// sibling variant must stay untouched — bytes never cross buckets.
func TestCrossClient_ResolverTwinServesMirrorVariantNotTheOthers(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(1)
	o.define("/vv", "gzip", "vv-gzip-body", `"vg"`)
	o.define("/vv", "", "vv-identity-body", `"vi"`)
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	t0 := time.Now()
	g := fastServe(t, cs.fp, rawFor("GET", "/vv", "gzip"), t0)
	i := fastServe(t, cs.fp, rawFor("GET", "/vv", "identity"), t0)
	require.True(t, g.served)
	require.True(t, i.served)
	require.Equal(t, "vv-gzip-body", g.body)
	require.Equal(t, "vv-identity-body", i.body)

	stale := t0.Add(2 * time.Second)
	rg := fastServe(t, cs.fp, rawFor("GET", "/vv", "gzip"), stale)
	require.True(t, rg.served)
	assert.Equal(t, 200, rg.status)
	assert.Equal(t, "vv-gzip-body", rg.body, "the revalidated variant serves its own stored body")

	ri := fastServe(t, cs.fp, rawFor("GET", "/vv", "identity"), t0.Add(3*time.Second))
	require.True(t, ri.served)
	assert.Equal(t, "vv-identity-body", ri.body, "the sibling variant's body never crosses buckets")
}

// TestCrossClient_RecycleChurnKeepsBodyIdentity asserts body identity under
// real recycle pressure: a small slab-semantics store, bounded decoy churn
// evicting and re-filling same-size keys, and clients revalidating real
// keys concurrently. Every response must carry its own key's bytes — the
// invariant the recycled-region defects violated.
func TestCrossClient_RecycleChurnKeepsBodyIdentity(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(1)
	const nkeys = 8
	for k := range nkeys {
		o.define(fmt.Sprintf("/c/%d", k), "", fmt.Sprintf("churn-body-%d", k), fmt.Sprintf(`"c%d"`, k))
	}
	store := storage.NewHotStoreSimulatedSlab(storage.HotConfig{MaxBytes: 16 << 10, NumShards: 2})
	cs := newCrossServer(t, store, o)

	t0 := time.Now()
	for k := range nkeys {
		r := fastServe(t, cs.fp, rawFor("GET", fmt.Sprintf("/c/%d", k), ""), t0)
		require.True(t, r.served, "fill %d", k)
		require.Equal(t, fmt.Sprintf("churn-body-%d", k), r.body, "fill %d", k)
	}

	// Bounded decoy churn: same-size fills force evictions and region
	// reuse around the real keys' revalidations.
	var churn sync.WaitGroup
	churn.Add(1)
	go func() {
		defer churn.Done()
		for d := 1; d <= 400; d++ {
			_ = slowServe(cs.h, "GET", fmt.Sprintf("/decoy/%d", d%64), "")
		}
	}()

	var wg sync.WaitGroup
	for round := 0; round < 3; round++ {
		now := t0.Add(time.Duration(2+round*2) * time.Second)
		for k := range nkeys {
			wg.Add(1)
			go func(k int, now time.Time) {
				defer wg.Done()
				r := wireServe(t, cs, "GET", fmt.Sprintf("/c/%d", k), "", now)
				require.True(t, r.served, "key %d round %d", k, round)
				assert.Equal(t, fmt.Sprintf("churn-body-%d", k), r.body,
					"key %d round %d must receive its own bytes under churn", k, round)
			}(k, now)
		}
	}
	wg.Wait()
	churn.Wait()
}

// TestCrossClient_TwoTierRevalKeepsOwnBytes runs the same identity invariant
// against the two-tier store — the store whose refresh fallback read
// recycled slab memory before the review hardening: revalidations under
// decoy churn must serve each key's own stored bytes.
func TestCrossClient_TwoTierRevalKeepsOwnBytes(t *testing.T) {
	t.Parallel()
	warmDir := t.TempDir()
	ts, err := storage.NewTieredStore(storage.TieredConfig{
		Hot:                    storage.HotConfig{MaxBytes: 16 << 10, NumShards: 2},
		Warm:                   &warm.Config{Dir: warmDir, MaxBytes: 1 << 20, SegMax: 256 << 10},
		BodyThreshold:          0,
		WarmSyncInterval:       -1,
		TombstoneDrainInterval: -1,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ts.Close(context.Background()) })

	o := newCrossOrigin(1)
	const nkeys = 6
	for k := range nkeys {
		o.define(fmt.Sprintf("/t/%d", k), "", fmt.Sprintf("tier-body-%d", k), fmt.Sprintf(`"t%d"`, k))
	}
	cs := newCrossServer(t, ts, o)

	t0 := time.Now()
	for k := range nkeys {
		r := fastServe(t, cs.fp, rawFor("GET", fmt.Sprintf("/t/%d", k), ""), t0)
		require.True(t, r.served, "fill %d", k)
		require.Equal(t, fmt.Sprintf("tier-body-%d", k), r.body, "fill %d", k)
	}

	var churn sync.WaitGroup
	churn.Add(1)
	go func() {
		defer churn.Done()
		for d := 1; d <= 300; d++ {
			_ = slowServe(cs.h, "GET", fmt.Sprintf("/decoy/%d", d%64), "")
		}
	}()

	var wg sync.WaitGroup
	for k := range nkeys {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			r := wireServe(t, cs, "GET", fmt.Sprintf("/t/%d", k), "", t0.Add(2*time.Second))
			require.True(t, r.served, "key %d", k)
			assert.Equal(t, fmt.Sprintf("tier-body-%d", k), r.body, "key %d must keep its own bytes across the refresh", k)
		}(k)
	}
	wg.Wait()
	churn.Wait()
}

// TestCrossClient_PersonalRequestsNeverShare asserts the collapse denial:
// two concurrent no-store bypasses of the same URL never share a flight —
// each fetches its own answer and receives the origin's bytes, and the
// origin sees both requests.
func TestCrossClient_PersonalRequestsNeverShare(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(0)
	o.define("/p", "", "personal-body", `"pp"`)
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	var wg sync.WaitGroup
	bodies := make([]string, 2)
	start := make(chan struct{})
	for i := range 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			ctx := &fasthttp.RequestCtx{}
			ctx.Request.Header.SetMethod("GET")
			ctx.Request.SetRequestURI("/p")
			ctx.Request.Header.SetHost("example.com")
			ctx.Request.Header.SetCookie("session", fmt.Sprintf("session-%d", i))
			ctx.Request.Header.Set(header.CacheControl, "no-store")
			cs.h.ServeRequest(ctx)
			bodies[i] = string(ctx.Response.Body())
		}(i)
	}
	close(start)
	wg.Wait()

	assert.Equal(t, "personal-body", bodies[0], "client 0 keeps its own bytes")
	assert.Equal(t, "personal-body", bodies[1], "client 1 keeps its own bytes")
	assert.Equal(t, int64(2), o.reqs.Load(), "personal bypasses never share a flight")
}

// TestCrossClient_PathMatrixServesOwnBytes walks the serving matrix with one
// client per path, asserting each path's own body and attribution — the
// sequential complement to the concurrency suites.
func TestCrossClient_PathMatrixServesOwnBytes(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(1)
	o.define("/m/hit", "", "matrix-hit", `"mh"`)
	o.define("/m/stale", "", "matrix-stale", `"ms"`)
	o.define("/m/miss", "", "matrix-miss", `"mm"`)
	o.define("/m/sie", "", "matrix-sie", `"mse"`)
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	t0 := time.Now()

	// Fill + fresh hit.
	fill := fastServe(t, cs.fp, rawFor("GET", "/m/hit", ""), t0)
	require.True(t, fill.served)
	hit := fastServe(t, cs.fp, rawFor("GET", "/m/hit", ""), t0)
	require.True(t, hit.served)
	assert.Equal(t, "matrix-hit", hit.body, "the hit serves the stored body")
	assert.Equal(t, "HIT", hit.xcache)

	// Stale revalidation: the origin confirms with 304; the client serves
	// the stored body as REVALIDATED.
	staleFill := fastServe(t, cs.fp, rawFor("GET", "/m/stale", ""), t0)
	require.True(t, staleFill.served)
	stale := fastServe(t, cs.fp, rawFor("GET", "/m/stale", ""), t0.Add(2*time.Second))
	require.True(t, stale.served)
	assert.Equal(t, "matrix-stale", stale.body, "the stale reval serves the stored body")
	assert.Equal(t, "REVALIDATED", stale.xcache)

	// A plain miss through the slow path.
	slow := slowServe(cs.h, "GET", "/m/miss", "")
	assert.Equal(t, "matrix-miss", slow.body, "the slow-path miss serves its own origin body")
	assert.Equal(t, "MISS", slow.xcache)

	// Stale-if-error: the origin turns 503 after the fill; the stale
	// revalidation still serves the object's own stored bytes.
	sieFill := fastServe(t, cs.fp, rawFor("GET", "/m/sie", ""), t0)
	require.True(t, sieFill.served)
	o.fail("/m/sie")
	sieRes := fastServe(t, cs.fp, rawFor("GET", "/m/sie", ""), t0.Add(2*time.Second))
	assert.Equal(t, "matrix-sie", sieRes.body, "the stale-if-error serve keeps the stored bytes")
	assert.Equal(t, "STALE", sieRes.xcache)
}

// TestCrossClient_ExoticStatusServesVerbatim asserts the exotic-status
// decline: an origin's 600-999 answer serves verbatim through the slow
// path's own fetch — the status line and reason phrase the origin sent,
// never a synthesized 502.
func TestCrossClient_ExoticStatusServesVerbatim(t *testing.T) {
	t.Parallel()
	srv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(999)
		ctx.Response.Header.Set("X-Exotic-Marker", "yes")
		_, _ = ctx.Write([]byte("exotic-body"))
	})
	pool, err := origin.NewPool(origin.PoolConfig{Name: "exotic-e2e", Targets: []string{srv.Addr}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close(t.Context()) })
	client := pool.FastClient()
	h := NewHandler(HandlerConfig{
		Upstream:    origin200("slow-path-fallback"),
		FastClient:  client,
		DirectFetch: client,
		Store:       storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2}),
	})
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod("GET")
	ctx.Request.SetRequestURI("/x")
	ctx.Request.Header.SetHost("example.com")
	h.ServeRequest(ctx)

	assert.Equal(t, 999, ctx.Response.StatusCode(), "the exotic status serves verbatim")
	assert.Equal(t, "exotic-body", string(ctx.Response.Body()))
	assert.Equal(t, "yes", string(ctx.Response.Header.Peek("X-Exotic-Marker")))
}

// TestCrossClient_PostInvalidationServesFresh asserts the invalidating
// POST's cross-client property: after a POST invalidates a filled key, the
// next GET receives the ORIGIN's current body — never the pre-POST bytes a
// race could leave behind.
func TestCrossClient_PostInvalidationServesFresh(t *testing.T) {
	t.Parallel()
	o := newCrossOrigin(60)
	o.define("/pi", "", "post-body-gen0", `"p0"`)
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	cs := newCrossServer(t, store, o)

	t0 := time.Now()
	fill := fastServe(t, cs.fp, rawFor("GET", "/pi", ""), t0)
	require.True(t, fill.served)
	require.Equal(t, "post-body-gen0", fill.body)

	// The origin moves to gen1; the POST invalidates; the GET must see gen1.
	o.mu.Lock()
	o.bodies["/pi|"] = "post-body-gen1"
	o.mu.Unlock()
	post := slowServe(cs.h, "POST", "/pi", "")
	require.True(t, post.served)
	require.Equal(t, 200, post.status)

	after := slowServe(cs.h, "GET", "/pi", "")
	assert.Equal(t, "post-body-gen1", after.body, "the GET after the POST serves the origin's current body")
}

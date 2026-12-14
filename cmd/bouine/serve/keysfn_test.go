package serve

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// keysFixture builds a minimal runState with a real store, one
// upstream pool, and one host-agnostic route — the same shape the
// policyForURL tests use — so the keys surface can be exercised
// against the genuine route→policy→key→probe chain.
func keysFixture(t *testing.T) (*engine, *runState) {
	t.Helper()
	originSrv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(fasthttp.StatusOK)
	})
	t.Cleanup(originSrv.Close)

	no := false
	e := &engine{
		cfg: &config.Config{
			Storage: config.Storage{HotMaxBytes: 64 << 20},
			UpstreamPools: []config.UpstreamPool{
				{Name: "echo", Targets: []string{originSrv.Addr}},
			},
			Routes: []config.Route{
				{
					Name:  "pp",
					Pool:  "echo",
					Match: config.RouteMatch{PathPrefix: "/pages/"},
					Cache: config.RouteCache{Key: config.RouteKey{IncludeHost: &no}},
				},
			},
		},
		logger:  newTestLogger(),
		metrics: observability.NewMetrics(),
	}
	store, err := e.buildStore(nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	m := origin.RegisterMetrics(e.metrics.Registry)
	pools, err := e.buildPools(m)
	require.NoError(t, err)
	rs := &runState{
		store:     store,
		pools:     pools,
		rings:     observability.NewRings("test-node"),
		dpMetrics: observability.NewDataPlaneMetrics(e.metrics.Registry),
	}
	// Deterministic recency stamps: back-to-back records must never
	// share a lastSeen nanosecond (the tie would fall through to the
	// request-count sort and flip the recent listing).
	ringNow := time.Unix(104, 0).UTC()
	rs.rings.URL.SetNowFunc(func() time.Time {
		ringNow = ringNow.Add(time.Second)
		return ringNow
	})
	rs.router = e.buildRouter(rs)
	require.Len(t, rs.handlers, 1)
	// Record ring traffic while the default rate (0) still records
	// everything, then report a non-zero sample rate for the wire.
	for range 3 {
		rs.rings.URL.RecordURL("/api/users", "api", "MISS")
	}
	rs.rings.URL.RecordURL("/api/users", "api", "BYPASS")
	rs.rings.URL.RecordURL("/static/img", "static", "STALE")
	rs.rings.URL.SetSampleRate(100)
	return e, rs
}

// TestKeysFindFn_ResolvesAndProbes pins the end-to-end find chain
// (issue #816): the route is resolved by the same first-match-wins
// walk the data plane uses, the key is built by the route's policy,
// and the local block comes from the side-effect-free probe.
func TestKeysFindFn_ResolvesAndProbes(t *testing.T) {
	t.Parallel()
	e, rs := keysFixture(t)

	rawURL := "http://internal.example.com/pages/p?x=1"
	key := cache.BuildKeyFromURL(rawURL, policyForURL(rs, rawURL))
	storedAt := time.Now().Add(-30 * time.Second)
	require.NoError(t, rs.store.Put(context.Background(), key, &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     header.NewMap(2),
		Body:       []byte("body"),
		BodySize:   4,
		StoredAt:   storedAt,
		TTL:        time.Minute,
		Pool:       "echo",
	}))

	res, err := e.keysFindFn(rs)(context.Background(), rawURL, false)
	require.NoError(t, err)
	assert.Equal(t, rawURL, res.URL)
	assert.Equal(t, key.Hex(), res.KeyHex)
	assert.Equal(t, "pp", res.Route, "the URL must resolve to the pp route")
	assert.Equal(t, "internal.example.com", res.Host)
	assert.Equal(t, "/pages/p", res.Path)
	assert.Equal(t, "all", res.QueryPolicy)
	assert.Nil(t, res.Owner, "standalone: no ring owner")

	require.True(t, res.Local.Present)
	assert.Equal(t, "hot", res.Local.Tier)
	assert.Equal(t, int64(4), res.Local.SizeBytes)
	assert.Equal(t, int64(60), res.Local.TTLSeconds)
	assert.Equal(t, 200, res.Local.StatusCode)
	assert.Equal(t, "echo", res.Local.Pool)
	assert.Equal(t, 0, res.Variants)

	// An absent URL under the same route reports why.
	absent, err := e.keysFindFn(rs)(context.Background(), "http://internal.example.com/pages/other", false)
	require.NoError(t, err)
	assert.False(t, absent.Local.Present)
	assert.Equal(t, "no_entry", absent.AbsentReason)

	// Unparseable URLs are a client error, not a silent zero key.
	_, err = e.keysFindFn(rs)(context.Background(), "ht tp://bad\x00", false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unparseable")
}

// TestKeysTopFn_ServesRing pins the top/recent provider against the
// real URL ring: kind routing, breakdown, and the sample rate report.
// With no dashboard handler wired, the default (node=false) falls
// back to the local ring.
func TestKeysTopFn_ServesRing(t *testing.T) {
	t.Parallel()
	e, rs := keysFixture(t)

	fn := e.keysTopFn(rs, nil)
	res := fn(context.Background(), "top", "", 10, false)
	assert.Equal(t, "top", res.Kind)
	assert.Equal(t, 100, res.SampleRate)
	require.Len(t, res.Entries, 2)
	assert.Equal(t, "/api/users", res.Entries[0].Prefix)
	assert.Equal(t, int64(4), res.Entries[0].Requests)
	assert.Equal(t, int64(3), res.Entries[0].Misses)
	assert.Equal(t, int64(1), res.Entries[0].Bypass)
	assert.Equal(t, "/static/img", res.Entries[1].Prefix)
	assert.Equal(t, int64(1), res.Entries[1].Stale)

	filtered := fn(context.Background(), "top", "bypass", 10, false)
	require.Len(t, filtered.Entries, 1)
	assert.Equal(t, "/api/users", filtered.Entries[0].Prefix)

	recent := fn(context.Background(), "recent", "", 1, false)
	assert.Equal(t, "recent", recent.Kind)
	require.Len(t, recent.Entries, 1)
	assert.Equal(t, "/static/img", recent.Entries[0].Prefix,
		"the most recently recorded prefix leads the recent listing")
	assert.NotEmpty(t, recent.Entries[0].LastSeen)
}

// keysDashFixture builds a dashboard.Handler whose aggregator fans out
// to one fake peer serving /v1/peer/metrics (issue #971 cluster-mode
// keys listing).
func keysDashFixture(t *testing.T, rs *runState, peerSummary observability.MetricsSummary) (*dashboard.Handler, func()) {
	t.Helper()
	peerSrv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		require.Equal(t, "/v1/peer/metrics", string(ctx.Path()))
		ctx.Response.Header.Set(header.ContentType, "application/json")
		_ = json.NewEncoder(ctx).Encode(peerSummary)
	})
	peersFn := func() []api.PeerInfo {
		return []api.PeerInfo{
			{Name: "test-node", AdminAddr: "self:9000"},
			{Name: "bouine-1", AdminAddr: peerSrv.Addr},
		}
	}
	_, dash := dashboard.New(dashboard.Config{
		Rings:    rs.rings,
		PeersFn:  peersFn,
		SelfAddr: "self:9000",
		Logger:   observability.NoopLogger{},
		StoreFn:  rs.store.Stats,
		Version:  "test",
	})
	return dash, peerSrv.Close
}

// TestKeysTopFn_ClusterMergesPeers pins the default cluster listing
// (issue #971): the result equals the merge of the per-pod rings,
// including the stale/bypass/lastSeen columns that URLStats() now
// carries, and the peer coverage is reported.
func TestKeysTopFn_ClusterMergesPeers(t *testing.T) {
	t.Parallel()
	e, rs := keysFixture(t)
	peerSummary := observability.MetricsSummary{
		NodeName: "bouine-1",
		URLStats: []observability.URLStat{
			{URL: "/api/users", Route: "api", Requests: 5, Misses: 5, Stale: 2, LastSeen: time.Unix(1000, 0)},
			{URL: "/peer/only", Route: "x", Requests: 3, Bypass: 3, LastSeen: time.Unix(2000, 0)},
		},
		Store: &api.Stats{Hits: 7, Misses: 3, HotEntries: 2, HotBytes: 100},
	}
	dash, cleanup := keysDashFixture(t, rs, peerSummary)
	t.Cleanup(cleanup)

	fn := e.keysTopFn(rs, dash)
	res := fn(context.Background(), "top", "", 10, false)
	assert.True(t, res.Cluster)
	assert.False(t, res.Partial)
	assert.Equal(t, "test-node", res.Node)
	require.Len(t, res.Peers, 2, "self plus the answering peer")

	byPrefix := map[string]admin.KeysTopEntry{}
	for _, en := range res.Entries {
		byPrefix[en.Prefix] = en
	}
	merged, ok := byPrefix["/api/users"]
	require.True(t, ok, "the shared prefix is merged across peers")
	assert.Equal(t, int64(9), merged.Requests, "local 4 + peer 5")
	assert.Equal(t, int64(8), merged.Misses)
	assert.Equal(t, int64(2), merged.Stale, "the peer's stale column survives the merge")
	assert.Equal(t, int64(1), merged.Bypass)
	assert.NotEmpty(t, merged.LastSeen)
	assert.Equal(t, int64(3), byPrefix["/peer/only"].Requests, "a peer-only prefix appears")

	// Class filter applies after the merge.
	staleOnly := fn(context.Background(), "top", "stale", 10, false)
	for _, en := range staleOnly.Entries {
		assert.Positive(t, en.Stale, "class=stale keeps only prefixes with stale traffic")
	}

	// node=true is the node-local listing, unchanged by the cluster
	// path existing.
	local := fn(context.Background(), "top", "", 10, true)
	assert.False(t, local.Cluster)
	assert.Empty(t, local.Peers)
	assert.Equal(t, int64(4), local.Entries[0].Requests)
}

// TestKeysTopFn_ClusterPartialOnUnreachablePeer pins phase 3 of issue
// #971: a peer that does not answer marks the listing partial and is
// named in the coverage list — stale data is never silently
// substituted.
func TestKeysTopFn_ClusterPartialOnUnreachablePeer(t *testing.T) {
	t.Parallel()
	e, rs := keysFixture(t)
	peersFn := func() []api.PeerInfo {
		return []api.PeerInfo{
			{Name: "test-node", AdminAddr: "self:9000"},
			{Name: "bouine-1", AdminAddr: "127.0.0.1:1"}, // nothing listens
		}
	}
	_, dash := dashboard.New(dashboard.Config{
		Rings:    rs.rings,
		PeersFn:  peersFn,
		SelfAddr: "self:9000",
		Logger:   observability.NoopLogger{},
		StoreFn:  rs.store.Stats,
		Version:  "test",
	})

	res := e.keysTopFn(rs, dash)(context.Background(), "top", "", 10, false)
	assert.True(t, res.Cluster)
	assert.True(t, res.Partial)
	require.Len(t, res.Peers, 2)
	var dead *admin.PeerCoverage
	for i := range res.Peers {
		if res.Peers[i].Name == "bouine-1" {
			dead = &res.Peers[i]
		}
	}
	require.NotNil(t, dead)
	assert.True(t, dead.Stale)
	assert.Equal(t, int64(4), res.Entries[0].Requests, "the local ring still serves")
}

// TestKeysTopFn_StandaloneDropsClusterLabels pins the standalone
// convention (mirrors status's cache_cluster rule, issue #971): a
// default fan-out that covered only this node merges to the local ring,
// so the wire result is not labeled as a cluster merge.
func TestKeysTopFn_StandaloneDropsClusterLabels(t *testing.T) {
	t.Parallel()
	e, rs := keysFixture(t)
	_, dash := dashboard.New(dashboard.Config{
		Rings:    rs.rings,
		PeersFn:  func() []api.PeerInfo { return []api.PeerInfo{{Name: "test-node", AdminAddr: "self:9000"}} },
		SelfAddr: "self:9000",
		Logger:   observability.NoopLogger{},
		StoreFn:  rs.store.Stats,
		Version:  "test",
	})

	res := e.keysTopFn(rs, dash)(context.Background(), "top", "", 10, false)
	assert.False(t, res.Cluster, "self-only merge is not a cluster listing on the wire")
	assert.Empty(t, res.Peers)
	assert.False(t, res.Partial)
	require.Len(t, res.Entries, 2, "the local ring still serves")
}

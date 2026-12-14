package serve

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/runtime/shutdown"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// TestStatusFn_DefaultAttachesCacheCluster pins the wiring (issue
// #971): the default (node=false) report carries the cluster aggregate
// beside the untouched local cache; node=true has no cache_cluster
// section.
func TestStatusFn_DefaultAttachesCacheCluster(t *testing.T) {
	t.Parallel()
	e, rs := keysFixture(t)
	rs.seq = shutdown.NewSequencer(observability.NoopLogger{})
	peerSummary := observability.MetricsSummary{
		NodeName: "bouine-1",
		Store:    &api.Stats{Hits: 22, Misses: 8, HotEntries: 4, HotBytes: 500},
	}
	dash, cleanup := keysDashFixture(t, rs, peerSummary)
	t.Cleanup(cleanup)

	report := e.statusFn(rs, dash)(context.Background(), false)
	require.NotNil(t, report.CacheCluster)
	assert.Equal(t, int64(22), report.CacheCluster.Hits, "peer store stats summed; local hits not mixed in")
	assert.NotNil(t, report.Cache, "the local cache section is still present")
	assert.NotZero(t, report.Cache.Hot.MaxBytes)

	local := e.statusFn(rs, dash)(context.Background(), true)
	assert.Nil(t, local.CacheCluster, "node=true has no cluster section")
}

// TestStatusFn_StandaloneSkipsCacheCluster pins that on a single node
// (fan-out covering only itself) the default report does not duplicate
// the local cache section with a self-only aggregate (issue #971).
func TestStatusFn_StandaloneSkipsCacheCluster(t *testing.T) {
	t.Parallel()
	e, rs := keysFixture(t)
	rs.seq = shutdown.NewSequencer(observability.NoopLogger{})
	// No peers beyond self: the aggregator collects only the self
	// summary.
	dash := dashFixture(rs, func() []api.PeerInfo {
		return []api.PeerInfo{{Name: "test-node", AdminAddr: "self:9000"}}
	})

	report := e.statusFn(rs, dash)(context.Background(), false)
	assert.Nil(t, report.CacheCluster, "a self-only fan-out must not duplicate the local cache section")
	assert.NotNil(t, report.Cache)
}

// keysFixture builds a minimal runState with a real store, one
// upstream pool, and one host-agnostic route — the same shape the
// policyForURL tests use — so the keys surface can be exercised
// against the genuine route→policy→key→probe chain.
func keysFixture(t *testing.T) (*engine, *runState) {
	t.Helper()
	no := false
	e, rs := routedFixture(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(fasthttp.StatusOK)
	},
		routedPool("echo"),
		routedHotMaxBytes(64<<20),
		routedRings(observability.NewRings("test-node")),
		routedRoutes(config.Route{
			Name:  "pp",
			Pool:  "echo",
			Match: config.RouteMatch{PathPrefix: "/pages/"},
			Cache: config.RouteCache{Key: config.RouteKey{IncludeHost: &no}},
		}))
	// Deterministic recency stamps: back-to-back records must never
	// share a lastSeen nanosecond (the tie would fall through to the
	// request-count sort and flip the recent listing).
	ringNow := time.Unix(104, 0).UTC()
	rs.rings.URL.SetNowFunc(func() time.Time {
		ringNow = ringNow.Add(time.Second)
		return ringNow
	})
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
	return dashFixture(rs, peersFn), peerSrv.Close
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
	dash := dashFixture(rs, peersFn)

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
	dash := dashFixture(rs, func() []api.PeerInfo {
		return []api.PeerInfo{{Name: "test-node", AdminAddr: "self:9000"}}
	})

	res := e.keysTopFn(rs, dash)(context.Background(), "top", "", 10, false)
	assert.False(t, res.Cluster, "self-only merge is not a cluster listing on the wire")
	assert.Empty(t, res.Peers)
	assert.False(t, res.Partial)
	require.Len(t, res.Entries, 2, "the local ring still serves")
}

// explainTestState builds the routeless runState the decision tests
// run against: a real hot store with the TTL reaper disabled (an
// expired entry's presence must be deterministic, not a race against
// the reaper), no router, no handlers — the default key policy
// applies, the same surface cachecheck's tests exercise.
func explainTestState(t *testing.T) *runState {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:       1 << 20,
		NumShards:      2,
		ReaperInterval: -1, // disabled: expired entries stay until evicted
	})
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	return &runState{store: store}
}

// explainObject builds a stored object at key with the given
// lifecycle: the ban headers, status, and freshness windows.
func explainObject(key api.Key, path string, storedAgo, ttl, swr, sie time.Duration) *api.Object {
	m := header.NewMap(2)
	m.Set(header.XBouineHost, "example.com")
	m.Set(header.XBouinePath, path)
	return &api.Object{
		Key:                  key,
		Header:               m,
		StatusCode:           200,
		StoredAt:             time.Now().Add(-storedAgo),
		TTL:                  ttl,
		StaleWhileRevalidate: swr,
		StaleIfError:         sie,
		CacheControl:         fmt.Sprintf("max-age=%d", int(ttl.Seconds())),
	}
}

func TestExplain_FreshHit(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/hit"
	key := cache.BuildKeyFromURL(url, nil)
	obj := explainObject(key, "/hit", 10*time.Minute, time.Hour, 0, 0)
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	result := explainURL(context.Background(), url, rs)
	assert.Equal(t, "hit", result.Verdict)
	assert.Equal(t, "HIT", result.CacheResult)
	assert.Equal(t, "fresh", result.TTL.Verdict)
	assert.True(t, result.Stored.Present)
	assert.Equal(t, "hot", result.Stored.Tier)
	assert.Empty(t, result.Reason)
	assert.Empty(t, result.Bans)
	freshFor, err := time.ParseDuration(result.TTL.FreshFor)
	require.NoError(t, err)
	assert.InDelta(t, 50*time.Minute, freshFor, float64(2*time.Second),
		"one hour minus the ten elapsed minutes, modulo explain's own runtime")
}

func TestExplain_StaleHitWithinSWR(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/stale"
	key := cache.BuildKeyFromURL(url, nil)
	obj := explainObject(key, "/stale", 2*time.Minute, time.Minute, 10*time.Minute, 0)
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	result := explainURL(context.Background(), url, rs)
	assert.Equal(t, "stale-hit", result.Verdict)
	assert.Equal(t, "STALE", result.CacheResult)
	assert.Equal(t, "stale-swr", result.TTL.Verdict)
}

func TestExplain_MissByTTL(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/expired"
	key := cache.BuildKeyFromURL(url, nil)
	obj := explainObject(key, "/expired", 2*time.Minute, time.Minute, 0, 0)
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	result := explainURL(context.Background(), url, rs)
	assert.Equal(t, "miss", result.Verdict)
	assert.Equal(t, "MISS", result.CacheResult)
	assert.Equal(t, "expired", result.Reason)
	assert.Equal(t, "dead", result.TTL.Verdict)
	assert.True(t, result.Stored.Present, "the expired entry is still on disk")
}

// TestExplain_MissByBan pins the primary varnishlog use case: the
// eager ban scan deleted the entry, so only the lazy registry can
// say why — through the URL-shaped candidate.
func TestExplain_MissByBan(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/banned"
	key := cache.BuildKeyFromURL(url, nil)
	obj := explainObject(key, "/banned", time.Minute, time.Hour, 0, 0)
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	n, err := rs.store.Ban(context.Background(), api.BanExpr{PathRegex: "^/banned"})
	require.NoError(t, err)
	require.Equal(t, 1, n, "the eager scan deleted the entry")

	result := explainURL(context.Background(), url, rs)
	assert.Equal(t, "miss", result.Verdict)
	assert.Equal(t, "banned", result.Reason)
	require.Len(t, result.Bans, 1)
	assert.Equal(t, "^/banned", result.Bans[0].PathRegex)
	assert.NotEmpty(t, result.Bans[0].CreatedAt)
	assert.NotEmpty(t, result.Bans[0].ExpiresAt)
	assert.False(t, result.Stored.Present)
}

// TestExplain_BannedButStillPresent pins the contrast case the issue
// calls the explanation: the object survived (coalesced scan) and is
// fresh, yet the verdict is MISS · banned — freshness was not the
// problem. The TTL data still reports the object's life.
func TestExplain_BannedButStillPresent(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/banned-fresh"
	key := cache.BuildKeyFromURL(url, nil)
	obj := explainObject(key, "/banned-fresh", time.Minute, time.Hour, 0, 0)
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))
	// Open the coalesce window, then register the real ban lazily.
	_, err := rs.store.Ban(context.Background(), api.BanExpr{HostRegex: "unrelated.example"})
	require.NoError(t, err)
	n, err := rs.store.Ban(context.Background(), api.BanExpr{HostRegex: "example.com"})
	require.NoError(t, err)
	require.Zero(t, n, "coalesced ban scans nothing; the entry survives")

	result := explainURL(context.Background(), url, rs)
	assert.Equal(t, "miss", result.Verdict)
	assert.Equal(t, "banned", result.Reason)
	assert.True(t, result.Stored.Present, "Peek reported the entry the data plane will evict")
	assert.Equal(t, "fresh", result.TTL.Verdict, "the bar shows a full life under a banned headline")
	require.Len(t, result.Bans, 1)
	assert.Equal(t, "example.com", result.Bans[0].HostRegex)
}

func TestExplain_NotStored(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/never"
	result := explainURL(context.Background(), url, rs)
	assert.Equal(t, "miss", result.Verdict)
	assert.Equal(t, "not-stored", result.Reason)
	assert.False(t, result.Stored.Present)
	assert.Empty(t, result.TTL.Verdict)
	assert.NotEmpty(t, result.Key.Hex)
}

// TestExplain_VariantAbsent pins the vary/encoding bucket selection:
// the stored primary declares Vary: Accept-Encoding, a gzip variant
// exists, and explain's nominal request (browser dialect) selects br
// — the bucket the data plane would key, and the one that is not
// stored.
func TestExplain_VariantAbsent(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/vary"
	primary := cache.BuildKeyFromURL(url, nil)

	gzipHeader := header.NewMap(1)
	gzipHeader.Set(header.AcceptEncoding, "gzip")
	gzipKey := cache.VariantKey(primary, header.AcceptEncoding, gzipHeader, nil)

	primaryObj := &api.Object{
		Key:        primary,
		StatusCode: 200,
		VaryValue:  header.AcceptEncoding,
		StoredAt:   time.Now().Add(-time.Hour),
		TTL:        7 * 24 * time.Hour,
	}
	require.NoError(t, rs.store.Put(context.Background(), primary, primaryObj.CloneForStorage(nil)))
	variantObj := &api.Object{
		Key:        gzipKey,
		StatusCode: 200,
		VaryValue:  header.AcceptEncoding,
		VaryKey:    cache.BuildVaryKey(header.AcceptEncoding, gzipHeader, nil),
		StoredAt:   time.Now().Add(-time.Hour),
		TTL:        7 * 24 * time.Hour,
	}
	require.NoError(t, rs.store.Put(context.Background(), gzipKey, variantObj.CloneForStorage(nil)))

	result := explainURL(context.Background(), url, rs)
	assert.Equal(t, "miss", result.Verdict)
	assert.Equal(t, "variant-absent", result.Reason)
	assert.Equal(t, header.AcceptEncoding, result.Variant.Vary)
	assert.Equal(t, "br", result.Variant.RequestBucket,
		"the nominal browser dialect selects the br bucket")
	assert.NotEmpty(t, result.Variant.RequestKeyHex)
	assert.False(t, result.Variant.Matched)
	assert.False(t, result.Stored.Present, "no object for this request")
}

// TestExplain_SideEffectFree pins the issue's read-only acceptance
// criterion end to end: an explain call leaves hit counters, misses,
// and windowHits exactly as they were.
func TestExplain_SideEffectFree(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/side-effect"
	key := cache.BuildKeyFromURL(url, nil)
	obj := explainObject(key, "/side-effect", 0, time.Hour, 0, 0)
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	before := rs.store.Stats()
	hits := rs.store.WindowHits(key)

	for range 3 {
		result := explainURL(context.Background(), url, rs)
		require.Equal(t, "hit", result.Verdict)
	}

	assert.Equal(t, before, rs.store.Stats(), "explain must not move hits or misses")
	assert.Equal(t, hits, rs.store.WindowHits(key), "explain must not touch the refresh gate's windowHits")
}

// TestExplain_StaleHitWithinSIE pins the sie zone: the swr window is
// exhausted, the sie grace is not — revalidation first, stale serve
// only on origin error, and the bar's third zone is what remains.
func TestExplain_StaleHitWithinSIE(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/sie"
	key := cache.BuildKeyFromURL(url, nil)
	obj := explainObject(key, "/sie", 5*time.Minute, time.Minute, 30*time.Second, 10*time.Minute)
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	result := explainURL(context.Background(), url, rs)
	assert.Equal(t, "stale-hit", result.Verdict)
	assert.Equal(t, "STALE", result.CacheResult)
	assert.Equal(t, "stale-sie", result.TTL.Verdict)
	assert.Contains(t, result.TTL.FreshFor, "5m", "the remaining sie grace window")
}

// TestExplain_BannedVariant pins the banned-variant resolution: the
// resolver is live, the nominal bucket's variant is present but
// lazily banned (a surrogate-key ban — the one predicate that can
// distinguish variants), so the next request misses and the ban
// descriptors carry the why.
func TestExplain_BannedVariant(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/bv"
	primary := cache.BuildKeyFromURL(url, nil)
	brHeader := header.NewMap(1)
	brHeader.Set(header.AcceptEncoding, "br")
	brKey := cache.VariantKey(primary, header.AcceptEncoding, brHeader, nil)

	primaryObj := &api.Object{
		Key: primary, StatusCode: 200, StoredAt: time.Now().Add(-time.Minute),
		TTL: time.Hour, VaryValue: header.AcceptEncoding,
	}
	require.NoError(t, rs.store.Put(context.Background(), primary, primaryObj.CloneForStorage(nil)))
	brObj := &api.Object{
		Key: brKey, StatusCode: 200, StoredAt: time.Now().Add(-time.Minute),
		TTL: time.Hour, VaryValue: header.AcceptEncoding,
		VaryKey:       cache.BuildVaryKey(header.AcceptEncoding, brHeader, nil),
		SurrogateKeys: []string{"products"},
	}
	require.NoError(t, rs.store.Put(context.Background(), brKey, brObj.CloneForStorage(nil)))

	// Surrogate bans are lazy-only (they skip the eager scan), so the
	// entries survive and the ban bites on the next lookup.
	_, err := rs.store.Ban(context.Background(), api.BanExpr{SurrogateKey: "products"})
	require.NoError(t, err)

	result := explainURL(context.Background(), url, rs)
	assert.Equal(t, "miss", result.Verdict)
	assert.Equal(t, "banned", result.Reason)
	assert.True(t, result.Stored.Present, "the banned variant physically sits in the tier")
	require.Len(t, result.Bans, 1)
	assert.Equal(t, "products", result.Bans[0].SurrogateKey,
		"the stored surrogate keys participate in the match")
}

// TestExplain_ClusterLocalOwner pins the no-ring owner report: a
// routeless, clusterless runState owns every key it stores.
func TestExplain_ClusterLocalOwner(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	url := "http://example.com/owned"
	key := cache.BuildKeyFromURL(url, nil)
	obj := explainObject(key, "/owned", 0, time.Hour, 0, 0)
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	result := explainURL(context.Background(), url, rs)
	assert.True(t, result.Cluster.Local)
	assert.Empty(t, result.Cluster.OwnerPeer)
	assert.True(t, result.Cluster.Local, "no ring: this node owns everything")
}

// TestExplain_ClusterRingOwner pins the ring-owner report on a real
// single-node cluster: the owner resolves by name with its data
// address, and IsLocal marks this node.
func TestExplain_ClusterRingOwner(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	c, err := cluster.New(cluster.Config{
		NodeName: "bouine-0",
		BindAddr: "127.0.0.1:0",
		Mode:     config.ClusterModeStrong,
		Logger:   observability.NoopLogger{},
		PeerInfo: api.PeerInfo{
			Name:      "bouine-0",
			Addr:      "127.0.0.1:0",
			DataAddr:  "127.0.0.1:9010",
			AdminAddr: "127.0.0.1:9000",
			Weight:    1.0,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Leave(context.Background()) })
	rs.clusterNode = c

	url := "http://example.com/ringed"
	key := cache.BuildKeyFromURL(url, nil)
	obj := explainObject(key, "/ringed", 0, time.Hour, 0, 0)
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	result := explainURL(context.Background(), url, rs)
	assert.True(t, result.Cluster.Local, "a single-node ring owns everything")
	assert.Equal(t, "bouine-0 (127.0.0.1:9010)", result.Cluster.OwnerPeer,
		"the owner peer reports by name with its data address")
	assert.Equal(t, "hit", result.Verdict)
}

// explainPeerFixture builds a strong/eventual cluster runState with a
// real ring: the local node bouine-0 plus an injected peer bouine-1
// whose AdminAddr points at peerAdminAddr (or is absent when empty),
// and a real PeerFetcher so the owner query rides the genuine peer
// channel (issue #971).
func explainPeerFixture(t *testing.T, mode config.ClusterMode, peerAdminAddr string) (*runState, *cluster.Cluster) {
	t.Helper()
	rs := explainTestState(t)
	rs.rings = observability.NewRings("bouine-0")
	c, err := cluster.New(cluster.Config{
		NodeName: "bouine-0",
		BindAddr: "127.0.0.1:0",
		Mode:     mode,
		Logger:   observability.NoopLogger{},
		PeerInfo: api.PeerInfo{
			Name: "bouine-0", Addr: "127.0.0.1:0",
			AdminAddr: "self:9000", DataAddr: "127.0.0.1:9010", Weight: 1.0,
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Leave(context.Background()) })
	if peerAdminAddr != "" {
		meta, err := cluster.EncodePeerInfoMeta(api.PeerInfo{
			Name: "bouine-1", Addr: "127.0.0.1:0",
			AdminAddr: peerAdminAddr, DataAddr: "127.0.0.1:9011", Weight: 1.0,
		})
		require.NoError(t, err)
		c.NotifyJoin(&memberlist.Node{Name: "bouine-1", Meta: meta})
	}
	rs.clusterNode = c
	rs.peerFetcher = cluster.NewPeerFetcherWithConfig(cluster.PeerFetcherConfig{MaxIdleConnDuration: 100 * time.Millisecond}, nil, nil)
	t.Cleanup(func() { _ = rs.peerFetcher.Close(context.Background()) })
	return rs, c
}

// nonOwnerURL finds a URL whose key the injected peer bouine-1 owns
// on the ring (issue #971 test setup).
func nonOwnerURL(t *testing.T, c *cluster.Cluster) string {
	t.Helper()
	for i := range 1000 {
		u := fmt.Sprintf("http://example.com/nonowner-%d", i)
		if !c.IsLocal(cache.BuildKeyFromURL(u, nil)) {
			return u
		}
	}
	t.Fatal("no non-owned key found in 1000 tries")
	return ""
}

// TestExplainOwnerTargeted_ForwardsToOwner pins the reported bug's fix
// (issue #971): on a non-owner in strong mode the default read returns
// the ring owner's document over the peer explain RPC — not the local
// MISS · not stored.
func TestExplainOwnerTargeted_ForwardsToOwner(t *testing.T) {
	t.Parallel()
	ownerDoc := admin.ExplainResult{
		URL: "http://example.com/x", Verdict: "hit", CacheResult: "HIT",
		Cluster: admin.ExplainCluster{Node: "bouine-1", OwnerPeer: "bouine-1 (127.0.0.1:9011)", Local: true},
		Stored:  admin.ExplainStored{Present: true, Tier: "hot"},
	}
	srv := fasthttptest.NewServer(t, cluster.NewPeerExplainHandler(func(_ context.Context, rawURL string) any {
		ownerDoc.URL = rawURL
		return ownerDoc
	}))
	t.Cleanup(srv.Close)

	rs, c := explainPeerFixture(t, config.ClusterModeStrong, srv.Addr)
	rawURL := nonOwnerURL(t, c)

	res := explainOwnerTargeted(context.Background(), rawURL, rs)
	assert.False(t, res.Partial)
	assert.Empty(t, res.PeerError)
	assert.Equal(t, "hit", res.Verdict, "the owner's document is returned, not the local miss")
	assert.Equal(t, "bouine-1", res.Cluster.Node, "the document names the owner as answering node")
	assert.True(t, res.Cluster.Local, "from the owner's perspective the key is local")
	assert.Equal(t, rawURL, res.URL)
}

// TestExplainOwnerTargeted_OwnerUnreachableFallsBackPartial pins the
// partial-failure semantics (issue #971): a dead owner (or an older
// peer answering 404 on the new RPC) falls back to the local document
// marked partial, with the failure surfaced — never hidden, never
// masking local state.
func TestExplainOwnerTargeted_OwnerUnreachableFallsBackPartial(t *testing.T) {
	t.Parallel()
	rs, c := explainPeerFixture(t, config.ClusterModeStrong, "127.0.0.1:1")
	rawURL := nonOwnerURL(t, c)

	res := explainOwnerTargeted(context.Background(), rawURL, rs)
	assert.True(t, res.Partial)
	assert.NotEmpty(t, res.PeerError)
	assert.Equal(t, "bouine-0", res.Cluster.Node, "the fallback document is the local node's")
	assert.Equal(t, "miss", res.Verdict)
	assert.Equal(t, "not-stored", res.Reason)
}

// TestExplainOwnerTargeted_OldPeerNon200FallsBackPartial pins the
// rolling-upgrade path: an old peer without /v1/peer/explain answers
// non-200 (401 on a token-protected peer, 404 when unauthenticated)
// and the caller falls back to local, partial.
func TestExplainOwnerTargeted_OldPeerNon200FallsBackPartial(t *testing.T) {
	t.Parallel()
	srv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusNotFound)
	})
	t.Cleanup(srv.Close)

	rs, c := explainPeerFixture(t, config.ClusterModeStrong, srv.Addr)
	rawURL := nonOwnerURL(t, c)

	res := explainOwnerTargeted(context.Background(), rawURL, rs)
	assert.True(t, res.Partial)
	assert.Contains(t, res.PeerError, "status 404")
	assert.Equal(t, "bouine-0", res.Cluster.Node)
}

// TestExplainOwnerTargeted_EventualModeIsLocal pins that in eventual
// mode there is no storage-affine owner — every node caches
// independently — so the default cluster read serves the local
// document complete (not partial), named by the answering node.
func TestExplainOwnerTargeted_EventualModeIsLocal(t *testing.T) {
	t.Parallel()
	rs, c := explainPeerFixture(t, config.ClusterModeEventual, "127.0.0.1:1")
	rawURL := nonOwnerURL(t, c)

	res := explainOwnerTargeted(context.Background(), rawURL, rs)
	assert.False(t, res.Partial)
	assert.Empty(t, res.PeerError, "no owner query was attempted in eventual mode")
	assert.Equal(t, "bouine-0", res.Cluster.Node)
}

// TestExplainOwnerTargeted_LocalOwnerIsNoop pins that the forwarding
// is a no-op when the answering node is the owner: the local document
// is served complete (not partial), with no peer RPC.
func TestExplainOwnerTargeted_LocalOwnerIsNoop(t *testing.T) {
	t.Parallel()
	rs, c := explainPeerFixture(t, config.ClusterModeStrong, "127.0.0.1:1")
	// Find a key the local node owns.
	rawURL := ""
	for i := range 1000 {
		u := fmt.Sprintf("http://example.com/owned-%d", i)
		if c.IsLocal(cache.BuildKeyFromURL(u, nil)) {
			rawURL = u
			break
		}
	}
	require.NotEmpty(t, rawURL)
	key := cache.BuildKeyFromURL(rawURL, nil)
	require.NoError(t, rs.store.Put(context.Background(), key, explainObject(key, "/owned", 10*time.Minute, time.Hour, 0, 0).CloneForStorage(nil)))

	res := explainOwnerTargeted(context.Background(), rawURL, rs)
	assert.False(t, res.Partial)
	assert.Empty(t, res.PeerError)
	assert.Equal(t, "hit", res.Verdict, "the local document is the authoritative one")
	assert.Equal(t, "bouine-0", res.Cluster.Node)
}

// TestExplainOwnerTargeted_Standalone pins the single-node behavior:
// the default read without a cluster is the local document, complete.
func TestExplainOwnerTargeted_Standalone(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	rs.rings = observability.NewRings("solo")
	res := explainOwnerTargeted(context.Background(), "http://example.com/solo", rs)
	assert.False(t, res.Partial)
	assert.Equal(t, "miss", res.Verdict)
	assert.Equal(t, "solo", res.Cluster.Node)
}

// TestExplain_EmptyStoredAtDoesNotReadFresh pins the issue #971
// acceptance test: an entry present in a tier that does not record
// StoredAt (empty string on the wire) must NOT flip the verdict to a
// hit — explainTTL cannot parse it, the freshness verdict stays empty,
// and the default branch reports miss/expired.
func TestExplain_EmptyStoredAtDoesNotReadFresh(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	rawURL := "http://example.com/nostamp"
	key := cache.BuildKeyFromURL(rawURL, nil)
	obj := explainObject(key, "/nostamp", 0, time.Hour, 0, 0)
	obj.StoredAt = time.Time{} // tier that does not record the fill time
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	st, ok := rs.store.Probe(key)
	require.True(t, ok)
	require.True(t, st.Present)
	assert.Empty(t, st.StoredAt, "the probe reports an empty StoredAt for a tier that does not record it")

	res := explainURL(context.Background(), rawURL, rs)
	assert.True(t, res.Stored.Present)
	assert.NotEqual(t, "hit", res.Verdict, "an empty StoredAt must not read as fresh")
	assert.Equal(t, "miss", res.Verdict)
	assert.Equal(t, "expired", res.Reason)
}

// buildExplainRouter assembles a routed runState with a configurable
// origin, the same wiring builder_routematch_test's buildTestRouter
// uses — but the origin here varies by request header so the tests
// below can fill genuine Vary variants through the real data plane.
func buildExplainRouter(t *testing.T, originHandler fasthttp.RequestHandler, routes ...config.Route) *runState {
	t.Helper()
	_, rs := routedFixture(t, originHandler, routedHotMaxBytes(1<<20), routedRoutes(routes...))
	return rs
}

// waitForFill synchronizes with the routed fast path's asynchronous
// fill: the MISS response returns before the store write lands, so a
// test that explains immediately races the fill. Polling the probe is
// the sanctioned synchronization (AGENTS.md §8 bans sleeps, not
// condition polling with a deadline).
func waitForFill(t *testing.T, rs *runState, rawURL string) {
	t.Helper()
	key := cache.BuildKeyFromURL(rawURL, policyForURL(rs, rawURL))
	require.Eventually(t, func() bool {
		st, ok := rs.store.Probe(key)
		return ok && st.Present
	}, 2*time.Second, 5*time.Millisecond, "the fill never landed in the store")
}

// serveWithAE serves one request through the data plane with an
// Accept-Encoding header, the way a real client would.
func serveWithAE(t *testing.T, rs *runState, host, path, ae string) {
	t.Helper()
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod("GET")
	ctx.Request.SetRequestURI(path)
	ctx.Request.Header.SetHost(host)
	ctx.Request.Header.Set(header.AcceptEncoding, ae)
	rs.router.ServeRequest(ctx)
}

// TestExplainRouted_VariantMatchHit is the end-to-end pin for the
// acceptance criterion the routeless tests cannot reach: the nominal
// browser request selects the br bucket, the br variant IS stored, and
// explain reports a hit — with the route's name and pool, the fill
// path's own cacheability verdict, and both variants enumerated with
// their bucket labels through the handler's index.
func TestExplainRouted_VariantMatchHit(t *testing.T) {
	t.Parallel()
	originHandler := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=3600")
		ctx.Response.Header.Set(header.Vary, header.AcceptEncoding)
		ctx.SetStatusCode(fasthttp.StatusOK)
		_, _ = ctx.Write([]byte("body-" + string(ctx.Request.Header.Peek(header.AcceptEncoding))))
	}
	rs := buildExplainRouter(t, originHandler, config.Route{
		Name: "shop", Pool: "app", Match: config.RouteMatch{Host: "www.example.com"},
	})

	// Fill the br variant through the data plane — the bucket the
	// pinned nominal request selects. (The two-dialect enumeration is
	// pinned at the cache layer in TestVariantsOf; here one genuine
	// fill is enough to pin the routed end-to-end chain.)
	serveWithAE(t, rs, "www.example.com", "/v", "br")
	waitForFill(t, rs, "http://www.example.com/v")

	result := explainURL(context.Background(), "http://www.example.com/v", rs)
	assert.Equal(t, "hit", result.Verdict)
	assert.Equal(t, "HIT", result.CacheResult)
	assert.Equal(t, "shop", result.Route.Name)
	assert.Equal(t, "app", result.Route.Pool)
	assert.Equal(t, "cacheable", result.Cacheable.Verdict)
	assert.Equal(t, "max-age=3600", result.Cacheable.Directives)

	assert.Equal(t, header.AcceptEncoding, result.Variant.Vary)
	assert.Equal(t, "br", result.Variant.RequestBucket,
		"the pinned nominal request selects the br bucket")
	assert.True(t, result.Variant.Matched, "the br variant is stored")

	require.Len(t, result.Variant.StoredVariants, 1)
	sv := result.Variant.StoredVariants[0]
	assert.Equal(t, "br", sv.Bucket, "the index enumerated the variant with its derived bucket label")
	assert.True(t, sv.Fresh, "the fill is young")
	assert.Equal(t, "hot", sv.Tier)
	assert.NotEmpty(t, sv.Age, "the freshness row reads the variant's age")
	assert.Equal(t, len(result.Variant.StoredVariants), result.Stored.VariantsPresent,
		"the stored section reports the enumerated variant count")
	assert.Equal(t, "fresh", result.TTL.Verdict)
	assert.True(t, result.Stored.Present)
	assert.Empty(t, result.Bans)
}

// TestExplainRouted_QueryPolicyDerivation pins the key derivation on
// a route with a query policy: the raw query and the policy's
// stripped names both appear, computed by the same predicate the key
// builder uses.
func TestExplainRouted_QueryPolicyDerivation(t *testing.T) {
	t.Parallel()
	originHandler := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(fasthttp.StatusOK)
	}
	rs := buildExplainRouter(t, originHandler, config.Route{
		Name: "track", Pool: "app",
		Cache: config.RouteCache{Key: config.RouteKey{
			StripQueryParams: []string{"utm_source"},
		}},
	})

	result := explainURL(context.Background(), "http://www.example.com/t?utm_source=x&v=2", rs)
	assert.Equal(t, "track", result.Route.Name)
	var stripped []string
	for _, step := range result.Key.Derivation {
		switch step.Step {
		case "host":
			assert.Equal(t, "www.example.com", step.Value)
		case "path":
			assert.Equal(t, "/t", step.Value)
		case "query":
			assert.Equal(t, "utm_source=x&v=2", step.Value)
		case "query_policy":
			stripped = step.Stripped
		}
	}
	assert.Equal(t, []string{"utm_source"}, stripped,
		"the derivation reports the policy's actual effect on this query")
}

// TestExplainRouted_NotCacheable pins the not-cacheable branch end to
// end: a stored object whose headers fail the route's fill-time
// verdict (config drift, the one way this happens) explains as
// MISS · not cacheable, with the directives reported verbatim.
func TestExplainRouted_NotCacheable(t *testing.T) {
	t.Parallel()
	originHandler := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "max-age=60")
		ctx.SetStatusCode(fasthttp.StatusOK)
	}
	rs := buildExplainRouter(t, originHandler, config.Route{
		Name: "shop", Pool: "app", Match: config.RouteMatch{Host: "www.example.com"},
	})

	// Hand-store a response the route would no longer accept, the way
	// a config change between fill and explain leaves the store.
	// A policy-less route resolves to the default host-ful policy,
	// exactly what the data plane computes for such routes.
	key := cache.BuildKeyFromURL("http://www.example.com/private", policyForURL(rs, "http://www.example.com/private"))
	m := header.NewMap(2)
	m.Set(header.XBouineHost, "www.example.com")
	m.Set(header.XBouinePath, "/private")
	obj := &api.Object{
		Key:          key,
		Header:       m,
		StatusCode:   200,
		StoredAt:     time.Now(),
		TTL:          time.Hour,
		CacheControl: "private",
	}
	require.NoError(t, rs.store.Put(context.Background(), key, obj.CloneForStorage(nil)))

	result := explainURL(context.Background(), "http://www.example.com/private", rs)
	assert.Equal(t, "miss", result.Verdict)
	assert.Equal(t, "not-cacheable", result.Reason)
	assert.Equal(t, "not-cacheable", result.Cacheable.Verdict)
	assert.Equal(t, "private", result.Cacheable.Directives)
	assert.Equal(t, "fresh", result.TTL.Verdict,
		"the entry itself is fresh — cacheability is the config-drift signal")
}

// TestExplainRouted_Bypass pins the bypass contract cachecheck
// established: an unparseable URL produces no key, so there is no
// chain to explain.
func TestExplainRouted_Bypass(t *testing.T) {
	t.Parallel()
	rs := explainTestState(t)
	for _, rawURL := range []string{"", "://unparseable"} {
		result := explainURL(context.Background(), rawURL, rs)
		assert.Equal(t, "bypass", result.Verdict, "url %q", rawURL)
		assert.Equal(t, "BYPASS", result.CacheResult)
	}
}

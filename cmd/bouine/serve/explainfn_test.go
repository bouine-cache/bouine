package serve

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hashicorp/memberlist"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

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

// TestProbeVariantBucket pins the label probe: a variant's stored
// assertion key resolves back to its bucket name through the same
// BuildVaryKey that stamped it.
func TestProbeVariantBucket(t *testing.T) {
	t.Parallel()
	gzipHeader := header.NewMap(1)
	gzipHeader.Set(header.AcceptEncoding, "gzip")
	gzipKey := cache.BuildVaryKey(header.AcceptEncoding, gzipHeader, nil)
	assert.Equal(t, "gzip", probeVariantBucket(header.AcceptEncoding, gzipKey, nil),
		"the assertion key resolves back to its bucket label")

	// Non-encoding Vary carries no derivable label.
	langHeader := header.NewMap(1)
	langHeader.Set("Accept-Language", "fr-FR")
	langKey := cache.BuildVaryKey("Accept-Language", langHeader, nil)
	assert.Empty(t, probeVariantBucket("Accept-Language", langKey, nil))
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

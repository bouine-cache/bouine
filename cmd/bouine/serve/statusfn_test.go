package serve

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/runtime/shutdown"
	"github.com/bouine-cache/bouine/pkg/api"
)

// TestStatusCacheCluster_SumsStoreStats pins the status default
// cluster cache aggregate (issue #971): the section equals the sum of the
// per-peer cumulative store stats, with peer coverage, and the local
// Cache section is untouched.
func TestStatusCacheCluster_SumsStoreStats(t *testing.T) {
	t.Parallel()
	e, _ := keysFixture(t)
	peers := []dashboard.PeerResult{
		{NodeName: "test-node", Summary: observability.MetricsSummary{Store: &api.Stats{
			Hits: 10, Misses: 5, Evictions: 1, HotEntries: 3, HotBytes: 300, WarmEntries: 2, WarmBytes: 200, WarmDiskBytes: 400,
		}}},
		{NodeName: "bouine-1", Summary: observability.MetricsSummary{Store: &api.Stats{
			Hits: 22, Misses: 8, Evictions: 2, HotEntries: 4, HotBytes: 500, WarmEntries: 1, WarmBytes: 100, WarmDiskBytes: 150,
		}}},
	}

	agg := e.statusCacheCluster(peers)
	require.NotNil(t, agg)
	assert.False(t, agg.Partial)
	assert.Equal(t, int64(32), agg.Hits)
	assert.Equal(t, int64(13), agg.Misses)
	assert.Equal(t, int64(3), agg.Evictions)
	assert.InDelta(t, float64(32)/45.0, agg.HitRatio, 1e-9)
	assert.Equal(t, int64(7), agg.Hot.Entries)
	assert.Equal(t, int64(800), agg.Hot.Bytes)
	assert.Equal(t, int64(3), agg.Warm.Entries)
	assert.Equal(t, int64(550), agg.Warm.DiskBytes)
	require.Len(t, agg.Peers, 2)
	assert.Equal(t, "test-node", agg.Peers[0].Name)
	assert.False(t, agg.Peers[0].Stale)
}

// TestStatusCacheCluster_PartialOnStaleOrMissingStore pins phase 3 of
// issue #971: an unreachable peer (stale, last-known or empty summary)
// or a peer too old to send store stats marks the section partial
// instead of being silently dropped from the sum.
func TestStatusCacheCluster_PartialOnStaleOrMissingStore(t *testing.T) {
	t.Parallel()
	e, _ := keysFixture(t)
	peers := []dashboard.PeerResult{
		{NodeName: "test-node", Summary: observability.MetricsSummary{Store: &api.Stats{Hits: 10, Misses: 5, HotEntries: 3}}},
		{NodeName: "bouine-1", Stale: true, Err: assert.AnError, Summary: observability.MetricsSummary{Store: &api.Stats{Hits: 22}}},
		{NodeName: "bouine-2", Summary: observability.MetricsSummary{}}, // old peer: Store nil
	}

	agg := e.statusCacheCluster(peers)
	require.NotNil(t, agg)
	assert.True(t, agg.Partial)
	assert.Equal(t, int64(32), agg.Hits, "the stale peer's last-known summary is summed but marked partial; the old peer has no store stats to sum")
	require.Len(t, agg.Peers, 3)
	assert.True(t, agg.Peers[1].Stale)
	assert.False(t, agg.Peers[2].Stale)

	assert.Nil(t, e.statusCacheCluster(nil), "no fan-out result, no section")
}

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
	_, dash := dashboard.New(dashboard.Config{
		Rings:    rs.rings,
		PeersFn:  func() []api.PeerInfo { return []api.PeerInfo{{Name: "test-node", AdminAddr: "self:9000"}} },
		SelfAddr: "self:9000",
		Logger:   observability.NoopLogger{},
		StoreFn:  rs.store.Stats,
		Version:  "test",
	})

	report := e.statusFn(rs, dash)(context.Background(), false)
	assert.Nil(t, report.CacheCluster, "a self-only fan-out must not duplicate the local cache section")
	assert.NotNil(t, report.Cache)
}

package admin

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/pkg/api"
)

// TestStatusCacheCluster_SumsStoreStats pins the status default
// cluster cache aggregate (issue #971): the section equals the sum of the
// per-peer cumulative store stats, with peer coverage, and the local
// Cache section is untouched.
func TestStatusCacheCluster_SumsStoreStats(t *testing.T) {
	t.Parallel()
	peers := []PeerSample{
		{NodeName: "test-node", Summary: observability.MetricsSummary{Store: &api.Stats{
			Hits: 10, Misses: 5, Evictions: 1, HotEntries: 3, HotBytes: 300, WarmEntries: 2, WarmBytes: 200, WarmDiskBytes: 400,
		}}},
		{NodeName: "bouine-1", Summary: observability.MetricsSummary{Store: &api.Stats{
			Hits: 22, Misses: 8, Evictions: 2, HotEntries: 4, HotBytes: 500, WarmEntries: 1, WarmBytes: 100, WarmDiskBytes: 150,
		}}},
	}

	st := &DaemonState{}
	agg := StatusCacheClusterFor(st, peers)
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
	peers := []PeerSample{
		{NodeName: "test-node", Summary: observability.MetricsSummary{Store: &api.Stats{Hits: 10, Misses: 5, HotEntries: 3}}},
		{NodeName: "bouine-1", Stale: true, Err: assert.AnError, Summary: observability.MetricsSummary{Store: &api.Stats{Hits: 22}}},
		{NodeName: "bouine-2", Summary: observability.MetricsSummary{}}, // old peer: Store nil
	}

	st := &DaemonState{}
	agg := StatusCacheClusterFor(st, peers)
	require.NotNil(t, agg)
	assert.True(t, agg.Partial)
	assert.Equal(t, int64(32), agg.Hits, "the stale peer's last-known summary is summed but marked partial; the old peer has no store stats to sum")
	require.Len(t, agg.Peers, 3)
	assert.True(t, agg.Peers[1].Stale)
	assert.False(t, agg.Peers[2].Stale)

	assert.Nil(t, StatusCacheClusterFor(st, nil), "no fan-out result, no section")
}

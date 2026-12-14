package serve

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/runtime/shutdown"
	"github.com/bouine-cache/bouine/pkg/api"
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

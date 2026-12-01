//go:build integration

package integration_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// Strong mode: bare `GET /v1/status` (no param) is the cluster view on
// every pod (issue #971) — the cache_cluster aggregate is attached and
// the peer coverage lists the whole ring — while `node=1` is the
// node-local opt-out with no aggregate section.
func TestStrong_StatusDefaultIsClusterView(t *testing.T) {
	s := sharedCluster(t, "strong")

	// Prime some traffic so the store stats and ring counters are
	// non-zero on the serving node.
	resp := s.Get(t, 0, "/hit?x=reads-default-status")
	require.Equal(t, "MISS", resp.Header.Get("X-Cache"))
	time.Sleep(200 * time.Millisecond)
	resp = s.Get(t, 0, "/hit?x=reads-default-status")
	require.Equal(t, "HIT", resp.Header.Get("X-Cache"))

	alive := s.AliveNodes()
	require.GreaterOrEqual(t, len(alive), 2)
	for _, i := range alive {
		code, body := s.AdminGet(t, i, "/v1/status")
		require.Equal(t, 200, code, "node %d body: %s", i, body)
		var doc bouineapi.StatusReport
		require.NoError(t, json.Unmarshal(body, &doc))
		require.NotNil(t, doc.CacheCluster, "node %d: the default status carries the cluster cache aggregate", i)
		assert.False(t, doc.CacheCluster.Partial, "node %d", i)
		assert.Len(t, doc.CacheCluster.Peers, len(alive), "node %d: every alive peer is named in the coverage", i)
		assert.Greater(t, doc.CacheCluster.Hits+doc.CacheCluster.Misses, int64(0),
			"node %d: the aggregate sums the primed traffic", i)
		require.NotEmpty(t, doc.Cluster.Peers, "node %d: per-peer rows present", i)
		assert.NotEmpty(t, doc.Node.Name, "node %d: the report names the answering node", i)

		code, body = s.AdminGet(t, i, "/v1/status?node=1")
		require.Equal(t, 200, code, "node %d body: %s", i, body)
		var local bouineapi.StatusReport
		require.NoError(t, json.Unmarshal(body, &local))
		assert.Nil(t, local.CacheCluster, "node %d: node=1 has no cluster aggregate", i)
	}
}

// Strong mode: bare `GET /v1/keys/top` (no param) merges every peer's
// URL ring on every pod (issue #971) — the primed miss prefix shows up
// regardless of which pod answered — while `node=1` is the answering
// pod's own ring only.
func TestStrong_KeysTopDefaultMergesCluster(t *testing.T) {
	s := sharedCluster(t, "strong")

	// One MISS is enough for the URL ring to record the prefix (the
	// default sample rate records every non-HIT request).
	resp := s.Get(t, 0, "/missonly/deep/path?x=reads-default-keys")
	require.Equal(t, "MISS", resp.Header.Get("X-Cache"))
	time.Sleep(300 * time.Millisecond)

	for _, i := range s.AliveNodes() {
		code, body := s.AdminGet(t, i, "/v1/keys/top?limit=10")
		require.Equal(t, 200, code, "node %d body: %s", i, body)
		var doc bouineapi.KeysTopResult
		require.NoError(t, json.Unmarshal(body, &doc))
		assert.True(t, doc.Cluster, "node %d: the default listing is the cluster merge", i)
		assert.NotEmpty(t, doc.Peers, "node %d: peer coverage reported", i)
		assert.NotEmpty(t, doc.Node, "node %d: the answering node is named", i)
		assert.False(t, doc.Partial, "node %d", i)
		found := false
		for _, e := range doc.Entries {
			if strings.HasPrefix(e.Prefix, "/missonly") {
				found = true
				assert.Positive(t, e.Misses)
			}
		}
		assert.True(t, found, "node %d: the merged listing contains the primed miss prefix", i)

		code, body = s.AdminGet(t, i, "/v1/keys/top?limit=10&node=1")
		require.Equal(t, 200, code, "node %d body: %s", i, body)
		var local bouineapi.KeysTopResult
		require.NoError(t, json.Unmarshal(body, &local))
		assert.False(t, local.Cluster, "node %d: node=1 is not a cluster merge", i)
		assert.Empty(t, local.Peers, "node %d: node=1 carries no coverage", i)
	}
}

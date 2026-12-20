package keys

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/bouine-cache/bouine/pkg/bouineapi"
) // TestRenderKeysTop_SelfOnlyMergeOmitsCoverageLine pins the renderer
// guard: a cluster merge that covered only this node (standalone) does
// not print a "merged over 1 peers" line; a real multi-peer merge does.
func TestRenderKeysTop_SelfOnlyMergeOmitsCoverageLine(t *testing.T) {
	t.Parallel()
	selfOnly := &bouineapi.KeysTopResult{
		Kind: "top", Node: "solo", Cluster: true,
		Peers:   []bouineapi.PeerCoverage{{Name: "solo"}},
		Entries: []bouineapi.KeysTopEntry{{Prefix: "/a", Requests: 1, Misses: 1}},
	}
	assert.NotContains(t, renderKeysTop(selfOnly), "cluster: merged")

	multi := &bouineapi.KeysTopResult{
		Kind: "top", Node: "n0", Cluster: true, Partial: true,
		Peers:   []bouineapi.PeerCoverage{{Name: "n0"}, {Name: "n1", Stale: true}},
		Entries: []bouineapi.KeysTopEntry{{Prefix: "/a", Requests: 1, Misses: 1}},
	}
	out := renderKeysTop(multi)
	assert.Contains(t, out, "cluster: merged over 2 peers")
	assert.Contains(t, out, "PARTIAL")
}

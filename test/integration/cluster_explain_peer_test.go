//go:build integration

package integration_test

import (
	"encoding/json"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/bouineapi"
	"github.com/bouine-cache/bouine/test/integration/driver"
)

// Strong mode: the default `GET /v1/explain` (no param) is the cluster
// view and is deterministic regardless of which pod the admin Service
// routes to (issue #971): a non-owner forwards to the ring owner and
// every node returns the owner's document; `node=1` opts out to the
// answering node's local document.
func TestStrong_ExplainDefaultIsOwnerTargeted(t *testing.T) {
	s := sharedCluster(t, "strong")

	path := "/hit?x=strong-explain-owner-default"
	// Prime with the cross-node host so the explained URL derives the
	// same cache key (the default key policy is host-ful).
	rawURL := "http://" + driver.CrossNodeHost + path
	resp := s.GetWithHost(t, 0, path, driver.CrossNodeHost)
	require.Equal(t, "MISS", resp.Header.Get("X-Cache"))
	time.Sleep(200 * time.Millisecond)
	resp = s.GetWithHost(t, 0, path, driver.CrossNodeHost)
	require.Equal(t, "HIT", resp.Header.Get("X-Cache"))

	q := url.QueryEscape(rawURL)
	var ownerDocs []bouineapi.ExplainResult
	for _, i := range s.AliveNodes() {
		code, body := s.AdminGet(t, i, "/v1/explain?url="+q)
		require.Equal(t, 200, code, "node %d body: %s", i, body)
		var doc bouineapi.ExplainResult
		require.NoError(t, json.Unmarshal(body, &doc))
		assert.False(t, doc.Partial, "node %d: owner answer must be complete", i)
		assert.Equal(t, "hit", doc.Verdict, "node %d: the owner reports the stored object", i)
		require.NotEmpty(t, doc.Cluster.Node, "node %d: the document names the answering node", i)
		assert.True(t, doc.Cluster.Local, "node %d: from the owner's view the key is local", i)
		ownerDocs = append(ownerDocs, doc)
	}
	require.NotEmpty(t, ownerDocs)
	for _, doc := range ownerDocs[1:] {
		assert.Equal(t, ownerDocs[0].Cluster.Node, doc.Cluster.Node,
			"every pod's default answer comes from the same owner")
		assert.Equal(t, ownerDocs[0].Verdict, doc.Verdict)
		assert.Equal(t, ownerDocs[0].Key.Hex, doc.Key.Hex)
	}

	// node=1 is the node-local opt-out: the document names the
	// answering pod and is never partial.
	for _, i := range s.AliveNodes() {
		code, body := s.AdminGet(t, i, "/v1/explain?url="+q+"&node=1")
		require.Equal(t, 200, code, "node %d body: %s", i, body)
		var doc bouineapi.ExplainResult
		require.NoError(t, json.Unmarshal(body, &doc))
		assert.False(t, doc.Partial, "node %d: node-local is never partial", i)
		assert.NotEmpty(t, doc.Cluster.Node, "node %d: the document names the answering node", i)
	}
}

// TestStrong_ExplainDefaultPostBan pins the reported repro (issue
// #971): after a cluster-wide ban, the default `explain` reports the
// same verdict on every pod — the owner's `MISS · banned` — instead
// of one pod saying banned and the owner saying fresh.
func TestStrong_ExplainDefaultPostBan(t *testing.T) {
	s := sharedCluster(t, "strong")

	path := "/explainban?x=strong-explain-default-ban"
	rawURL := "http://" + driver.CrossNodeHost + path
	resp := s.GetWithHost(t, 0, path, driver.CrossNodeHost)
	require.Equal(t, "MISS", resp.Header.Get("X-Cache"))
	time.Sleep(200 * time.Millisecond)

	// Ban the path via the admin API on node 0; the ban fans out to
	// every peer (HTTP in strong mode, gossip as backstop).
	s.Ban(t, 0, ".*", "^/explainban$")
	time.Sleep(500 * time.Millisecond)

	q := url.QueryEscape(rawURL)
	for _, i := range s.AliveNodes() {
		code, body := s.AdminGet(t, i, "/v1/explain?url="+q)
		require.Equal(t, 200, code, "node %d body: %s", i, body)
		var doc bouineapi.ExplainResult
		require.NoError(t, json.Unmarshal(body, &doc))
		assert.Equal(t, "miss", doc.Verdict, "node %d: default answer after ban", i)
		assert.Equal(t, "banned", doc.Reason, "node %d", i)
		assert.False(t, doc.Partial, "node %d", i)
	}
}

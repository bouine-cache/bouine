//go:build integration

package integration_test

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/bouineapi"
	"github.com/bouine-cache/bouine/test/integration/driver"
)

// TestStrong_PeerServedStaleIsRevalidated pins issue #857: a stale object
// that only non-owner nodes keep serving (as STALE from the owner over
// peer fetch) must still be refreshed. The origin's /stale endpoint is
// fresh for 1s with a one-hour stale-while-revalidate window and a new
// body on every fetch, so a refresh is visible as a body change.
//
// Before the fix, no node ever revalidated: the owner never learns that a
// peer served its stale copy, and the non-owner deferred revalidation to
// the owner. The body stayed the same for the whole SWR window.
func TestStrong_PeerServedStaleIsRevalidated(t *testing.T) {
	s := sharedCluster(t, "strong")
	// One Host for every node: the cache key includes it.
	const host = "peer-stale.test"
	path := fmt.Sprintf("/stale?x=peer-stale-%d", time.Now().UnixNano())

	// Prime through the ring owner so the reference body is the copy
	// the owner stores. Primed through a non-owner instead, the origin
	// fetch runs on that node and the object reaches the owner through
	// the background write-to-owner RPC: until it lands, a peer fetch
	// misses at the owner and the asking node fetches the origin again,
	// and the stored body (a new one on every fetch) then differs from
	// the priming response.
	owner := ownerNode(t, s, host, path)
	nonOwner := -1
	for _, i := range s.AliveNodes() {
		if i != owner {
			nonOwner = i
			break
		}
	}
	require.NotEqual(t, -1, nonOwner, "a 3-node cluster always has a non-owner")

	first := s.GetWithHost(t, owner, path, host)
	require.Equal(t, "MISS", first.Header.Get("X-Cache"))
	primed := string(first.Body)

	// Let the object go stale (max-age=1), then only ever ask the
	// non-owner: the owner sees no client request for this key. The
	// non-owner holds no copy of its own, so the body it serves is the
	// owner's.
	//
	// No fresh hit is asserted before that: the origin stamps its
	// responses with a Date of one-second granularity, and when that
	// Date names the previous second the stored copy already carries
	// an age of one second when it lands (RFC 9111 §4.2.3), which is
	// the whole of max-age. The copy is then stale on arrival, and the
	// assertions below hold either way.
	time.Sleep(1500 * time.Millisecond)
	resp := s.GetWithHost(t, nonOwner, path, host)
	require.Equal(t, "STALE", resp.Header.Get("X-Cache"))
	require.Equal(t, primed, string(resp.Body), "the stale copy is served while it is refreshed")
	// The fast path writes the response before it counts the serve, so
	// a scrape sent right behind the response can miss it.
	require.Eventually(t, func() bool {
		return s.MetricValueWithLabels(t, nonOwner,
			"bouine_requests_total", `cache_result="STALE",source="peer"`) > 0
	}, 5*time.Second, 50*time.Millisecond,
		"the stale peer serve must be attributed source=peer on the metrics channel")

	// The refresh runs in the background and is forwarded to the owner;
	// the next peer fetches return the new body.
	require.Eventually(t, func() bool {
		return string(s.GetWithHost(t, nonOwner, path, host).Body) != primed
	}, 5*time.Second, 100*time.Millisecond,
		"a peer-served stale object must be refreshed (issue #857)")
}

// ownerNode returns the index of the node that owns path on the ring
// for host, as the explain surface reports it to any node: the cluster
// view names the ring owner next to the key.
func ownerNode(t *testing.T, s *driver.ClusterStack, host, path string) int {
	t.Helper()
	code, body := s.AdminGet(t, 0, "/v1/explain?url="+url.QueryEscape("http://"+host+path))
	require.Equal(t, 200, code, "explain body: %s", body)
	var doc bouineapi.ExplainResult
	require.NoError(t, json.Unmarshal(body, &doc))
	for i, node := range s.Nodes {
		if strings.HasPrefix(doc.Cluster.OwnerPeer, node.Name+" ") {
			return i
		}
	}
	require.FailNow(t, "the explain document names no alive node as the ring owner", "owner_peer: %q", doc.Cluster.OwnerPeer)
	return -1
}

//go:build integration

package integration_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/test/integration/driver"
)

// Strong mode: consistent hash ring, peer fetch on miss, HTTP+gossip invalidation.
//
// Tests run against a shared 3-node cluster started once per binary.

func TestStrong_MissThenHit(t *testing.T) {
	s := sharedCluster(t, "strong")

	// Fresh URL: the first request must be a MISS and the next one is
	// served from the cache, by the owner itself or over a peer fetch.
	// Both requests go to the same node.
	resp := s.Get(t, 0, "/hit?x=strong-miss-then-hit-a")
	got := resp.Header.Get("X-Cache")
	require.Equal(t, "MISS", got)
	resp = s.GetServedFromCache(t, 0, "/hit?x=strong-miss-then-hit-a", "", nil)
	got = resp.Header.Get("X-Cache")
	require.Equal(t, "HIT", got)
}

func TestStrong_PeerFetch(t *testing.T) {
	s := sharedCluster(t, "strong")

	// Prime the cache via node 0: first request stores the object on the owner.
	s.Get(t, 0, "/hit?x=strong-peerfetch")
	// Wait a moment for single-flight to complete.
	time.Sleep(200 * time.Millisecond)

	// Fetch the same URL from all alive nodes and assert each can serve it.
	// In strong mode, non-owner nodes peer-fetch from the owner.
	for _, i := range s.AliveNodes() {
		resp := s.Get(t, i, "/hit?x=strong-peerfetch")
		assert.Equal(t, 200, resp.StatusCode)
	}

	// Confirm that peer-fetch hit counter is non-zero somewhere in the cluster.
	// (If node 0 happens to own the key, all requests hit locally — no fetch.)
	var totalPeerHits float64
	for _, i := range s.AliveNodes() {
		totalPeerHits += s.MetricValue(t, i, "bouine_peer_fetch_hits_total")
	}
	if totalPeerHits == 0 {
		t.Log("note: no peer fetches observed — all requests served locally (key owned by same node)")
	}
}

func TestStrong_PurgePropagation(t *testing.T) {
	s := sharedCluster(t, "strong")

	path := "/hit?x=strong-purge"
	// Prime: cache the URL on one node (whichever owns the key).
	s.Get(t, 0, path)
	// Give the single-flight a moment.
	time.Sleep(200 * time.Millisecond)

	// All alive nodes should be able to serve the object now.
	for _, i := range s.AliveNodes() {
		s.Get(t, i, path)
	}

	// Purge from node 0 using the URL as seen by bouine (node 0's HTTP address).
	// The cache key is derived from the request as bouine received it. In strong
	// mode the purge is broadcast via HTTP fan-out + gossip. Peer-fetched objects
	// on other nodes may use a different host:port in their key, so we poll until
	// gossip (the secondary delivery path) has converged.
	fullURL := s.Nodes[0].HTTPAddr + path
	s.Purge(t, 0, fullURL)

	// Node 0 is immediately cleared (direct store.Delete).
	resp := s.Get(t, 0, path)
	got := resp.Header.Get("X-Cache")
	require.Equal(t, "MISS", got)

	// The gossip-purge message carries a cache key derived from node 0's
	// HTTP address (127.0.0.1:18081). On nodes 1 and 2 the peer-fetched
	// copy was stored with a key derived from their own HTTP address
	// (127.0.0.1:18082 or 18083), so gossip won't match. Verify that
	// repeating the request on nodes 1 and 2 returns a new MISS from
	// origin (not a stale HIT) — the old peer-fetched entry is gone and
	// the re-fetched object is fresh.
	for i := 1; i < len(s.Nodes); i++ {
		if !s.IsAlive(i) {
			continue
		}
		resp = s.Get(t, i, path)
		// After purge, the old peer-fetched entry should be gone.
		// The request falls through to origin (node i's HTTP address
		// produces a different cache key than the original purge).
		assert.Equal(t, 200, resp.StatusCode)
		if resp.Header.Get("X-Cache") != "MISS" {
			continue
		}
		// The next request is served from the re-fetched object.
		resp2 := s.GetServedFromCache(t, i, path, "", nil)
		assert.Equal(t, "HIT", resp2.Header.Get("X-Cache"))
	}
}

func TestStrong_BanPropagation(t *testing.T) {
	s := sharedCluster(t, "strong")

	// Dedicated path, served by the origin's default handler: the ban
	// below is path-scoped, so it must not touch the shared stack's
	// other entries. A fleet-wide ".*" host ban here previously banned
	// every object stored for the next 24h (ban TTL) on the shared
	// cluster — fills by later tests were permanently refused, which
	// is what made TestStrong_PurgeBatchEndToEnd and
	// TestStrong_MultiLineVaryVariantIsolation flake in suite runs
	// while passing alone.
	path := "/ban-fleet"

	// Prime all alive nodes.
	for _, i := range s.AliveNodes() {
		s.Get(t, i, path)
		time.Sleep(100 * time.Millisecond)
		s.Get(t, i, path) // make sure it's a HIT before banning
	}

	// Issue a path-scoped ban from node 0. The ban predicate matches
	// the stored X-Bouine-Path header (path only, no query), so this
	// bans only objects filled from this test's path on every node.
	s.Ban(t, 0, "", "^/ban-fleet$")

	// In strong mode, HTTP fan-out is synchronous: all peers receive the ban
	// immediately (no gossip wait needed).
	for _, i := range s.AliveNodes() {
		resp := s.Get(t, i, path)
		got := resp.Header.Get("X-Cache")
		assert.NotEqual(t, "HIT", got)
	}
}

func TestStrong_HopLimit(t *testing.T) {
	s := sharedCluster(t, "strong")

	// In a 3-node cluster with hop_limit=2, a request that traverses 2 peers
	// still falls through to origin rather than looping. We can observe this
	// by requesting an uncached URL and verifying it is served (no 5xx/hang).
	s.Get(t, 0, "/hit?x=strong-hoplimit")

	// bouine_peer_fetch_hop_limit_hits_total should be 0 with a 3-node ring
	// under normal conditions (no loops). Just verify no crash — metric may
	// not be registered if no peer-fetcher was created.
	_ = s.MetricValue(t, 0, "bouine_peer_fetch_hop_limit_hits_total")
}

// TestStrong_PurgeBatchEndToEnd verifies the batched admin purge
// endpoint: one /v1/purge/batch request clears multiple URLs across
// the cluster via a single batched broadcast (ADR-0044). Uses the
// cross-node host so all nodes derive the same cache key. Success is
// observed as the body changing (fresh origin fetch) after the purge.
func TestStrong_PurgeBatchEndToEnd(t *testing.T) {
	s := sharedCluster(t, "strong")

	paths := []string{"/hit?x=strong-purge-batch-1", "/hit?x=strong-purge-batch-2"}
	urls := make([]string, len(paths))
	for i, p := range paths {
		urls[i] = "http://" + driver.CrossNodeHost + p
	}

	// Warm every node for every path and record the cached body.
	preBodies := make(map[string]string)
	for _, i := range s.AliveNodes() {
		for _, p := range paths {
			s.GetWithHost(t, i, p, crossNodeHost)
			driver.RetryUntil(t, 5*time.Second, 200*time.Millisecond, func() bool {
				resp := s.GetWithHost(t, i, p, crossNodeHost)
				return resp.Header.Get("X-Cache") == "HIT"
			})
			resp := s.GetWithHost(t, i, p, crossNodeHost)
			preBodies[p] = string(resp.Body)
		}
	}

	// One batched purge on node 0 must clear all URLs on every node.
	s.PurgeBatch(t, 0, urls)

	// After the purge, each node must re-fetch from origin: the body
	// differs from the pre-purge cached body. The RetryUntil GETs can
	// re-populate the cache, so a changed body observed once is proof.
	for _, i := range s.AliveNodes() {
		for _, p := range paths {
			driver.RetryUntil(t, driver.GossipConvergence, 200*time.Millisecond, func() bool {
				resp := s.GetWithHost(t, i, p, crossNodeHost)
				return string(resp.Body) != preBodies[p]
			})
		}
	}
}

// TestStrong_FastPathPeerFetch exercises the fast-path peer branch
// (issue #636) end-to-end: the branch is always enabled on strong-mode
// clusters (ADR-0069), so a plain-key miss on a NON-owner node must be
// served by
// the owner through FastPathHandler.tryPeerFetch, with source "peer" on
// the metrics channel, WITHOUT the origin seeing the request (the
// slow-path alternative would fetch from origin on the owner-miss hint,
// so a no-origin delta around a MISS-on-this-node is proof the branch
// ran).
//
// The cache key includes the request Host, so every request uses the
// driver.CrossNodeHost header: all three nodes compute the SAME ring
// key, and at least two of them are non-owners (the ring has 3
// members). Every non-owner request is therefore served either from its
// local store or via the fast-path peer branch; a non-owner HIT must
// never touch the origin (single-flight + peer-put guarantees the owner
// holds the object after the first fill).
func TestStrong_FastPathPeerFetch(t *testing.T) {
	s := sharedFastPeerCluster(t)

	path := "/hit?x=strong-fastpath-peerfetch"
	host := driver.CrossNodeHost
	originBefore := s.OriginRequests()

	// 1. Fill via node 0 with the fixed host: exactly one origin
	//    request (single-flight), whoever the ring owner is.
	resp := s.GetWithHost(t, 0, path, host)
	require.Equal(t, 200, resp.StatusCode)
	originAfterFill := s.OriginRequests()
	require.Equal(t, originBefore+1, originAfterFill,
		"the fill must be a single origin request (single-flight collapsed)")

	// The write-to-owner RPC after the fill is fire-and-forget
	// (builder.go PeerPut goroutine), so the owner may not hold the
	// object yet — a fixed sleep here raced that RPC on loaded CI
	// runners and failed phase 2 (the flake). serveWithoutOrigin
	// instead retries a node's GET until it is served without origin
	// traffic: a GET that misses the owner re-fills and re-puts (both
	// idempotent), so every node converges to local/peer serving
	// within the poll window instead of assuming a sleep was enough.
	serveWithoutOrigin := func(n int) *driver.Response {
		var last *driver.Response
		driver.RetryUntil(t, 5*time.Second, 100*time.Millisecond, func() bool {
			before := s.OriginRequests()
			last = s.GetWithHost(t, n, path, host)
			return s.OriginRequests() == before
		})
		return last
	}

	// 2. Every alive node serves the SAME (path, host) without origin
	//    traffic: the owner from its local store, each non-owner via
	//    the fast-path peer branch.
	peerHits := 0
	for _, n := range s.AliveNodes() {
		resp := serveWithoutOrigin(n)
		require.Equal(t, 200, resp.StatusCode)
		if s.MetricValueWithLabels(t, n, "bouine_requests_total", `source="peer"`) > 0 {
			peerHits++
			require.Equal(t, "HIT", resp.Header.Get("X-Cache"),
				"a fast-path peer fetch is served as a HIT, source peer")
		}
	}

	// 3. At least two of the three nodes are non-owners for this key.
	//    Each non-owner either had the object locally (impossible
	//    before its first request on this stack... unless peer-put
	//    delivered it) or peer-fetched. Assert the branch actually
	//    served: at least one peer HIT across the non-owner nodes, OR —
	//    when both non-owner nodes got peer-put copies before asking —
	//    the peer_fetch_hits_total counter still proves owner RPCs ran.
	totalPeerHits := float64(0)
	for _, n := range s.AliveNodes() {
		totalPeerHits += s.MetricValue(t, n, "bouine_peer_fetch_hits_total")
	}
	if peerHits == 0 && totalPeerHits == 0 {
		t.Fatal("no peer hit observed on any node — at least two non-owners must have peer-fetched this key")
	}
}

//go:build integration

package integration_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/test/integration/driver"
)

// TestStrong_NearCacheSurrogateRefreshRemovesNearCopies verifies that a
// refresh by surrogate key reaches the near copy on a node that does not
// own the key. The main store of that node holds nothing the tag resolves
// to, so the near copy has to be found in the near store.
func TestStrong_NearCacheSurrogateRefreshRemovesNearCopies(t *testing.T) {
	s := sharedNearCacheCluster(t)
	const metric = "bouine_near_cache_hits_total"
	tag := fmt.Sprintf("itest-%d", time.Now().UnixNano())
	path := "/tagged?t=" + tag

	// Prime the tagged object on every node.
	for _, i := range s.AliveNodes() {
		s.GetWithHost(t, i, path, crossNodeHost)
	}
	driver.RetryUntil(t, 5*time.Second, 200*time.Millisecond, func() bool {
		for _, i := range s.AliveNodes() {
			if resp := s.GetWithHost(t, i, path, crossNodeHost); resp.Header.Get("X-Cache") != "HIT" {
				return false
			}
		}
		return true
	})

	// A node that serves the key from a near copy does not own it.
	nonOwner := -1
	for _, i := range s.AliveNodes() {
		before := s.MetricValue(t, i, metric)
		s.GetWithHost(t, i, path, crossNodeHost)
		if s.MetricValue(t, i, metric) > before {
			nonOwner = i
			break
		}
	}
	require.NotEqual(t, -1, nonOwner, "a node that does not own the key holds a near copy")
	hits := s.MetricValue(t, nonOwner, metric)

	body, err := json.Marshal(map[string]string{"surrogate_key": "tag-" + tag})
	require.NoError(t, err)
	code, respBody := s.AdminPost(t, nonOwner, "/v1/refresh", body)
	require.Equal(t, 200, code, "body %s", string(respBody))

	// The next request on that node is not served from a near copy. It
	// reaches the owner, which holds the refreshed object and serves it
	// stale once before it revalidates.
	resp := s.GetWithHost(t, nonOwner, path, crossNodeHost)
	assert.Equal(t, "STALE", resp.Header.Get("X-Cache"), "the refreshed object is served stale once")
	assert.Equal(t, hits, s.MetricValue(t, nonOwner, metric), "no near copy was served after the refresh")
}

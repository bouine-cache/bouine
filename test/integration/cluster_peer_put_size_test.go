//go:build integration

package integration_test

import (
	"testing"
	"time"

	"github.com/bouine-cache/bouine/test/integration/driver"
	"github.com/stretchr/testify/require"
)

// TestStrong_WriteToOwnerDeliversLargeObject: before the admin
// body-cap exemption, the write-to-owner RPC 413'd above 1 MiB, so the
// owner never held large objects and every owner-side GET re-fetched
// from origin. A 2 MiB object must now converge: every node serves it
// without further origin traffic.
func TestStrong_WriteToOwnerDeliversLargeObject(t *testing.T) {
	s := sharedFastPeerCluster(t)

	path := "/payload?k=peer-put-size&kb=2048"
	host := driver.CrossNodeHost

	resp := s.GetWithHost(t, 0, path, host)
	require.Equal(t, 200, resp.StatusCode)
	require.Len(t, resp.Body, 2<<20, "the origin must serve a 2 MiB body")

	// The put is fire-and-forget; a GET that lands early re-fills and
	// re-puts (idempotent). Pre-fix the owner never converged and this
	// poll expired.
	for _, n := range s.AliveNodes() {
		var last *driver.Response
		driver.RetryUntil(t, 10*time.Second, 100*time.Millisecond, func() bool {
			before := s.OriginRequests()
			last = s.GetWithHost(t, n, path, host)
			return s.OriginRequests() == before
		})
		require.Equal(t, 200, last.StatusCode)
		require.Len(t, last.Body, 2<<20,
			"every node must serve the full 2 MiB body without origin traffic")
	}
}

package version

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/clitest"
	"github.com/bouine-cache/bouine/internal/testutil/testfile"
)

// run executes args against a root carrying the command and the global flags.
func run(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	return clitest.Run(t, clitest.NewRoot(New()), args...)
}

// versionStub serves /version and, when withPeers, /v1/cluster/peers.
func versionStub(t *testing.T, withPeers bool) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /version", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"version":"0.9.0-test","commit":"abc123","date":"2026-12-01","node":"bouine-0"}`))
	})
	if withPeers {
		mux.HandleFunc("GET /v1/cluster/peers", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`[{"name":"bouine-0","version":"0.9.0-test"},{"name":"bouine-1","version":"0.9.0-rc2"}]`))
		})
	}
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return strings.TrimPrefix(ts.URL, "http://")
}

func versionRemotes(t *testing.T, server string) string {
	t.Helper()
	return testfile.Write(t, "remotes.yaml", "remotes:\n  - name: t\n    server: "+server+"\n    allow-insecure: true\n")
}

// TestVersionCmd_PeersUnavailableIsNotFatal pins the round-2 review
// finding: a daemon without /v1/cluster/peers (standalone 503, boot-phase
// minimal admin 404) must not fail `bouine version` — the daemon line
// is already printed and the peers gap is reported inline.
func TestVersionCmd_PeersUnavailableIsNotFatal(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	server := versionStub(t, false)
	stdout, _, err := run(t, "version", "--remotes-file", versionRemotes(t, server), "--remote", "t")
	require.NoError(t, err)
	assert.Contains(t, stdout, "daemon t: 0.9.0-test")
	assert.Contains(t, stdout, "node bouine-0")
	assert.Contains(t, stdout, "peers: unavailable")
}

// TestVersionCmd_PeerVersionsAndMismatchWarning exercises the RunE path
// end to end: per-peer versions are listed and a mismatch warns.
func TestVersionCmd_PeerVersionsAndMismatchWarning(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	server := versionStub(t, true)
	stdout, _, err := run(t, "version", "--remotes-file", versionRemotes(t, server), "--remote", "t")
	require.NoError(t, err)
	assert.Contains(t, stdout, "peer bouine-0: 0.9.0-test")
	assert.Contains(t, stdout, "peer bouine-1: 0.9.0-rc2  MISMATCH")
	assert.Contains(t, stdout, "warning: peer daemon versions differ")
}

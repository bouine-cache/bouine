package version

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/internal/testutil/clitest"
	"github.com/bouine-cache/bouine/internal/testutil/testfile"
	"github.com/bouine-cache/bouine/pkg/api"
)

// run executes args against a root carrying the command and the global flags, with the
// connection and format variables of the caller's environment cleared.
func run(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	for _, name := range []string{"BOUINE_SERVER", "BOUINE_TOKEN", "BOUINE_FORMAT"} {
		t.Setenv(name, "")
	}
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

// versionJSON is the shape of `bouine version --format json`, written out here so the test
// checks the keys the command promises and not the ones its own types happen to carry.
type versionJSON struct {
	CLI     api.VersionInfo `json:"cli"`
	Daemons []struct {
		Remote  string `json:"remote"`
		Version string `json:"version"`
		Commit  string `json:"commit"`
		Date    string `json:"date"`
		Node    string `json:"node"`
		Peers   []struct {
			Name     string `json:"name"`
			Version  string `json:"version"`
			Mismatch bool   `json:"mismatch"`
		} `json:"peers"`
		PeersError string `json:"peers_error"`
	} `json:"daemons"`
}

func TestVersionCmd_JSONWithoutRemote(t *testing.T) {
	t.Setenv("BOUINE_REMOTES_FILE", filepath.Join(t.TempDir(), "none.yaml"))

	stdout, _, err := run(t, "version", "--format", "json")

	require.NoError(t, err)
	var report versionJSON
	require.NoError(t, json.Unmarshal([]byte(stdout), &report), "stdout is one JSON document: %s", stdout)
	assert.Equal(t, api.VersionInfo{
		Version: buildinfo.Version, Commit: buildinfo.Commit, Date: buildinfo.Date,
	}, report.CLI)
	assert.Empty(t, report.Daemons)
	assert.Contains(t, stdout, `"daemons": []`, "an empty list, not null")
}

func TestVersionCmd_JSONListsDaemonAndPeers(t *testing.T) {
	server := versionStub(t, true)

	stdout, _, err := run(t, "version", "--remotes-file", versionRemotes(t, server), "--remote", "t", "--format", "json")

	require.NoError(t, err)
	var report versionJSON
	require.NoError(t, json.Unmarshal([]byte(stdout), &report), "stdout is one JSON document: %s", stdout)
	require.Len(t, report.Daemons, 1)
	daemon := report.Daemons[0]
	assert.Equal(t, "t", daemon.Remote)
	assert.Equal(t, "0.9.0-test", daemon.Version)
	assert.Equal(t, "abc123", daemon.Commit)
	assert.Equal(t, "2026-12-01", daemon.Date)
	assert.Equal(t, "bouine-0", daemon.Node)
	assert.Empty(t, daemon.PeersError)
	assert.Equal(t, []struct {
		Name     string `json:"name"`
		Version  string `json:"version"`
		Mismatch bool   `json:"mismatch"`
	}{
		{Name: "bouine-0", Version: "0.9.0-test"},
		{Name: "bouine-1", Version: "0.9.0-rc2", Mismatch: true},
	}, daemon.Peers)
}

func TestVersionCmd_JSONReportsMissingPeers(t *testing.T) {
	server := versionStub(t, false)

	stdout, _, err := run(t, "version", "--remotes-file", versionRemotes(t, server), "--remote", "t", "--format", "json")

	require.NoError(t, err)
	var report versionJSON
	require.NoError(t, json.Unmarshal([]byte(stdout), &report))
	require.Len(t, report.Daemons, 1)
	assert.Equal(t, "0.9.0-test", report.Daemons[0].Version, "the daemon line is kept")
	assert.NotEmpty(t, report.Daemons[0].PeersError)
	assert.Empty(t, report.Daemons[0].Peers)
}

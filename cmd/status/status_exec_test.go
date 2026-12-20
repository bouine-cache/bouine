package status

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/clitest"
	"github.com/bouine-cache/bouine/internal/testutil/reportfixture"
	"github.com/bouine-cache/bouine/internal/testutil/testfile"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// run executes args against a root carrying the command and the global flags.
func run(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	return clitest.Run(t, clitest.NewRoot(New()), args...)
}

// statusStub serves the fixture at /v1/status. The default (no node
// param, issue #971) is the cluster view, so the stub marks the peer
// stale unless node=1 asks for the node-local report.
func statusStub(t *testing.T) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		report := reportfixture.Report()
		if q := r.URL.Query().Get("node"); q != "1" && q != "true" {
			report.Cluster.Peers[0].Stale = true
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(report)
	}))
	t.Cleanup(ts.Close)
	return strings.TrimPrefix(ts.URL, "http://")
}

func TestStatusTextOutput(t *testing.T) {
	server := statusStub(t)
	stdout, _, err := run(t, "status", "--server", server)
	require.NoError(t, err)
	for _, want := range []string{
		"bouine-0",
		"cache\n    hit ratio 80.0%",
		"origins",
		"10.0.0.1:80",
		"SICK",
		"passive errors 3",
		"probe streak 3",
		"last change 1d ago",
		"cluster\n    peer-fetch",
		"insights",
		"Hit rate is low",
		"stale",
	} {
		assert.Contains(t, stdout, want)
	}
	assert.Contains(t, stdout, "100 req", "the default cluster view renders per-peer request counters")
	assert.NotContains(t, stdout, "hop-limit", "dropped from the plain cluster line")
	assert.NotContains(t, stdout, "pe:", "counter labels must be human-readable")
}

func TestStatusJSONOutput(t *testing.T) {
	server := statusStub(t)
	stdout, _, err := run(t, "status", "--server", server, "--format", "json")
	require.NoError(t, err)
	var got bouineapi.StatusReport
	require.NoError(t, json.Unmarshal([]byte(stdout), &got))
	require.Equal(t, "bouine-0", got.Node.Name)
	require.InDelta(t, 0.8, got.Cache.HitRatio, 0.0001)
	require.Len(t, got.Origins, 1)
	require.Len(t, got.Insights, 1)
}

func TestStatusNodeFlag(t *testing.T) {
	server := statusStub(t)
	stdout, _, err := run(t, "status", "--server", server, "--node")
	require.NoError(t, err)
	assert.NotContains(t, stdout, "stale", "node-local mode carries no stale peer flag (issue #971)")
}

// TestStatusClusterFlagDeprecatedNoop pins the migration shim: the
// released `--cluster` flag (#813) still parses as a deprecated no-op
// and yields the default cluster view, instead of breaking scripts
// with "unknown flag" (issue #971).
func TestStatusClusterFlagDeprecatedNoop(t *testing.T) {
	server := statusStub(t)
	stdout, _, err := run(t, "status", "--server", server, "--cluster")
	require.NoError(t, err, "the deprecated --cluster flag must not error")
	assert.Contains(t, stdout, "stale", "--cluster yields the default cluster view")

	// The flag is registered and marked deprecated (pflag prints the
	// warning to the process stderr, outside the captured buffer).
	c := New()
	f := c.Flags().Lookup("cluster")
	require.NotNil(t, f, "--cluster must stay registered")
	assert.NotEmpty(t, f.Deprecated, "--cluster must be marked deprecated")
}

// TestStatusWatchAbortsInFlightFetchOnCancel pins the Ctrl-C contract:
// a cancelled context aborts the in-flight fetch instead of hanging
// until --interval elapses. Synchronization is channel-based; no
// sleeps.
func TestStatusWatchAbortsInFlightFetchOnCancel(t *testing.T) {
	received := make(chan struct{})
	block := make(chan struct{})
	var once sync.Once
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		once.Do(func() { close(received) })
		<-block
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(func() { close(block); ts.Close() })
	server := strings.TrimPrefix(ts.URL, "http://")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	root := clitest.NewRoot(New())
	var stdout strings.Builder
	root.SetOut(&stdout)
	root.SetErr(&stdout)
	root.SetContext(ctx)
	root.SetArgs([]string{"status", "--server", server, "--watch", "--interval", "10ms"})
	done := make(chan error, 1)
	go func() { done <- root.Execute() }()

	<-received // fetch is in flight
	cancel()   // SIGINT equivalent
	select {
	case err := <-done:
		require.Error(t, err, "the aborted fetch surfaces as an error, promptly")
	case <-time.After(5 * time.Second):
		t.Fatal("watch loop did not return after context cancellation")
	}
	assert.Equal(t, 0, strings.Count(stdout.String(), "hit ratio"), "no partial frame")
}

func TestStatusWatchIntervalValidation(t *testing.T) {
	server := statusStub(t)
	_, _, err := run(t, "status", "--server", server, "--watch", "--interval", "0s")
	require.Error(t, err, "zero interval must be rejected")
}

// remoteFile returns a remotes file whose current-remote is a closed port and whose remote
// "demo" is server, so a command reaches server only if it honors --remote.
func remoteFile(t *testing.T, server string) string {
	t.Helper()
	return testfile.Write(t, "remotes.yaml", "current-remote: closed\nremotes:\n  - name: closed\n    server: 127.0.0.1:9\n  - name: demo\n    server: "+server+"\n")
}

// TestStatusRemoteFlagSelectsServer pins that --remote picks the server of a command that reports
// on one server.
func TestStatusRemoteFlagSelectsServer(t *testing.T) {
	t.Setenv("BOUINE_SERVER", "")
	remotes := remoteFile(t, statusStub(t))

	stdout, _, err := run(t, "status", "--remote", "demo", "--remotes-file", remotes)

	require.NoError(t, err)
	assert.Contains(t, stdout, "node")
	_, _, err = run(t, "status", "--remotes-file", remotes)
	require.Error(t, err, "without --remote the command reaches the current remote, which is closed")
}

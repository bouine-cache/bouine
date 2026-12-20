package cluster

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/testutil/clitest"
	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/internal/testutil/testfile"
)

// peersStub serves /v1/cluster/peers with one peer.
func peersStub(t *testing.T) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"joined_at":"2026-10-23T09:00:00Z","name":"bouine-0",` +
			`"addr":"10.0.0.1:9010","admin_addr":"10.0.0.1:9000","data_addr":"10.0.0.1:8080",` +
			`"version":"0.5.30"}]`))
	}))
	t.Cleanup(ts.Close)
	return strings.TrimPrefix(ts.URL, "http://")
}

func TestNewClusterCmd(t *testing.T) {
	t.Parallel()
	c := New()
	require.NotNil(t, c)
	assert.Equal(t, "cluster", c.Use)
}

func TestClusterPeersCmd_Exec(t *testing.T) {
	t.Parallel()
	originSrv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		assert.Equal(t, "/v1/cluster/peers", string(ctx.Path()))
		ctx.Response.Header.Set("Content-Type", "application/json")
		_, _ = ctx.Write([]byte(`[{"name":"node1","addr":"10.0.0.1:7946"}]`))
	})
	defer originSrv.Close()

	addr := originSrv.Addr
	root := clitest.NewRoot(New())
	root.SetArgs([]string{"cluster", "peers", "--server", addr})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.Contains(t, stdout.String(), "node1")
}

func TestClusterPeersCmd_ServerError(t *testing.T) {
	t.Parallel()
	originSrv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusInternalServerError)
	})
	defer originSrv.Close()

	addr := originSrv.Addr
	root := clitest.NewRoot(New())
	root.SetArgs([]string{"cluster", "peers", "--server", addr})
	err := root.Execute()
	require.Error(t, err)
}

func TestClusterPeersOutput(t *testing.T) {
	server := peersStub(t)
	stdout, _, err := run(t, "cluster", "peers", "--server", server)
	require.NoError(t, err)
	assert.Contains(t, stdout, "bouine-0")
	assert.Contains(t, stdout, "10.0.0.1:9010")
	assert.Contains(t, stdout, "0.5.30")

	stdout, _, err = run(t, "cluster", "peers", "--server", server, "--format", "json")
	require.NoError(t, err)
	var peers []map[string]any
	require.NoError(t, json.Unmarshal([]byte(stdout), &peers))
	require.Len(t, peers, 1)
	assert.Equal(t, "bouine-0", peers[0]["name"])
	assert.Equal(t, "10.0.0.1:9010", peers[0]["addr"])
}

// run executes args against a root carrying the command and the global flags.
func run(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	return clitest.Run(t, clitest.NewRoot(New()), args...)
}

// remoteFile returns a remotes file whose current-remote is a closed port and whose remote
// "demo" is server, so a command reaches server only if it honors --remote.
func remoteFile(t *testing.T, server string) string {
	t.Helper()
	return testfile.Write(t, "remotes.yaml", "current-remote: closed\nremotes:\n  - name: closed\n    server: 127.0.0.1:9\n  - name: demo\n    server: "+server+"\n")
}

// TestClusterPeersRemoteFlagSelectsServer pins that --remote picks the server the peers command
// asks.
func TestClusterPeersRemoteFlagSelectsServer(t *testing.T) {
	t.Setenv("BOUINE_SERVER", "")
	remotes := remoteFile(t, peersStub(t))

	stdout, _, err := run(t, "cluster", "peers", "--remote", "demo", "--remotes-file", remotes)

	require.NoError(t, err)
	assert.Contains(t, stdout, "bouine-0")
	_, _, err = run(t, "cluster", "peers", "--remotes-file", remotes)
	require.Error(t, err, "without --remote the command reaches the current remote, which is closed")
}

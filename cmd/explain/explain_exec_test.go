package explain

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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

// explainStub serves the hit fixture at /v1/explain.
func explainStub(t *testing.T) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/explain", r.URL.Path)
		require.Equal(t, "https://shop.example.com/x?b=1&a=2", r.URL.Query().Get("url"),
			"the URL travels percent-encoded in the query")
		doc := reportfixture.Docs()["hit"]
		doc.URL = "https://shop.example.com/x?b=1&a=2"
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(doc)
	}))
	t.Cleanup(ts.Close)
	return strings.TrimPrefix(ts.URL, "http://")
}

func TestExplainCmd_TextOutput(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	server := explainStub(t)
	stdout, _, err := run(t, "explain", "--server", server, "https://shop.example.com/x?b=1&a=2")
	require.NoError(t, err)
	assert.Contains(t, stdout, "HIT · fresh")
	assert.Contains(t, stdout, "  key         9f3ab41c77e2d5a8")
	assert.NotContains(t, stdout, "\x1b", "piped output never carries escape codes")
}

func TestExplainCmd_JSONOutput(t *testing.T) {
	t.Parallel()
	server := explainStub(t)
	stdout, _, err := run(t, "explain", "--server", server, "--format", "json", "https://shop.example.com/x?b=1&a=2")
	require.NoError(t, err)
	var doc bouineapi.ExplainResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &doc))
	assert.Equal(t, "hit", doc.Verdict)
	assert.Equal(t, "fresh", doc.TTL.Verdict)
}

func TestExplainCmd_RequiresExactlyOneURL(t *testing.T) {
	t.Parallel()
	_, _, err := run(t, "explain")
	assert.Error(t, err)
	_, _, err = run(t, "explain", "a", "b")
	assert.Error(t, err)
}

// remoteFile returns a remotes file whose current-remote is a closed port and whose remote
// "demo" is server, so a command reaches server only if it honors --remote.
func remoteFile(t *testing.T, server string) string {
	t.Helper()
	return testfile.Write(t, "remotes.yaml", "current-remote: closed\nremotes:\n  - name: closed\n    server: 127.0.0.1:9\n  - name: demo\n    server: "+server+"\n")
}

// TestExplainRemoteFlagSelectsServer pins that --remote picks the server the explain command
// asks.
func TestExplainRemoteFlagSelectsServer(t *testing.T) {
	t.Setenv("BOUINE_SERVER", "")
	remotes := remoteFile(t, explainStub(t))

	stdout, _, err := run(t, "explain", "https://shop.example.com/x?b=1&a=2", "--remote", "demo",
		"--remotes-file", remotes)

	require.NoError(t, err)
	assert.NotEmpty(t, stdout)
	_, _, err = run(t, "explain", "https://shop.example.com/x?b=1&a=2", "--remotes-file", remotes)
	require.Error(t, err, "without --remote the command reaches the current remote, which is closed")
}

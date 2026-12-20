package remote

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cli"
	"github.com/bouine-cache/bouine/internal/testutil/clitest"
	"github.com/bouine-cache/bouine/internal/testutil/testfile"
)

func TestRemoteCmd_ListUseDelete(t *testing.T) {
	rf := testfile.Write(t, "remotes.yaml", `# my remotes
current-remote: ""
remotes:
  - {name: edge, server: edge:9000, labels: {tier: edge}}
  - {name: shield, server: shield:9000}
`)
	t.Setenv("BOUINE_REMOTES_FILE", rf)

	out, _, err := run(t, "remote")
	require.NoError(t, err)
	assert.Contains(t, out, "edge")
	assert.Contains(t, out, "shield")

	_, _, err = run(t, "remote", "use", "edge")
	require.NoError(t, err)
	data, _ := os.ReadFile(rf)
	assert.Contains(t, string(data), `current-remote: "edge"`)
	assert.Contains(t, string(data), "# my remotes", "comments must survive the rewrite")

	_, _, err = run(t, "remote", "delete", "edge")
	require.NoError(t, err)
	rf2, err := cli.LoadRemotesFile(rf)
	require.NoError(t, err)
	assert.Empty(t, rf2.CurrentRemote)
	require.Len(t, rf2.Remotes, 1)
	assert.Equal(t, "shield", rf2.Remotes[0].Name)
}

// run executes args against a root carrying the command and the global flags.
func run(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	return clitest.Run(t, clitest.NewRoot(New()), args...)
}

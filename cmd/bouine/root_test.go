package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/clitest"
)

func TestVersionCmdRuns(t *testing.T) {
	t.Setenv("BOUINE_REMOTES_FILE", t.TempDir()+"/nonexistent.yaml")
	t.Setenv("BOUINE_FORMAT", "")
	root := Root()
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stdout)
	root.SetArgs([]string{"version"})
	err := root.Execute()
	require.NoError(t, err, "execute")
	out := stdout.String()
	require.True(t, strings.HasPrefix(out, "bouine CLI "))
}

// topLevelCommands lists every command Root registers, so dropping one from the tree fails a
// test instead of removing it from the binary unnoticed.
var topLevelCommands = []string{
	"ban", "cluster", "completion", "config", "explain", "init", "keys",
	"purge", "refresh", "remote", "serve", "status", "version",
}

func TestRootHasExpectedCommands(t *testing.T) {
	t.Parallel()
	got := make([]string, 0, len(topLevelCommands))
	for _, c := range Root().Commands() {
		got = append(got, c.Name())
	}
	assert.ElementsMatch(t, topLevelCommands, got)
}

// TestRootRunsEveryCommand runs each top-level command through the real tree: a command wired
// into Root parses its flags and prints its help.
func TestRootRunsEveryCommand(t *testing.T) {
	for _, name := range topLevelCommands {
		t.Run(name, func(t *testing.T) {
			stdout, _, err := run(t, name, "--help")

			require.NoError(t, err)
			assert.Contains(t, stdout, "Usage:")
		})
	}
}

func TestInitRegisteredWithAlias(t *testing.T) {
	root := Root()
	c, _, err := root.Find([]string{"onboard"})
	require.NoError(t, err)
	assert.Equal(t, "init", c.Name())
}

func TestRootRejectsInvalidFormatEarly(t *testing.T) {
	t.Setenv("BOUINE_TOKEN", "irrelevant")
	_, _, err := run(t, "version", "--format", "xml")
	require.Error(t, err, "invalid format must fail even for offline commands")
	assert.Contains(t, err.Error(), "invalid --format")
}

// run executes args against the real tree with captured output.
func run(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	return clitest.Run(t, Root(), args...)
}

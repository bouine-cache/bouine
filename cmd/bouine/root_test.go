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

func TestRootHasExpectedCommands(t *testing.T) {
	t.Parallel()
	want := map[string]bool{
		"version": false,
		"serve":   false,
	}
	for _, c := range Root().Commands() {
		if _, ok := want[c.Name()]; ok {
			want[c.Name()] = true
		}
	}
	for name, found := range want {
		assert.Truef(t, found, "missing subcommand: %s", name)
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

package main

import (
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cli"
) // unknownCommandErr reproduces the exact error Cobra returns for a
// mistyped subcommand, suggestions included.
func unknownCommandErr(t *testing.T, name string) error {
	t.Helper()
	root := Root()
	root.SetArgs([]string{name})
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	err := root.Execute()
	require.Error(t, err, "expected unknown-command error for %q", name)
	return err
}

func TestFatalTTYWritesStyledUsageBlock(t *testing.T) {
	orig := cli.IsFatalTTY
	cli.IsFatalTTY = func(uintptr) bool { return true }
	t.Cleanup(func() { cli.IsFatalTTY = orig })

	root := Root()
	err := unknownCommandErr(t, "remotes")

	r, wpipe, perr := os.Pipe()
	require.NoError(t, perr)
	code := cli.Fatal(root, wpipe, err)
	require.NoError(t, wpipe.Close())
	out, rerr := io.ReadAll(r)
	require.NoError(t, rerr)
	require.NoError(t, r.Close())

	require.NotContains(t, string(out), `"msg":`, "TTY output must not be JSON")

	lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	require.NotEmpty(t, lines)
	assert.Contains(t, lines[0], cli.FatalMark)
	assert.Contains(t, lines[0], `unknown command "remotes" for "bouine"`)

	joined := string(out)
	assert.Contains(t, joined, "Did you mean this?")
	assert.Contains(t, joined, "    remote", "tab-indented suggestion must be realigned to spaces")
	assert.Contains(t, joined, "Run 'bouine --help' for usage.", "usage errors get the hint")
	assert.Equal(t, cli.ExitUsage, code)
}

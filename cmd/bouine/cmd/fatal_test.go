package cmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unknownCommandErr reproduces the exact error Cobra returns for a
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

func TestFatalNonTTYEmitsJSONLine(t *testing.T) {
	err := unknownCommandErr(t, "remotes")

	var buf bytes.Buffer
	code := Fatal(Root(), &buf, err)

	out := buf.String()
	require.True(t, strings.HasSuffix(out, "\n"), "JSON line must be newline-terminated")
	assert.Equal(t, 1, strings.Count(out, "\n"), "stderr must carry exactly one JSON line")

	var entry map[string]string
	require.NoError(t, json.Unmarshal([]byte(out), &entry), "output must be a single JSON object")
	assert.Equal(t, "ERROR", entry["level"])
	assert.Equal(t, "fatal error", entry["msg"])
	assert.Equal(t, err.Error(), entry["error"])
	_, perr := time.Parse(time.RFC3339Nano, entry["time"])
	assert.NoError(t, perr, "time must be RFC3339Nano")

	assert.Equal(t, ExitUsage, code)
}

func TestFatalNonTTYKeepsExitCode(t *testing.T) {
	cases := []struct {
		name string
		err  error
		code int
	}{
		{"usage", fmt.Errorf(`unknown command "remotes" for "bouine"`), ExitUsage},
		{"partial", exitWith(ExitPartial, errors.New("config written but verification failed")), ExitPartial},
		{"cancelled", exitWith(ExitCancelled, errAbortInit), ExitCancelled},
		{"generic", errors.New("dial tcp 127.0.0.1:9000: connection refused"), ExitError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			got := Fatal(Root(), &buf, tc.err)
			assert.Equal(t, tc.code, got)
		})
	}
}

func TestFatalTTYWritesStyledUsageBlock(t *testing.T) {
	orig := fatalIsTTY
	fatalIsTTY = func(uintptr) bool { return true }
	t.Cleanup(func() { fatalIsTTY = orig })

	root := Root()
	err := unknownCommandErr(t, "remotes")

	r, wpipe, perr := os.Pipe()
	require.NoError(t, perr)
	code := Fatal(root, wpipe, err)
	require.NoError(t, wpipe.Close())
	out, rerr := io.ReadAll(r)
	require.NoError(t, rerr)
	require.NoError(t, r.Close())

	require.NotContains(t, string(out), `"msg":`, "TTY output must not be JSON")

	lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	require.NotEmpty(t, lines)
	assert.Contains(t, lines[0], fatalMark)
	assert.Contains(t, lines[0], `unknown command "remotes" for "bouine"`)

	joined := string(out)
	assert.Contains(t, joined, "Did you mean this?")
	assert.Contains(t, joined, "    remote", "tab-indented suggestion must be realigned to spaces")
	assert.Contains(t, joined, "Run 'bouine --help' for usage.", "usage errors get the hint")
	assert.Equal(t, ExitUsage, code)
}

func TestFatalTTYNonUsageErrorHasNoHint(t *testing.T) {
	orig := fatalIsTTY
	fatalIsTTY = func(uintptr) bool { return true }
	t.Cleanup(func() { fatalIsTTY = orig })

	r, wpipe, perr := os.Pipe()
	require.NoError(t, perr)
	code := Fatal(Root(), wpipe, errors.New("dial tcp 127.0.0.1:9000: connection refused"))
	require.NoError(t, wpipe.Close())
	out, rerr := io.ReadAll(r)
	require.NoError(t, rerr)
	require.NoError(t, r.Close())

	assert.Contains(t, string(out), "dial tcp 127.0.0.1:9000: connection refused")
	assert.NotContains(t, string(out), "--help", "non-usage errors must not suggest --help")
	assert.Equal(t, ExitError, code)
}

func TestWriteFatalTTYSingleLineError(t *testing.T) {
	var buf bytes.Buffer
	writeFatalTTY(Root(), &buf, errors.New("boom"))
	out := buf.String()
	assert.Equal(t, "✖ boom\n", out)
}

func TestWriteFatalTTYEmptyError(t *testing.T) {
	var buf bytes.Buffer
	writeFatalTTY(Root(), &buf, errors.New(""))
	assert.Equal(t, "✖ unknown error\n", buf.String())
}

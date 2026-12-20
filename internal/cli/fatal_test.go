package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fatalPipe returns the write end of a pipe (an *os.File) and a drain func that
// closes it and returns everything written; drain must be called exactly once.
func fatalPipe(t *testing.T) (*os.File, func() string) {
	t.Helper()
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	drain := func() string {
		require.NoError(t, writer.Close())
		written, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.NoError(t, reader.Close())
		return string(written)
	}
	return writer, drain
}

// rawError is an error whose message keeps the trailing whitespace the renderer trims.
type rawError string

func (e rawError) Error() string { return string(e) }

func TestFatalNonTerminalWritesOneJSONLine(t *testing.T) {
	var out bytes.Buffer
	cause := errors.New("dial tcp 127.0.0.1:9000: connection refused")

	code := Fatal(&cobra.Command{Use: "bouine"}, &out, cause)

	assert.Equal(t, ExitError, code)
	assert.Equal(t, 1, strings.Count(out.String(), "\n"), "stderr must carry exactly one JSON line")
	var entry map[string]string
	require.NoError(t, json.Unmarshal(out.Bytes(), &entry))
	assert.Equal(t, "ERROR", entry["level"])
	assert.Equal(t, "fatal error", entry["msg"])
	assert.Equal(t, cause.Error(), entry["error"])
	_, err := time.Parse(time.RFC3339Nano, entry["time"])
	assert.NoError(t, err, "time must be RFC3339Nano")
}

func TestFatalTerminalWritesStyledBlock(t *testing.T) {
	original := IsFatalTTY
	IsFatalTTY = func(uintptr) bool { return true }
	t.Cleanup(func() { IsFatalTTY = original })

	writer, drain := fatalPipe(t)
	cause := ExitWith(ExitUsage, errors.New("boom\n\tdetail line"))

	code := Fatal(&cobra.Command{Use: "bouine"}, writer, cause)

	assert.Equal(t, ExitUsage, code)
	assert.Equal(t, FatalMark+" boom\n\ndetail line\n\nRun 'bouine --help' for usage.\n", drain())
}

func TestIsFatalTTY(t *testing.T) {
	writer, drain := fatalPipe(t)
	defer drain()
	assert.False(t, isFatalTTY(writer), "the default probe sees a pipe as a non-terminal")

	original := IsFatalTTY
	IsFatalTTY = func(uintptr) bool { return true }
	t.Cleanup(func() { IsFatalTTY = original })

	assert.True(t, isFatalTTY(writer))
	assert.False(t, isFatalTTY(&bytes.Buffer{}), "only an *os.File can be a terminal")
}

func TestWriteFatalTTY(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "single line", err: errors.New("boom"), want: "✖ boom\n"},
		{name: "padded headline is trimmed", err: errors.New("  boom  "), want: "✖ boom\n"},
		{name: "empty error", err: errors.New(""), want: "✖ unknown error\n"},
		{name: "whitespace-only error", err: errors.New(" \n\t"), want: "✖ unknown error\n"},
		{name: "detail tabs become spaces", err: errors.New("boom\n\tdetail\n\tmore"),
			want: "✖ boom\n\ndetail\n    more\n"},
		{name: "blank detail is dropped", err: rawError("boom\n   \n"), want: "✖ boom\n"},
		{name: "usage error gets the hint", err: ExitWith(ExitUsage, errors.New("boom")),
			want: "✖ boom\n\nRun 'bouine --help' for usage.\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			WriteFatalTTY(&cobra.Command{Use: "bouine"}, &out, tc.err)
			assert.Equal(t, tc.want, out.String())
		})
	}
}

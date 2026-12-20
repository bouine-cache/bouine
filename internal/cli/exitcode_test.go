package cli

import (
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pflagParseError runs args through a fresh flag set and returns the typed parse error.
func pflagParseError(t *testing.T, args ...string) error {
	t.Helper()
	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.Bool("verbose", false, "")
	flags.String("name", "", "")
	err := flags.Parse(args)
	require.Error(t, err)
	return err
}

func TestExitWith(t *testing.T) {
	assert.NoError(t, ExitWith(ExitPartial, nil))

	cause := errors.New("config written but verification failed")
	err := ExitWith(ExitPartial, cause)

	var typed *exitError
	require.ErrorAs(t, err, &typed)
	assert.Equal(t, ExitPartial, typed.code)
	assert.Equal(t, cause, typed.Unwrap())
	assert.Equal(t, cause.Error(), err.Error())
}

func TestExitCode(t *testing.T) {
	base := errors.New("dial tcp 127.0.0.1:9000: connection refused")
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"nil", nil, ExitOK},
		{"own exit code", ExitWith(ExitTransient, base), ExitTransient},
		{"wrapped exit code", fmt.Errorf("run: %w", ExitWith(ExitCancelled, base)), ExitCancelled},
		{"unknown flag", pflagParseError(t, "--nope"), ExitUsage},
		{"invalid value", pflagParseError(t, "--verbose=maybe"), ExitUsage},
		{"invalid syntax", pflagParseError(t, "---verbose"), ExitUsage},
		{"missing value", pflagParseError(t, "--name"), ExitUsage},
		{"unknown command", fmt.Errorf(`unknown command "remotes" for "bouine"`), ExitUsage},
		{"unknown shorthand flag", fmt.Errorf(`unknown shorthand flag: 'x' in -x`), ExitUsage},
		{"generic failure", fmt.Errorf("purge: %w", base), ExitError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ExitCode(tc.err))
		})
	}
}

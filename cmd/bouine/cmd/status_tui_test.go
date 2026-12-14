package cmd

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/view"
) // TestStatusRouting_TTYOneShotIsStyled pins the TTY routing: with the
// terminal probe overridden, a one-shot prints the styled inline
// frame (bars, sections) and not the plain line format or key footer.
func TestStatusRouting_TTYOneShotIsStyled(t *testing.T) {
	server := statusStub(t)
	orig := view.IsTTY
	view.IsTTY = func(uintptr) bool { return true }
	t.Cleanup(func() { view.IsTTY = orig })

	stdout, _, err := run(t, "status", "--server", server)
	require.NoError(t, err)
	assert.Contains(t, stdout, "CACHE")
	assert.Contains(t, stdout, "█", "tier bars render")
	assert.Contains(t, stdout, "ORIGINS")
	assert.NotContains(t, stdout, "q quit", "no TUI footer in one-shot")
	assert.NotContains(t, stdout, "hit ratio 80.0%", "plain format is for pipes only")
}

type errStub struct{ msg string }

func (e errStub) Error() string { return e.msg }

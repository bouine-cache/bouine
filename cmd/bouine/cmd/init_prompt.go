package cmd

import (
	"errors"

	"golang.org/x/term"
)

// errAbortInit is returned when the user cancels an interactive prompt;
// nothing has been written at that point.
var errAbortInit = errors.New("aborted by user")

// initIsTTY is the terminal probe for init; a var so tests can force
// the non-interactive path without a pty (same pattern as statusIsTTY).
var initIsTTY = func(fd uintptr) bool {
	return term.IsTerminal(int(fd))
}

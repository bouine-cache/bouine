package initcmd

import (
	"errors"

	"golang.org/x/term"
)

// ErrAbortInit is returned when the user cancels an interactive prompt; nothing written.
var ErrAbortInit = errors.New("aborted by user")

// initIsTTY is the terminal probe; a var so tests force non-interactive without a pty.
var initIsTTY = func(fd uintptr) bool {
	return term.IsTerminal(int(fd))
}

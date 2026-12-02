package cmd

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

// fatalIsTTY is the terminal probe for the fatal-error reporter; a var so
// tests can drive the styled path without a pty (same trick as statusIsTTY).
var fatalIsTTY = func(fd uintptr) bool {
	return term.IsTerminal(int(fd))
}

// fatalMark prefixes the headline of the styled error block.
const fatalMark = "✖"

// Fatal reports err on w and returns the process exit code for it
// (issue #967). A terminal gets a styled, human-readable block;
// everything else — pipes, files, log shippers — gets the single
// structured JSON line, so machine pipelines parsing stderr keep
// working unchanged.
func Fatal(root *cobra.Command, w io.Writer, err error) int {
	if isFatalTTY(w) {
		writeFatalTTY(root, w, err)
	} else {
		writeFatalJSON(w, err)
	}
	return ExitCode(err)
}

// isFatalTTY reports whether w is an interactive terminal. Only
// *os.File can be one; every other writer (bytes.Buffer, pipes to
// non-terms, /dev/null) takes the JSON path.
func isFatalTTY(w io.Writer) bool {
	f, ok := w.(*os.File)
	return ok && fatalIsTTY(f.Fd())
}

// writeFatalJSON emits the structured JSON error line so log shippers
// can parse it. Raw fmt.Fprintln would inject a non-JSON line into the
// log stream, breaking structured log pipelines.
func writeFatalJSON(w io.Writer, err error) {
	entry := map[string]any{
		"time":  time.Now().UTC().Format(time.RFC3339Nano),
		"level": "ERROR",
		"msg":   "fatal error",
		"error": err.Error(),
	}
	_ = json.NewEncoder(w).Encode(entry)
}

// writeFatalTTY renders the styled block a human sees on stderr:
//
//	✖ unknown command "remotes" for "bouine"
//
//	Did you mean this?
//	    remote
//
//	Run 'bouine --help' for usage.
//
// The severity is carried by the bold red ✖ mark alone (cargo-style);
// the headline itself is bold in the terminal's default foreground so
// the message stays readable. The headline is the error's first line;
// anything after it (Cobra's "Did you mean this?" block, wrapped
// errors) becomes the detail body, with Cobra's tab-indented
// suggestion lines realigned to spaces so the block renders
// identically regardless of the terminal's tab stop. The usage hint is
// appended only for usage-class errors, mirroring what Cobra prints
// when its own error handling is not silenced.
func writeFatalTTY(root *cobra.Command, w io.Writer, err error) {
	r := lipgloss.NewRenderer(w)
	mark := r.NewStyle().Bold(true).Foreground(lipgloss.Color("196"))
	headline := r.NewStyle().Bold(true)
	hint := r.NewStyle().Faint(true)

	text := strings.TrimSpace(err.Error())
	if text == "" {
		text = "unknown error"
	}
	lines := strings.Split(text, "\n")

	var b strings.Builder
	b.WriteString(mark.Render(fatalMark))
	b.WriteString(" ")
	b.WriteString(headline.Render(lines[0]))
	if len(lines) > 1 {
		detail := strings.TrimSpace(strings.Join(lines[1:], "\n"))
		if detail != "" {
			b.WriteString("\n\n")
			b.WriteString(strings.ReplaceAll(detail, "\t", "    "))
		}
	}
	if ExitCode(err) == ExitUsage {
		b.WriteString("\n\n")
		b.WriteString(hint.Render(fmt.Sprintf("Run '%s --help' for usage.", root.CommandPath())))
	}
	b.WriteString("\n")

	_, _ = io.WriteString(w, b.String())
}

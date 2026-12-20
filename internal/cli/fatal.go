package cli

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

// IsFatalTTY is the terminal probe; a var so tests drive the styled path without a pty.
var IsFatalTTY = func(fd uintptr) bool {
	return term.IsTerminal(int(fd))
}

// FatalMark prefixes the headline of the styled error block.
const FatalMark = "✖"

// Fatal reports err on w and returns the exit code (issue #967). A terminal gets a styled
// block; pipes, files, and log shippers get one structured JSON line on stderr.
func Fatal(root *cobra.Command, w io.Writer, err error) int {
	if isFatalTTY(w) {
		WriteFatalTTY(root, w, err)
	} else {
		writeFatalJSON(w, err)
	}
	return ExitCode(err)
}

// isFatalTTY reports whether w is an interactive terminal; only *os.File can be one.
func isFatalTTY(w io.Writer) bool {
	f, ok := w.(*os.File)
	return ok && IsFatalTTY(f.Fd())
}

// writeFatalJSON emits the structured JSON error line; a raw Fprintln would break structured
// log pipelines with a non-JSON line.
func writeFatalJSON(w io.Writer, err error) {
	entry := map[string]any{
		"time":  time.Now().UTC().Format(time.RFC3339Nano),
		"level": "ERROR",
		"msg":   "fatal error",
		"error": err.Error(),
	}
	_ = json.NewEncoder(w).Encode(entry)
}

// WriteFatalTTY renders the styled block a human sees on stderr: bold red ✖ mark (cargo
// style), bold headline, detail body with tabs realigned, and a usage hint for usage errors.
func WriteFatalTTY(root *cobra.Command, w io.Writer, err error) {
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
	b.WriteString(mark.Render(FatalMark))
	b.WriteString(" ")
	b.WriteString(headline.Render(lines[0]))
	if detail := detailBody(lines[1:]); detail != "" {
		b.WriteString("\n\n")
		b.WriteString(strings.ReplaceAll(detail, "\t", "    "))
	}
	if ExitCode(err) == ExitUsage {
		b.WriteString("\n\n")
		b.WriteString(hint.Render(fmt.Sprintf("Run '%s --help' for usage.", root.CommandPath())))
	}
	b.WriteString("\n")

	_, _ = io.WriteString(w, b.String())
}

// detailBody joins the lines after the headline: blank lines around them are dropped, and the
// first line keeps its indentation, which belongs to the message.
func detailBody(lines []string) string {
	first := 0
	for first < len(lines) && strings.TrimSpace(lines[first]) == "" {
		first++
	}
	return strings.TrimRight(strings.Join(lines[first:], "\n"), " \t\n")
}

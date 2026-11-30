package cmd

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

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

// promptLine prints prompt and reads one line. Empty input returns def.
func promptLine(r *bufio.Reader, out io.Writer, prompt, def string) (string, error) {
	if def != "" {
		_, _ = fmt.Fprintf(out, "%s [%s]: ", prompt, def)
	} else {
		_, _ = fmt.Fprintf(out, "%s: ", prompt)
	}
	line, err := r.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	line = strings.TrimSpace(line)
	if line == "" {
		return def, nil
	}
	return line, nil
}

// promptKubeconfigPath asks permission to read a kubeconfig, offering
// the suggested path editable: empty accepts suggested, "n"/"no"
// declines the scan, anything else is a custom path (issue #967).
func promptKubeconfigPath(r *bufio.Reader, out io.Writer, suggested string) (path string, scan bool, err error) {
	_, _ = fmt.Fprintf(out, "Read a kubeconfig to discover clusters? suggested path: %s\n", suggested)
	for {
		answer, err := promptLine(r, out, "kubeconfig path (empty = suggested, n = skip)", "")
		if err != nil {
			return "", false, err
		}
		switch strings.ToLower(answer) {
		case "n", "no":
			return "", false, nil
		case "":
			return suggested, true, nil
		default:
			if _, statErr := os.Stat(answer); statErr != nil {
				_, _ = fmt.Fprintf(out, "cannot use %q: %v\n", answer, statErr)
				continue
			}
			return answer, true, nil
		}
	}
}

// selectModel is the pure state of a multi-select: items, selection,
// cursor and an optional substring filter. handleKey is separated from
// terminal IO so tests drive it with synthetic keys. All items start
// selected; quick keys: a = all, n = none, i = invert (over the visible
// set), / = filter, space = toggle, enter = confirm, q/esc = abort.
type selectModel struct {
	filter    string
	items     []string
	selected  []bool
	cursor    int
	filtering bool
}

func newSelectModel(items []string) *selectModel {
	m := &selectModel{items: items, selected: make([]bool, len(items))}
	for i := range m.selected {
		m.selected[i] = true
	}
	return m
}

// visible returns the indexes of items matching the filter.
func (m *selectModel) visible() []int {
	var out []int
	for i, it := range m.items {
		if m.filter == "" || strings.Contains(it, m.filter) {
			out = append(out, i)
		}
	}
	return out
}

func (m *selectModel) setVisible(value bool, invert bool) {
	for _, i := range m.visible() {
		if invert {
			m.selected[i] = !m.selected[i]
		} else {
			m.selected[i] = value
		}
	}
	if len(m.visible()) > 0 {
		m.cursor = m.visible()[0]
	}
}

// handleKey applies one key. done means the user confirmed, abort means
// the user cancelled. Arrow keys arrive as 'k'/'j' after the read loop
// translates escape sequences.
func (m *selectModel) handleKey(k rune) (done, abort bool) {
	if m.filtering {
		m.handleFilterKey(k)
		return false, false
	}
	return m.handleNavKey(k)
}

// handleFilterKey edits the substring filter while in filter mode.
func (m *selectModel) handleFilterKey(k rune) {
	switch k {
	case '\r', '\n':
		m.filtering = false
	case 0x1b:
		m.filter = ""
		m.filtering = false
	case 0x7f:
		if len(m.filter) > 0 {
			m.filter = m.filter[:len(m.filter)-1]
		}
	default:
		m.filter += string(k)
	}
	if vis := m.visible(); len(vis) > 0 {
		m.cursor = vis[0]
	}
}

// handleNavKey applies navigation and quick-select keys.
func (m *selectModel) handleNavKey(k rune) (done, abort bool) {
	switch k {
	case '\r', '\n':
		return true, false
	case 'q', 0x1b:
		return false, true
	case 'k':
		m.moveCursor(-1)
	case 'j':
		m.moveCursor(+1)
	case ' ':
		m.selected[m.cursor] = !m.selected[m.cursor]
	case 'a':
		m.setVisible(true, false)
	case 'n':
		m.setVisible(false, false)
	case 'i':
		m.setVisible(false, true)
	case '/':
		m.filtering = true
	}
	return false, false
}

// moveCursor moves the cursor by delta over the visible items.
func (m *selectModel) moveCursor(delta int) {
	vis := m.visible()
	if len(vis) == 0 {
		return
	}
	pos := 0
	for i, v := range vis {
		if v == m.cursor {
			pos = i
			break
		}
	}
	pos += delta
	if pos < 0 {
		pos = 0
	}
	if pos > len(vis)-1 {
		pos = len(vis) - 1
	}
	m.cursor = vis[pos]
}

// selectedIndexes returns the indexes of the selected items.
func (m *selectModel) selectedIndexes() []int {
	var out []int
	for i, s := range m.selected {
		if s {
			out = append(out, i)
		}
	}
	return out
}

// renderSelect draws the model to out, assuming the cursor starts at
// the first line; callers move the cursor up linesDrawn times first.
func renderSelect(out io.Writer, title string, m *selectModel, linesDrawn *int) {
	vis := m.visible()
	_, _ = fmt.Fprintf(out, "\x1b[2K%s\n", title)
	*linesDrawn = 1
	for _, i := range vis {
		mark := "[ ]"
		if m.selected[i] {
			mark = "[x]"
		}
		cursor := "  "
		if i == m.cursor {
			cursor = "> "
		}
		_, _ = fmt.Fprintf(out, "\x1b[2K%s%s%s\n", cursor, mark, m.items[i])
		*linesDrawn++
	}
	if m.filtering {
		_, _ = fmt.Fprintf(out, "\x1b[2Kfilter: %s\n", m.filter)
		*linesDrawn++
	} else {
		_, _ = fmt.Fprintf(out, "\x1b[2K(space toggle, a all, n none, i invert, / filter, enter confirm, q abort)\n")
		*linesDrawn++
	}
}

// multiSelect runs a raw-mode multi-select over items on in (must be a
// terminal). Keys are read through r so no byte is swallowed by a
// buffered reader created for earlier line prompts. It returns the
// selected item indexes, or errAbortInit on cancel. All items are
// preselected (issue #967).
func multiSelect(in *os.File, r *bufio.Reader, out io.Writer, title string, items []string) ([]int, error) {
	old, err := term.MakeRaw(int(in.Fd()))
	if err != nil {
		return nil, fmt.Errorf("raw mode: %w", err)
	}
	defer func() { _ = term.Restore(int(in.Fd()), old) }()

	m := newSelectModel(items)
	lines := 0
	renderSelect(out, title, m, &lines)
	for {
		keys, err := readKeys(r)
		if err != nil {
			return nil, err
		}
		for _, k := range keys {
			done, abort := m.handleKey(k)
			if abort {
				_, _ = fmt.Fprintln(out)
				return nil, errAbortInit
			}
			if done {
				_, _ = fmt.Fprintln(out)
				return m.selectedIndexes(), nil
			}
		}
		// move cursor up and redraw
		_, _ = fmt.Fprintf(out, "\x1b[%dA", lines)
		lines = 0
		renderSelect(out, title, m, &lines)
	}
}

// readKeys reads one key press from r, translating arrow escape
// sequences to 'k' (up) and 'j' (down). Bytes are read one at a time so
// an escape sequence split across reads still parses.
func readKeys(r *bufio.Reader) ([]rune, error) {
	b, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if b != 0x1b {
		return []rune{rune(b)}, nil
	}
	b2, err := r.ReadByte()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return []rune{0x1b}, nil // truncated escape at EOF: deliver the lone ESC
		}
		return nil, err
	}
	if b2 != '[' {
		return []rune{0x1b, rune(b2)}, nil
	}
	b3, err := r.ReadByte()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return []rune{0x1b, '['}, nil
		}
		return nil, err
	}
	switch b3 {
	case 'A':
		return []rune{'k'}, nil
	case 'B':
		return []rune{'j'}, nil
	}
	return []rune{0x1b, '[', rune(b3)}, nil
}

// promptPassword reads a secret without echo.
func promptPassword(in *os.File, out io.Writer, prompt string) (string, error) {
	_, _ = fmt.Fprintf(out, "%s: ", prompt)
	pw, err := term.ReadPassword(int(in.Fd()))
	_, _ = fmt.Fprintln(out)
	if err != nil {
		return "", fmt.Errorf("read secret: %w", err)
	}
	return strings.TrimSpace(string(pw)), nil
}

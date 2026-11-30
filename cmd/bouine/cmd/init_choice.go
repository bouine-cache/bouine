package cmd

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// First-question picker for `bouine init` (issue #967): a yes/no choice
// rendered with bubbletea + lipgloss, with "yes" preselected and a
// third option that opens an editable, pre-filled kubeconfig path.
//
// The model is kept pure (Update handles tea.KeyMsg only) so tests can
// drive it without a pty; runKubeconfigChoice wires it to a Program.

type choiceMode int

const (
	choicePick choiceMode = iota
	choiceEdit
)

// kubeconfigChoiceModel is the tea.Model for the kubeconfig question.
type kubeconfigChoiceModel struct {
	suggested string
	path      string
	buf       []rune // editable path, pre-filled with suggested
	cursor    int    // preselected: 0 = yes
	mode      choiceMode
	bufCursor int

	done  bool
	abort bool
	scan  bool
}

func newKubeconfigChoiceModel(suggested string) *kubeconfigChoiceModel {
	return &kubeconfigChoiceModel{suggested: suggested}
}

// choice labels; the custom-path option is index 2.
func (m *kubeconfigChoiceModel) options() []string {
	return []string{
		"Yes — scan " + m.suggested,
		"No — skip kubeconfig scan",
		"Custom kubeconfig path (edit below)",
	}
}

// Init implements tea.Model.
func (m *kubeconfigChoiceModel) Init() tea.Cmd { return nil }

// Update implements tea.Model. Pure: only reacts to key messages.
func (m *kubeconfigChoiceModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	key, ok := msg.(tea.KeyMsg)
	if !ok {
		return m, nil
	}
	if m.mode == choiceEdit {
		return m, m.updateEdit(key)
	}
	switch key.Type {
	case tea.KeyCtrlC, tea.KeyEsc:
		m.done, m.abort = true, true
	case tea.KeyUp:
		m.move(-1)
	case tea.KeyDown:
		m.move(+1)
	case tea.KeyEnter:
		m.choose()
	case tea.KeyRunes:
		switch string(key.Runes) {
		case "k":
			m.move(-1)
		case "j":
			m.move(+1)
		}
	}
	if m.done {
		return m, tea.Quit
	}
	return m, nil
}

func (m *kubeconfigChoiceModel) move(delta int) {
	n := len(m.options())
	m.cursor = (m.cursor + delta + n) % n
}

// choose confirms the highlighted option; option 2 opens the editor.
func (m *kubeconfigChoiceModel) choose() {
	switch m.cursor {
	case 0:
		m.done, m.scan, m.path = true, true, m.suggested
	case 1:
		m.done, m.scan = true, false
	case 2:
		m.mode = choiceEdit
		m.buf = []rune(m.suggested)
		m.bufCursor = len(m.buf)
	}
}

// updateEdit handles the editable path buffer; it returns tea.Quit when
// the picker is finished (without it the program would never exit on
// esc/ctrl+c/enter).
func (m *kubeconfigChoiceModel) updateEdit(key tea.KeyMsg) tea.Cmd {
	switch key.Type {
	case tea.KeyCtrlC, tea.KeyEsc:
		m.done, m.abort = true, true
	case tea.KeyEnter:
		path := strings.TrimSpace(string(m.buf))
		if path == "" {
			return nil // empty path: stay in edit mode
		}
		m.done, m.scan, m.path = true, true, path
	default:
		m.editBuffer(key)
	}
	if m.done {
		return tea.Quit
	}
	return nil
}

// editBuffer applies cursor movement and text editing to the path buffer.
func (m *kubeconfigChoiceModel) editBuffer(key tea.KeyMsg) {
	switch key.Type {
	case tea.KeyBackspace:
		if m.bufCursor > 0 {
			m.buf = append(m.buf[:m.bufCursor-1], m.buf[m.bufCursor:]...)
			m.bufCursor--
		}
	case tea.KeyDelete:
		if m.bufCursor < len(m.buf) {
			m.buf = append(m.buf[:m.bufCursor], m.buf[m.bufCursor+1:]...)
		}
	case tea.KeyLeft:
		if m.bufCursor > 0 {
			m.bufCursor--
		}
	case tea.KeyRight:
		if m.bufCursor < len(m.buf) {
			m.bufCursor++
		}
	case tea.KeyHome:
		m.bufCursor = 0
	case tea.KeyEnd:
		m.bufCursor = len(m.buf)
	case tea.KeyRunes:
		m.buf = append(m.buf[:m.bufCursor], append(key.Runes, m.buf[m.bufCursor:]...)...)
		m.bufCursor += len(key.Runes)
	}
}

// View implements tea.Model.
func (m *kubeconfigChoiceModel) View() string {
	title := lipgloss.NewStyle().Bold(true).Render("Read a kubeconfig to discover bouine clusters?")
	var sb strings.Builder
	sb.WriteString(title + "\n\n")
	for i, opt := range m.options() {
		cursor := "  "
		style := lipgloss.NewStyle()
		if i == m.cursor && m.mode == choicePick {
			cursor = "> "
			style = style.Reverse(true)
		}
		if i == 2 && m.mode == choiceEdit {
			style = style.Reverse(true)
		}
		sb.WriteString(style.Render(cursor+opt) + "\n")
	}
	if m.mode == choiceEdit {
		line := string(m.buf[:m.bufCursor]) + "█" + string(m.buf[m.bufCursor:])
		sb.WriteString("\npath: " + line + "\n")
		sb.WriteString(lipgloss.NewStyle().Faint(true).Render("enter confirm, esc cancel") + "\n")
	} else {
		sb.WriteString(lipgloss.NewStyle().Faint(true).Render("↑/↓ or j/k to move, enter to select, esc to cancel") + "\n")
	}
	return sb.String()
}

// runKubeconfigChoice runs the picker on in (a terminal) and returns the
// chosen path and whether to scan. errAbortInit on user cancel,
// ctx.Err() on signal cancellation.
func runKubeconfigChoice(ctx context.Context, in *os.File, out io.Writer, suggested string) (string, bool, error) {
	m := newKubeconfigChoiceModel(suggested)
	p := tea.NewProgram(m, tea.WithInput(in), tea.WithOutput(out), tea.WithContext(ctx))
	final, err := p.Run()
	if ctx.Err() != nil {
		return "", false, ctx.Err()
	}
	if err != nil {
		return "", false, fmt.Errorf("picker: %w", err)
	}
	fm, ok := final.(*kubeconfigChoiceModel)
	if !ok || !fm.done {
		return "", false, errAbortInit
	}
	if fm.abort {
		return "", false, errAbortInit
	}
	return fm.path, fm.scan, nil
}

var _ tea.Model = (*kubeconfigChoiceModel)(nil)

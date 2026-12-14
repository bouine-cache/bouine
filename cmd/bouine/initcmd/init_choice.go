package initcmd

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/huh"
	"github.com/charmbracelet/lipgloss"
)

// First question of `bouine init` (issue #967): a select with three rows,
// styled with huh's charm theme — "Yes — scan <suggested>" preselected,
// "No — skip", and a third row that IS the editable field:
// "kubeconfig path: <path>". Highlight it and type to edit inline; enter
// saves whatever is in the row. The block cursor blinks while the row is
// focused (before any validation). esc/ctrl+c abort.
//
// huh's stock Select cannot edit option labels, so this one widget is a
// small custom tea.Model; everything after it uses huh forms. The model
// is pure (Update handles tea.Msg only) so tests drive it without a pty.

const blinkInterval = 530 * time.Millisecond

// blinkMsg drives the cursor blink while the path row is focused.
type blinkMsg time.Time

func blinkTick() tea.Cmd {
	return tea.Tick(blinkInterval, func(t time.Time) tea.Msg { return blinkMsg(t) })
}

// kubeconfigChoiceModel is the tea.Model for the kubeconfig question.
type kubeconfigChoiceModel struct {
	suggested string
	result    string
	path      []rune // editable path, pre-filled with suggested
	pos       int
	cursor    int // 0 = yes (preselected), 1 = no, 2 = path row

	blink bool
	done  bool
	abort bool
	scan  bool
}

func newKubeconfigChoiceModel(suggested string) kubeconfigChoiceModel {
	return kubeconfigChoiceModel{
		suggested: suggested,
		path:      []rune(suggested),
		pos:       len(suggested),
	}
}

// Init implements tea.Model.
func (m kubeconfigChoiceModel) Init() tea.Cmd { return blinkTick() }

// Update implements tea.Model. Pure: reacts to blink ticks and keys only.
func (m kubeconfigChoiceModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	if _, ok := msg.(blinkMsg); ok {
		if m.cursor == 2 && !m.done {
			m.blink = !m.blink // blink only while the path row is focused
		}
		return m, blinkTick()
	}
	key, ok := msg.(tea.KeyMsg)
	if !ok {
		return m, nil
	}
	if m.cursor == 2 {
		return m, m.updatePathRow(key)
	}
	m.updateChoice(key)
	if m.done {
		return m, tea.Quit
	}
	return m, nil
}

// updateChoice handles keys while a yes/no row is focused.
func (m *kubeconfigChoiceModel) updateChoice(key tea.KeyMsg) {
	switch key.Type {
	case tea.KeyCtrlC, tea.KeyEsc:
		m.done, m.abort = true, true
	case tea.KeyUp:
		m.cursor = (m.cursor + 2) % 3
	case tea.KeyDown:
		m.cursor = (m.cursor + 1) % 3
	case tea.KeyEnter:
		switch m.cursor {
		case 0:
			m.done, m.scan, m.result = true, true, m.suggested
		case 1:
			m.done, m.scan = true, false
		}
	case tea.KeyRunes:
		switch string(key.Runes) {
		case "k":
			m.cursor = (m.cursor + 2) % 3
		case "j":
			m.cursor = (m.cursor + 1) % 3
		}
	}
}

// updatePathRow handles the editable third row: typing edits the path
// inline, enter validates and saves whatever is written. It returns
// tea.Quit when the picker is finished (without it the program hangs on
// esc/ctrl+c/enter).
func (m *kubeconfigChoiceModel) updatePathRow(key tea.KeyMsg) tea.Cmd {
	switch key.Type {
	case tea.KeyCtrlC, tea.KeyEsc:
		m.done, m.abort = true, true
	case tea.KeyUp:
		m.cursor = 1
	case tea.KeyEnter:
		m.done, m.scan, m.result = true, true, strings.TrimSpace(string(m.path))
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
		if m.pos > 0 {
			m.path = append(m.path[:m.pos-1], m.path[m.pos:]...)
			m.pos--
		}
	case tea.KeyDelete:
		if m.pos < len(m.path) {
			m.path = append(m.path[:m.pos], m.path[m.pos+1:]...)
		}
	case tea.KeyLeft:
		if m.pos > 0 {
			m.pos--
		}
	case tea.KeyRight:
		if m.pos < len(m.path) {
			m.pos++
		}
	case tea.KeyHome:
		m.pos = 0
	case tea.KeyEnd:
		m.pos = len(m.path)
	case tea.KeyRunes:
		m.path = append(m.path[:m.pos], append(key.Runes, m.path[m.pos:]...)...)
		m.pos += len(key.Runes)
	}
}

// View implements tea.Model, using huh's charm theme so the question
// matches the huh forms that follow.
func (m kubeconfigChoiceModel) View() string {
	styles := huh.ThemeCharm().Focused
	rows := []string{
		"Yes — scan " + m.suggested,
		"No — skip kubeconfig scan",
		m.pathRow(),
	}
	var sb strings.Builder
	sb.WriteString(styles.Title.Render("Read a kubeconfig to discover bouine clusters?") + "\n\n")
	selectorW := lipgloss.Width(styles.SelectSelector.String())
	for i, r := range rows {
		if i == m.cursor {
			sb.WriteString(lipgloss.JoinHorizontal(lipgloss.Left,
				styles.SelectSelector.String(),
				styles.SelectedOption.Render(r)) + "\n")
		} else {
			sb.WriteString(lipgloss.JoinHorizontal(lipgloss.Left,
				strings.Repeat(" ", selectorW),
				styles.UnselectedOption.Render(r)) + "\n")
		}
	}
	sb.WriteString(lipgloss.NewStyle().Faint(true).Render(
		"\n↑/↓ or j/k move · type to edit the path row · enter save · esc cancel"))
	return sb.String()
}

// pathRow renders the third row; while focused it carries the blinking
// block cursor.
func (m kubeconfigChoiceModel) pathRow() string {
	if m.cursor != 2 {
		return "kubeconfig path: " + string(m.path)
	}
	cursorCh := "█"
	if !m.blink {
		cursorCh = " "
	}
	return "kubeconfig path: " + string(m.path[:m.pos]) + cursorCh + string(m.path[m.pos:])
}

// runKubeconfigChoice runs the picker on in (a terminal) and returns the
// chosen path and whether to scan. ErrAbortInit on user cancel, ctx.Err()
// on signal cancellation.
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
	fm, ok := final.(kubeconfigChoiceModel)
	if !ok || fm.abort || !fm.done {
		// ctrl+c can make the program exit without Update seeing the
		// key; any exit without an explicit confirm is an abort.
		return "", false, ErrAbortInit
	}
	return fm.result, fm.scan, nil
}

var _ tea.Model = kubeconfigChoiceModel{}

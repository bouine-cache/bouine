package initcmd

import (
	"context"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func keyMsg(t tea.KeyType, runes ...rune) tea.KeyMsg {
	return tea.KeyMsg{Type: t, Runes: runes}
}

func press(m tea.Model, msgs ...tea.Msg) (kubeconfigChoiceModel, tea.Cmd) {
	var cmd tea.Cmd
	for _, msg := range msgs {
		m, cmd = m.Update(msg)
	}
	return m.(kubeconfigChoiceModel), cmd
}

func TestChoiceYesPreselected(t *testing.T) {
	m := newKubeconfigChoiceModel("/home/u/.kube/config")
	assert.Equal(t, 0, m.cursor, "yes must be preselected")
	fm, cmd := press(m, keyMsg(tea.KeyEnter))
	assert.True(t, fm.done)
	assert.True(t, fm.scan)
	assert.Equal(t, "/home/u/.kube/config", fm.result)
	require.NotNil(t, cmd, "enter must quit the program")
}

func TestChoiceNo(t *testing.T) {
	m := newKubeconfigChoiceModel("/suggested")
	fm, cmd := press(m, keyMsg(tea.KeyDown), keyMsg(tea.KeyEnter))
	assert.True(t, fm.done)
	assert.False(t, fm.scan)
	require.NotNil(t, cmd)
}

func TestChoicePathRowInlineEditAndSave(t *testing.T) {
	m := newKubeconfigChoiceModel("/home/you/.kube/config")
	// move to the third row (the editable path row)
	fm, _ := press(m, keyMsg(tea.KeyDown), keyMsg(tea.KeyDown))
	require.Equal(t, 2, fm.cursor)
	assert.Equal(t, "/home/you/.kube/config", string(fm.path), "row pre-filled with suggested path")

	// edit inline: end, delete "config", type "other", enter saves it
	fm, _ = press(fm, keyMsg(tea.KeyEnd))
	for i := 0; i < 6; i++ {
		fm, _ = press(fm, keyMsg(tea.KeyBackspace))
	}
	fm, cmd := press(fm, keyMsg(tea.KeyRunes, []rune("other")...), keyMsg(tea.KeyEnter))
	assert.True(t, fm.done)
	assert.True(t, fm.scan)
	assert.Equal(t, "/home/you/.kube/other", fm.result, "enter saves whatever is in the row")
	require.NotNil(t, cmd, "enter on path row must quit")
}

func TestChoiceEscCtrlCQuit(t *testing.T) {
	for _, k := range []tea.KeyType{tea.KeyEsc, tea.KeyCtrlC} {
		m := newKubeconfigChoiceModel("/s")
		fm, cmd := press(m, keyMsg(k))
		assert.True(t, fm.done)
		assert.True(t, fm.abort)
		require.NotNil(t, cmd, "key %d must return tea.Quit or the program hangs", k)

		// same while editing the path row
		m = newKubeconfigChoiceModel("/s")
		fm, _ = press(m, keyMsg(tea.KeyDown), keyMsg(tea.KeyDown))
		fm, cmd = press(fm, keyMsg(k))
		assert.True(t, fm.abort)
		require.NotNil(t, cmd, "key %d on path row must quit", k)
	}
}

func TestChoiceBlinkOnlyOnPathRow(t *testing.T) {
	m := newKubeconfigChoiceModel("/x")
	require.NotNil(t, m.Init(), "blink tick must start")
	// on row 0/1 the blink phase must not toggle
	fm, cmd := press(m, blinkMsg(time.Now()))
	assert.False(t, fm.blink, "no blink while path row not focused")
	require.NotNil(t, cmd, "tick reschedules")
	// on the path row it toggles
	fm, _ = press(fm, keyMsg(tea.KeyDown), keyMsg(tea.KeyDown))
	require.Equal(t, 2, fm.cursor)
	fm, _ = press(fm, blinkMsg(time.Now()))
	assert.True(t, fm.blink, "blink toggles while path row focused")
}

func TestRunKubeconfigChoiceCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := runKubeconfigChoice(ctx, nil, nil, "/s")
	require.ErrorIs(t, err, context.Canceled)
}

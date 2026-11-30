package cmd

import (
	"context"
	"testing"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func keyMsg(t tea.KeyType, runes ...rune) tea.KeyMsg {
	return tea.KeyMsg{Type: t, Runes: runes}
}

func press(m tea.Model, msgs ...tea.KeyMsg) *kubeconfigChoiceModel {
	for _, msg := range msgs {
		m, _ = m.Update(msg)
	}
	return m.(*kubeconfigChoiceModel)
}

func TestChoiceYesPreselected(t *testing.T) {
	m := newKubeconfigChoiceModel("/home/u/.kube/config")
	assert.Equal(t, 0, m.cursor, "yes must be preselected")
	m = press(m, keyMsg(tea.KeyEnter))
	assert.True(t, m.done)
	assert.True(t, m.scan)
	assert.Equal(t, "/home/u/.kube/config", m.path)
}

func TestChoiceNo(t *testing.T) {
	m := newKubeconfigChoiceModel("/suggested")
	m = press(m, keyMsg(tea.KeyDown), keyMsg(tea.KeyEnter))
	assert.True(t, m.done)
	assert.False(t, m.scan)
}

func TestChoiceCustomPathEditable(t *testing.T) {
	m := newKubeconfigChoiceModel("/suggested/config")
	// move to custom path option and open the editor
	m = press(m, keyMsg(tea.KeyDown), keyMsg(tea.KeyDown), keyMsg(tea.KeyEnter))
	require.Equal(t, choiceEdit, m.mode)
	assert.Equal(t, "/suggested/config", string(m.buf), "editor pre-filled with suggested path")

	// edit: go to end, delete "config", type "other"
	m = press(m, keyMsg(tea.KeyEnd))
	for i := 0; i < 6; i++ { // delete "config"
		m = press(m, keyMsg(tea.KeyBackspace))
	}
	m = press(m, keyMsg(tea.KeyRunes, []rune("other")...))
	m = press(m, keyMsg(tea.KeyEnter))
	assert.True(t, m.done)
	assert.True(t, m.scan)
	assert.Equal(t, "/suggested/other", m.path)
}

func TestChoiceCustomPathEmptyRejected(t *testing.T) {
	m := newKubeconfigChoiceModel("/suggested")
	m = press(m, keyMsg(tea.KeyDown), keyMsg(tea.KeyDown), keyMsg(tea.KeyEnter))
	m = press(m, keyMsg(tea.KeyHome))
	for range m.buf {
		m = press(m, keyMsg(tea.KeyDelete))
	}
	_ = press(m, keyMsg(tea.KeyRunes, ' '), keyMsg(tea.KeyBackspace)) // buffer back to empty
	m = press(m, keyMsg(tea.KeyEnter))
	assert.False(t, m.done, "empty path must not confirm")
	assert.Equal(t, choiceEdit, m.mode)
}

func TestChoiceAbort(t *testing.T) {
	m := newKubeconfigChoiceModel("/s")
	m = press(m, keyMsg(tea.KeyEsc))
	assert.True(t, m.done)
	assert.True(t, m.abort)
}

func TestChoiceJKNavigation(t *testing.T) {
	m := newKubeconfigChoiceModel("/s")
	m = press(m, keyMsg(tea.KeyRunes, 'j'), keyMsg(tea.KeyRunes, 'j'), keyMsg(tea.KeyRunes, 'k'))
	assert.Equal(t, 1, m.cursor)
}

func TestRunKubeconfigChoiceCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := runKubeconfigChoice(ctx, nil, nil, "/s")
	require.ErrorIs(t, err, context.Canceled)
}

func TestChoiceKeysReturnQuit(t *testing.T) {
	// esc/ctrl+c/enter must return tea.Quit, otherwise the program hangs
	m := newKubeconfigChoiceModel("/s")
	_, cmd := m.Update(keyMsg(tea.KeyEsc))
	require.NotNil(t, cmd, "esc must quit the program")
	m = newKubeconfigChoiceModel("/s")
	_, cmd = m.Update(keyMsg(tea.KeyCtrlC))
	require.NotNil(t, cmd, "ctrl+c must quit the program")
	m = newKubeconfigChoiceModel("/s")
	_, cmd = m.Update(keyMsg(tea.KeyEnter))
	require.NotNil(t, cmd, "enter must quit the program")
}

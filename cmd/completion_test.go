package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewCompletionCmd(t *testing.T) {
	t.Parallel()
	c := newCompletionCmd()
	require.NotNil(t, c)
	assert.Equal(t, "completion [shell]", c.Use)
}

func TestCompletionCmd_Bash(t *testing.T) {
	t.Parallel()
	root := Root()
	root.SetArgs([]string{"completion", "bash"})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.NotEmpty(t, stdout.String())
}

func TestCompletionCmd_Zsh(t *testing.T) {
	t.Parallel()
	root := Root()
	root.SetArgs([]string{"completion", "zsh"})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.NotEmpty(t, stdout.String())
}

func TestCompletionCmd_Fish(t *testing.T) {
	t.Parallel()
	root := Root()
	root.SetArgs([]string{"completion", "fish"})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.NotEmpty(t, stdout.String())
}

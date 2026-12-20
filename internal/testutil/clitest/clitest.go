// Package clitest runs a command through a small root that carries the global flags, for
// tests that live in a command package and cannot import the main package.
package clitest

import (
	"bytes"
	"testing"

	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/internal/cli"
)

// NewRoot returns a root command carrying the given commands and the global flags.
func NewRoot(commands ...*cobra.Command) *cobra.Command {
	root := &cobra.Command{Use: "bouine", SilenceUsage: true, SilenceErrors: true}
	cli.AddGlobalFlags(root)
	root.AddCommand(commands...)
	return root
}

// Run executes args against root with captured output; it returns stdout, stderr and
// the error of the run.
func Run(t testing.TB, root *cobra.Command, args ...string) (string, string, error) {
	t.Helper()
	if args == nil {
		args = []string{}
	}
	var stdout, stderr bytes.Buffer
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs(args)
	err := root.Execute()
	return stdout.String(), stderr.String(), err
}

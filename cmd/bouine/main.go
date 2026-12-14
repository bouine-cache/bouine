// Package main is the bouine CLI entrypoint. It wires together the
// Cobra command tree defined under cmd/bouine/cmd.
//
// During phase 0 only `bouine version` and `bouine serve` (admin-only)
// are wired. Subsequent phases extend the command tree.
package main

import (
	"os"

	"github.com/bouine-cache/bouine/cmd/bouine/cmd"
	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
)

func main() {
	root := cmd.Root()
	if err := root.Execute(); err != nil {
		os.Exit(cli.Fatal(root, os.Stderr, err))
	}
}

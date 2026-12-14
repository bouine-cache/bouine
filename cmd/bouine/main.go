// Package main is the bouine CLI entrypoint; it wires the Cobra command tree
// defined under cmd/bouine/cmd.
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

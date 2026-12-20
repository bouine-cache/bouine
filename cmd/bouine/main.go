// Package main is the bouine CLI entrypoint; root.go assembles its command tree.
package main

import (
	"os"

	"github.com/bouine-cache/bouine/internal/cli"
)

func main() {
	root := Root()
	if err := root.Execute(); err != nil {
		os.Exit(cli.Fatal(root, os.Stderr, err))
	}
}

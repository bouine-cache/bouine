// Package cmd defines the Cobra command tree for the bouine CLI.
package cmd

import (
	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/cmd/bouine/serve"
	"github.com/bouine-cache/bouine/internal/buildinfo"
)

// Root returns the root Cobra command. It is the only exported entry
// point of this package; subcommands wire themselves into it.
func Root() *cobra.Command {
	root := &cobra.Command{
		Use:           "bouine",
		Short:         "bouine — a horizontally-scalable HTTP cache",
		Long:          "bouine is an observability-first HTTP/1.1+2 cache designed for Kubernetes.",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       buildinfo.Version,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			// Fail fast on a bad --format before any command runs, so
			// offline commands reject it too instead of silently
			// ignoring it (issue #812).
			_, err := cli.OutputFormat(cmd)
			return err
		},
	}

	root.SetVersionTemplate(versionTemplate())

	root.CompletionOptions.DisableDefaultCmd = true

	cli.AddGlobalFlags(root)

	root.AddCommand(newVersionCmd())
	root.AddCommand(serve.New())
	root.AddCommand(newClusterCmd())
	root.AddCommand(newStatusCmd())
	root.AddCommand(newExplainCmd())
	root.AddCommand(newPurgeCmd())
	root.AddCommand(newBanCmd())
	root.AddCommand(newRefreshCmd())
	root.AddCommand(newKeysCmd())
	root.AddCommand(newConfigCmd())
	root.AddCommand(newRemoteCmd())
	root.AddCommand(newInitCmd())
	root.AddCommand(newCompletionCmd())
	return root
}

func versionTemplate() string {
	return "{{.Use}} {{.Version}}\n"
}

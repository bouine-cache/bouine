// Package cmd assembles the bouine Cobra command tree. It is the only
// exported entry point of the CLI; each subcommand lives in its own
// package under cmd/bouine and registers itself through Root.
package cmd

import (
	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/cmd/bouine/cluster"
	"github.com/bouine-cache/bouine/cmd/bouine/config"
	"github.com/bouine-cache/bouine/cmd/bouine/explain"
	"github.com/bouine-cache/bouine/cmd/bouine/initcmd"
	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/cmd/bouine/keys"
	"github.com/bouine-cache/bouine/cmd/bouine/purge"
	"github.com/bouine-cache/bouine/cmd/bouine/remote"
	"github.com/bouine-cache/bouine/cmd/bouine/serve"
	"github.com/bouine-cache/bouine/cmd/bouine/status"
	"github.com/bouine-cache/bouine/cmd/bouine/version"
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

	root.AddCommand(version.New())
	root.AddCommand(serve.New())
	root.AddCommand(cluster.New())
	root.AddCommand(status.New())
	root.AddCommand(explain.New())
	root.AddCommand(purge.New())
	root.AddCommand(purge.NewBan())
	root.AddCommand(purge.NewRefresh())
	root.AddCommand(keys.New())
	root.AddCommand(config.New())
	root.AddCommand(remote.New())
	root.AddCommand(initcmd.New())
	root.AddCommand(newCompletionCmd())
	return root
}

func versionTemplate() string {
	return "{{.Use}} {{.Version}}\n"
}

package main

import (
	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/cmd/cluster"
	"github.com/bouine-cache/bouine/cmd/config"
	"github.com/bouine-cache/bouine/cmd/explain"
	"github.com/bouine-cache/bouine/cmd/initcmd"
	"github.com/bouine-cache/bouine/cmd/keys"
	"github.com/bouine-cache/bouine/cmd/purge"
	"github.com/bouine-cache/bouine/cmd/remote"
	"github.com/bouine-cache/bouine/cmd/serve"
	"github.com/bouine-cache/bouine/cmd/status"
	"github.com/bouine-cache/bouine/cmd/version"
	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/internal/cli"
)

// Root returns the root Cobra command; subcommands wire themselves into it.
func Root() *cobra.Command {
	root := &cobra.Command{
		Use:           "bouine",
		Short:         "bouine — a horizontally-scalable HTTP cache",
		Long:          "bouine is an observability-first HTTP/1.1+2 cache designed for Kubernetes.",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       buildinfo.Version,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			// Fail fast on a bad --format so offline commands reject it too (issue #812).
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

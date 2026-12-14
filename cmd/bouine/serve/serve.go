// Package serve implements the bouine daemon: the serve command plus
// the engine that builds the data plane, storage, cluster, admin, and
// dashboard subsystems, and drives their startup and shutdown.
package serve

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
)

// New returns the serve command, which boots the bouine daemon from
// a config file (or built-in defaults) and blocks until SIGINT/SIGTERM.
func New() *cobra.Command {
	var (
		configPath string
		logLevel   string
		logFormat  string
	)

	c := &cobra.Command{
		Use:   "serve",
		Short: "Run the bouine daemon",
		Long: "serve starts the bouine daemon. It boots every configured " +
			"listener (HTTP/1.1, HTTP/2, admin), wires the pipeline " +
			"router to the upstream pools, and blocks until " +
			"SIGINT/SIGTERM.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(),
				syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			logger := observability.New(observability.Options{
				Level:  logLevel,
				Format: logFormat,
			})

			cfg, err := loadConfig(configPath)
			if err != nil {
				return err
			}
			for _, w := range cfg.Warnings {
				logger.Warn("config advisory", "path", w.Path, "message", w.Message)
			}

			return newEngine(cfg, configPath, logger).run(ctx)
		},
	}

	c.Flags().StringVar(&configPath, "config", "",
		"path to bouine config YAML file")
	c.Flags().StringVar(&logLevel, "log-level", "info",
		"log level (debug, info, warn, error)")
	c.Flags().StringVar(&logFormat, "log-format", "json",
		"log format (json, text)")

	return c
}

func loadConfig(path string) (*config.Config, error) {
	if path != "" {
		cfg, err := config.Load(path)
		if err != nil {
			return nil, fmt.Errorf("config: %w", err)
		}
		return cfg, nil
	}
	d := config.Defaults()
	// Resolve derived values for the no-config-file path too (Load does
	// this via Parse). Without it, a container with GOMEMLIMIT set but
	// no config file would run the hot store without an eviction budget.
	d.Storage.ResolveHotMaxBytes(os.Getenv("GOMEMLIMIT"))
	d.Storage.ResolveWarmMaxEntries(os.Getenv("GOMEMLIMIT"))
	return &d, nil
}

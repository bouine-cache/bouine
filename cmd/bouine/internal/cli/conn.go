// Package cli holds the shared client-side machinery of the bouine CLI: global flags,
// admin client construction, remotes resolution, fan-out, and exit-code/fatal handling.
package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// Global connection/output settings shared by every admin-plane subcommand (issue #812),
// flag > env > default; the token prefers env so it stays out of shell history (AGENTS.md §6).
const (
	FlagServer = "server"
	FlagToken  = "token"
	flagFormat = "format"

	EnvServer = "BOUINE_SERVER"
	EnvToken  = "BOUINE_TOKEN" //nolint:gosec // env var name, not a credential value
	envFormat = "BOUINE_FORMAT"

	DefaultServer = "127.0.0.1:9000"

	FormatText = "text"
	FormatJSON = "json"

	FlagDryRun = "dry-run"
)

// AddGlobalFlags registers the persistent flags every subcommand inherits.
func AddGlobalFlags(root *cobra.Command) {
	p := root.PersistentFlags()
	p.String(FlagServer, DefaultServer, "admin server address")
	p.String(FlagToken, "", "admin bearer token (prefer "+EnvToken+")")
	p.String(flagFormat, FormatText, "output format: "+FormatText+" or "+FormatJSON)
	p.String(flagRemotesFile, "", "path to the config file (legacy alias of --config-file)")
	p.String(flagConfigFile, "", "path to the config file (default $BOUINE_CONFIG_FILE or ~/.config/bouine/config.yaml)")
	p.String(FlagRemote, "", "named remote from the remotes file")
	p.StringP(FlagSelector, "l", "", "select remotes by labels (k=v, comma-separated, ANDed)")
	p.Bool(FlagDryRun, false, "print the resolved plan without sending anything")
}

// LookupFlag finds a flag across the command's flag surface (own, persistent, ancestors');
// Cobra merges persistent flags only during Execute, so early resolvers walk explicitly.
func LookupFlag(cmd *cobra.Command, name string) *pflag.Flag {
	if f := cmd.Flags().Lookup(name); f != nil {
		return f
	}
	if f := cmd.PersistentFlags().Lookup(name); f != nil {
		return f
	}
	for p := cmd.Parent(); p != nil; p = p.Parent() {
		if f := p.PersistentFlags().Lookup(name); f != nil {
			return f
		}
	}
	return nil
}

// FlagOrEnv resolves a string flag with flag > env > default; an explicitly set flag wins
// even when empty, and an empty environment variable falls through to the default.
func FlagOrEnv(cmd *cobra.Command, name, env, def string) string {
	if f := LookupFlag(cmd, name); f != nil && f.Changed {
		return f.Value.String()
	}
	if v := os.Getenv(env); v != "" {
		return v
	}
	return def
}

// AdminClient builds the admin client: --server wins, else current-remote, else local default;
// an unusable current-remote is an error, never a silent local fall-back.
func AdminClient(cmd *cobra.Command) (*bouineapi.Client, error) {
	serverSet := LookupFlag(cmd, FlagServer) != nil && LookupFlag(cmd, FlagServer).Changed || os.Getenv(EnvServer) != ""
	if !serverSet {
		path := ConfigFilePath(cmd)
		rf, err := LoadRemotesFile(path)
		if err != nil {
			return nil, fmt.Errorf("read remotes file: %w", err)
		}
		if rf.CurrentRemote != "" {
			entry := findRemoteEntry(rf.CurrentRemote, rf)
			if entry == nil {
				return nil, fmt.Errorf("current-remote %q not found in %s", rf.CurrentRemote, path)
			}
			remote, err := entry.ToRemote()
			if err != nil {
				return nil, err
			}
			c := bouineapi.New(remote.Server).WithToken(remote.Token)
			if strings.HasPrefix(remote.Server, "kube://") {
				tr, err := newKubeTransport(remote.Server, remote.Context, remote.Kubeconfig)
				if err != nil {
					return nil, err
				}
				c.Transport = tr
				c.BaseURL = remote.Server
			}
			return c, nil
		}
	}
	client := bouineapi.New("http://" + FlagOrEnv(cmd, FlagServer, EnvServer, DefaultServer))
	if token := FlagOrEnv(cmd, FlagToken, EnvToken, ""); token != "" {
		client = client.WithToken(token)
	}
	return client, nil
}

// OutputFormat returns the requested output format, rejecting unsupported values.
func OutputFormat(cmd *cobra.Command) (string, error) {
	f := FlagOrEnv(cmd, flagFormat, envFormat, FormatText)
	switch f {
	case FormatText, FormatJSON:
		return f, nil
	default:
		return "", fmt.Errorf("invalid --format %q (want %q or %q)", f, FormatText, FormatJSON)
	}
}

// PrintResult writes a command result: a human line in text mode, the payload in JSON mode.
func PrintResult(cmd *cobra.Command, text string, payload any) error {
	format, err := OutputFormat(cmd)
	if err != nil {
		return err
	}
	if format == FormatJSON {
		out, err := json.MarshalIndent(payload, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal result: %w", err)
		}
		_, err = fmt.Fprintln(cmd.OutOrStdout(), string(out))
		return err
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), text)
	return err
}

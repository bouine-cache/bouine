// Package cli holds the shared client-side machinery of the bouine
// CLI: global flags, admin API client construction, the remotes file
// model and its resolution, multi-remote fan-out, and exit-code and
// fatal handling.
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

// Global connection and output settings shared by every admin-plane
// subcommand (issue #812). Values resolve with flag > environment >
// default precedence. The token is never written to output (AGENTS.md
// §6: no secrets in logs); the environment is the preferred source so
// it does not land in shell history.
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

// AddGlobalFlags registers the persistent flags every subcommand
// inherits. Offline subcommands (serve, config) accept them in help
// output but ignore them.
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

// LookupFlag finds a flag anywhere in the command's flag surface:
// its own flags, its persistent flags, then the ancestors'. Cobra
// merges persistent flags into Flags() during Execute, but callers
// may resolve before execution, so the walk is explicit.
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

// FlagOrEnv resolves a string flag with flag > env > default
// precedence. An explicitly set flag wins even when empty; an empty
// environment variable falls through to the default.
func FlagOrEnv(cmd *cobra.Command, name, env, def string) string {
	if f := LookupFlag(cmd, name); f != nil && f.Changed {
		return f.Value.String()
	}
	if v := os.Getenv(env); v != "" {
		return v
	}
	return def
}

// AdminClient builds the admin API client from the resolved connection
// settings: an explicit --server/$BOUINE_SERVER wins; otherwise the
// config file's current-remote is used; with no config file it falls
// back to the local default 127.0.0.1:9000. The token is attached as
// the bearer credential only.
//
// A current-remote that exists but cannot be used (unresolvable token
// reference, unusable kube:// transport) is an error, never a silent
// fall-back to the local daemon: querying the wrong deployment is
// worse than failing loudly.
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

// OutputFormat returns the requested output format, rejecting
// unsupported values.
func OutputFormat(cmd *cobra.Command) (string, error) {
	f := FlagOrEnv(cmd, flagFormat, envFormat, FormatText)
	switch f {
	case FormatText, FormatJSON:
		return f, nil
	default:
		return "", fmt.Errorf("invalid --format %q (want %q or %q)", f, FormatText, FormatJSON)
	}
}

// PrintResult writes a command result: a human line in text mode, the
// marshalled payload in JSON mode.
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

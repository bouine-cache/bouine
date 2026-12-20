package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/bouine-cache/bouine/pkg/client"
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

// AdminClient builds the client for the one server a command reports on: the remote named
// with --remote or the single remote a --selector matches, else the server named with
// --server or $BOUINE_SERVER, else the file's current-remote, or the local default. A remote
// that cannot be used is an error, never a silent fall-back to another server.
func AdminClient(ctx context.Context, cmd *cobra.Command) (*client.Client, error) {
	remote, err := adminRemote(cmd)
	if err != nil {
		return nil, err
	}
	return ClientForRemote(ctx, remote)
}

// AdminWriteClient builds the client for a command that changes a server. It selects the
// server as AdminClient does, then applies the transport check of RunInvalidation: a write to
// a server outside the loopback interface over plain HTTP is refused unless the remote sets
// allow-insecure (AGENTS.md §6). The bearer token travels with the request, --dry-run
// included.
func AdminWriteClient(ctx context.Context, cmd *cobra.Command) (*client.Client, error) {
	remote, err := adminRemote(cmd)
	if err != nil {
		return nil, err
	}
	if err := checkWriteTransport(remote.Server, remote.AllowInsecure); err != nil {
		return nil, err
	}
	return ClientForRemote(ctx, remote)
}

// adminRemote returns the one remote a command talks to: the remote named with --remote or
// the single remote a --selector matches, else the server given with --server or
// $BOUINE_SERVER, else the file's current-remote, else the local default.
func adminRemote(cmd *cobra.Command) (client.Remote, error) {
	remoteFlag := FlagOrEnv(cmd, FlagRemote, "", "")
	selector := FlagOrEnv(cmd, FlagSelector, "", "")
	serverFlagSet := LookupFlag(cmd, FlagServer) != nil && LookupFlag(cmd, FlagServer).Changed
	switch {
	case remoteFlag != "" && selector != "":
		return client.Remote{}, errors.New("--remote and --selector are mutually exclusive")
	case serverFlagSet && (remoteFlag != "" || selector != ""):
		return client.Remote{}, errors.New("--server cannot be combined with --remote or --selector")
	}
	if remoteFlag != "" || selector != "" {
		rf, err := LoadRemotesFile(ConfigFilePath(cmd))
		if err != nil {
			return client.Remote{}, fmt.Errorf("read remotes file: %w", err)
		}
		return selectOneRemote(remoteFlag, selector, rf)
	}
	if serverFlagSet || os.Getenv(EnvServer) != "" {
		return adhocRemote(cmd), nil
	}
	rf, err := LoadRemotesFile(ConfigFilePath(cmd))
	if err != nil {
		return client.Remote{}, fmt.Errorf("read remotes file: %w", err)
	}
	if rf.CurrentRemote != "" {
		return findRemote(rf.CurrentRemote, rf)
	}
	return adhocRemote(cmd), nil
}

// adhocRemote returns the server given with --server or $BOUINE_SERVER, or the local default,
// with the token given with --token or $BOUINE_TOKEN.
func adhocRemote(cmd *cobra.Command) client.Remote {
	return client.Remote{
		Server: FlagOrEnv(cmd, FlagServer, EnvServer, DefaultServer),
		Token:  FlagOrEnv(cmd, FlagToken, EnvToken, ""),
	}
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

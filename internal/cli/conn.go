package cli

import (
	"encoding/json"
	"errors"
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

// AdminClient builds the client for the one server a command reports on or changes: the server
// named with --server, else the remote named with --remote or the single remote a --selector
// matches, else the server in $BOUINE_SERVER, the file's current-remote, or the local default.
// A remote that cannot be used is an error, never a silent fall-back to another server.
func AdminClient(cmd *cobra.Command) (*bouineapi.Client, error) {
	remoteFlag := FlagOrEnv(cmd, FlagRemote, "", "")
	selector := FlagOrEnv(cmd, FlagSelector, "", "")
	serverFlagSet := LookupFlag(cmd, FlagServer) != nil && LookupFlag(cmd, FlagServer).Changed
	switch {
	case remoteFlag != "" && selector != "":
		return nil, errors.New("--remote and --selector are mutually exclusive")
	case serverFlagSet && (remoteFlag != "" || selector != ""):
		return nil, errors.New("--server cannot be combined with --remote or --selector")
	}
	if remoteFlag == "" && selector == "" {
		return serverClient(cmd)
	}
	rf, err := LoadRemotesFile(ConfigFilePath(cmd))
	if err != nil {
		return nil, fmt.Errorf("read remotes file: %w", err)
	}
	remote, err := selectOneRemote(remoteFlag, selector, rf)
	if err != nil {
		return nil, err
	}
	return namedRemoteClient(remote)
}

// serverClient resolves the server of a command that names no remote: --server or $BOUINE_SERVER
// win, else the file's current-remote, else the local default.
func serverClient(cmd *cobra.Command) (*bouineapi.Client, error) {
	serverSet := LookupFlag(cmd, FlagServer) != nil && LookupFlag(cmd, FlagServer).Changed || os.Getenv(EnvServer) != ""
	if !serverSet {
		rf, err := LoadRemotesFile(ConfigFilePath(cmd))
		if err != nil {
			return nil, fmt.Errorf("read remotes file: %w", err)
		}
		if rf.CurrentRemote != "" {
			remote, err := findRemote(rf.CurrentRemote, rf)
			if err != nil {
				return nil, err
			}
			return namedRemoteClient(remote)
		}
	}
	client := bouineapi.New("http://" + FlagOrEnv(cmd, FlagServer, EnvServer, DefaultServer))
	if token := FlagOrEnv(cmd, FlagToken, EnvToken, ""); token != "" {
		client = client.WithToken(token)
	}
	return client, nil
}

// namedRemoteClient returns a client for a remote of the remotes file; a kube:// server is
// reached through the Kubernetes API server.
func namedRemoteClient(remote bouineapi.Remote) (*bouineapi.Client, error) {
	client := bouineapi.New(remote.Server).WithToken(remote.Token)
	if !strings.HasPrefix(remote.Server, "kube://") {
		return client, nil
	}
	transport, err := newKubeTransport(remote.Server, remote.Context, remote.Kubeconfig)
	if err != nil {
		return nil, err
	}
	client.Transport = transport
	client.BaseURL = remote.Server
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

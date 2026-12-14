package version

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/pkg/api"
)

// New returns the version command: the CLI version, plus daemon
// versions when a remote is selected.
func New() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the CLI version, and the daemon version when a remote is selected",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			out := cmd.OutOrStdout()
			if _, err := fmt.Fprintf(out, "bouine CLI %s (commit %s, built %s)\n",
				buildinfo.Version, buildinfo.Commit, buildinfo.Date); err != nil {
				return err
			}
			// When a named remote or selector is active (see
			// remoteSelected), also query the daemon so version
			// mismatches (e.g. CLI newer than daemon) are visible.
			if remoteSelected(cmd) {
				return printRemoteVersions(cmd)
			}
			return nil
		},
	}
}

// remoteSelected reports whether a named remote or selector is active
// (--remote/-l, --selector, or the file's current-remote). --server
// alone does not count: it is usually an ad-hoc probe target, not a
// named deployment.
func remoteSelected(cmd *cobra.Command) bool {
	return (cli.LookupFlag(cmd, cli.FlagRemote) != nil && cli.LookupFlag(cmd, cli.FlagRemote).Changed) ||
		(cli.LookupFlag(cmd, cli.FlagSelector) != nil && cli.LookupFlag(cmd, cli.FlagSelector).Changed) ||
		currentRemoteSet(cmd)
}

// printRemoteVersions queries every selected remote for its daemon
// version and per-peer versions (issue #971) so CLI/daemon mismatches
// are visible.
func printRemoteVersions(cmd *cobra.Command) error {
	remotes, err := cli.ResolveRemotes(cmd)
	if err != nil {
		return err
	}
	out := cmd.OutOrStdout()
	for _, r := range remotes {
		client, err := cli.ClientForRemote(cmd.Context(), r)
		if err != nil {
			return err
		}
		ver, err := client.Version(cmd.Context())
		if err != nil {
			return fmt.Errorf("remote %q: %w", r.Name, err)
		}
		line := fmt.Sprintf("daemon %s: %s (commit %s, built %s)",
			r.Name, ver.Version, ver.Commit, ver.Date)
		// Name the answering pod (issue #971): behind a
		// load-balanced admin Service it is arbitrary.
		if ver.Node != "" {
			line += "  node " + ver.Node
		}
		if _, err := fmt.Fprintln(out, line); err != nil {
			return err
		}
		// Per-peer daemon versions from the gossiped peer
		// list (issue #971): a rolling upgrade shows up as
		// a mismatch and is warned about, never hidden. A
		// peers failure is not fatal: a standalone daemon
		// answers 503 and a boot-phase minimal admin 404 on
		// /v1/cluster/peers, and the daemon line above is
		// already printed.
		peers, err := client.Peers(cmd.Context())
		if err != nil {
			if _, werr := fmt.Fprintf(out, "  peers: unavailable (%v)\n", err); werr != nil {
				return werr
			}
		} else if err := printPeerVersions(out, ver.Version, peers); err != nil {
			return err
		}
	}
	return nil
}

// printPeerVersions renders the per-peer daemon versions (issue #971)
// and returns a mismatch warning when the fleet is not uniform — the
// rolling-upgrade signal. Peers that do not populate Version (older
// daemons) are skipped, not guessed.
func printPeerVersions(out interface{ Write([]byte) (int, error) }, daemonVersion string, peers []api.PeerInfo) error {
	mismatch := false
	for _, p := range peers {
		if p.Version == "" {
			continue
		}
		marker := ""
		if daemonVersion != "" && p.Version != daemonVersion {
			marker = "  MISMATCH"
			mismatch = true
		}
		if _, err := fmt.Fprintf(out, "  peer %s: %s%s\n", p.Name, p.Version, marker); err != nil {
			return err
		}
	}
	if mismatch {
		if _, err := fmt.Fprintln(out, "  warning: peer daemon versions differ (rolling upgrade in progress?)"); err != nil {
			return err
		}
	}
	return nil
}

// currentRemoteSet reports whether the remotes file names a current-remote
// (so plain `bouine version` resolves to that daemon).
func currentRemoteSet(cmd *cobra.Command) bool {
	rf, err := cli.LoadRemotesFile(cli.ConfigFilePath(cmd))
	return err == nil && rf.CurrentRemote != ""
}

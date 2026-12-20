package version

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/internal/cli"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// versionReport is the document of `bouine version --format json`: the CLI's own build and, when a
// remote is selected, one entry per remote.
type versionReport struct {
	CLI     api.VersionInfo `json:"cli"`
	Daemons []daemonVersion `json:"daemons"`
}

// daemonVersion is one remote's entry: the daemon that answered and every peer whose version it
// reported (issue #971).
type daemonVersion struct {
	Remote     string        `json:"remote"`
	Version    string        `json:"version"`
	Commit     string        `json:"commit"`
	Date       string        `json:"date"`
	Node       string        `json:"node,omitempty"`
	PeersError string        `json:"peers_error,omitempty"`
	Peers      []peerVersion `json:"peers"`
}

// peerVersion is one peer's daemon version; Mismatch marks a version that differs from the
// answering daemon's, the sign of a rolling upgrade.
type peerVersion struct {
	Name     string `json:"name"`
	Version  string `json:"version"`
	Mismatch bool   `json:"mismatch,omitempty"`
}

// New returns the version command: CLI version plus daemon versions when a remote is selected.
func New() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the CLI version, and the daemon version when a remote is selected",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			format, err := cli.OutputFormat(cmd)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if format == cli.FormatJSON {
				return printJSON(out, cmd)
			}
			if _, err := fmt.Fprintf(out, "bouine CLI %s (commit %s, built %s)\n",
				buildinfo.Version, buildinfo.Commit, buildinfo.Date); err != nil {
				return err
			}
			// With a remote active, also query the daemon so version mismatches are visible.
			if remoteSelected(cmd) {
				return printRemoteVersions(cmd)
			}
			return nil
		},
	}
}

// remoteSelected reports whether a named remote or selector is active (--remote/-l,
// --selector, or the file's current-remote); --server alone is an ad-hoc probe target.
func remoteSelected(cmd *cobra.Command) bool {
	return (cli.LookupFlag(cmd, cli.FlagRemote) != nil && cli.LookupFlag(cmd, cli.FlagRemote).Changed) ||
		(cli.LookupFlag(cmd, cli.FlagSelector) != nil && cli.LookupFlag(cmd, cli.FlagSelector).Changed) ||
		currentRemoteSet(cmd)
}

// printJSON writes the report as one indented JSON document, the only output in this format.
func printJSON(out io.Writer, cmd *cobra.Command) error {
	report := versionReport{
		CLI:     api.VersionInfo{Version: buildinfo.Version, Commit: buildinfo.Commit, Date: buildinfo.Date},
		Daemons: []daemonVersion{},
	}
	if !remoteSelected(cmd) {
		return encodeReport(out, report)
	}
	remotes, err := cli.ResolveRemotes(cmd)
	if err != nil {
		return err
	}
	for _, r := range remotes {
		daemon, err := fetchDaemonVersion(cmd, r)
		if err != nil {
			return err
		}
		report.Daemons = append(report.Daemons, daemon)
	}
	return encodeReport(out, report)
}

// encodeReport writes the report with two-space indentation and a closing newline.
func encodeReport(out io.Writer, report versionReport) error {
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(report)
}

// fetchDaemonVersion asks one remote for its daemon's version and for its peers' (issue #971); a
// peers failure is reported in the entry instead of failing the command.
func fetchDaemonVersion(cmd *cobra.Command, r bouineapi.Remote) (daemonVersion, error) {
	client, err := cli.ClientForRemote(cmd.Context(), r)
	if err != nil {
		return daemonVersion{}, err
	}
	ver, err := client.Version(cmd.Context())
	if err != nil {
		return daemonVersion{}, fmt.Errorf("remote %q: %w", r.Name, err)
	}
	daemon := daemonVersion{
		Remote:  r.Name,
		Version: ver.Version,
		Commit:  ver.Commit,
		Date:    ver.Date,
		Node:    ver.Node,
		Peers:   []peerVersion{},
	}
	peers, err := client.Peers(cmd.Context())
	if err != nil {
		daemon.PeersError = err.Error()
		peers = nil
	}
	daemon.Peers = peerVersions(ver.Version, peers)
	return daemon, nil
}

// peerVersions lists the peers that reported a version; a peer without one (an older daemon) is
// skipped, not guessed.
func peerVersions(daemonVersion string, peers []api.PeerInfo) []peerVersion {
	known := make([]peerVersion, 0, len(peers))
	for _, p := range peers {
		if p.Version == "" {
			continue
		}
		known = append(known, peerVersion{
			Name:     p.Name,
			Version:  p.Version,
			Mismatch: daemonVersion != "" && p.Version != daemonVersion,
		})
	}
	return known
}

// printRemoteVersions queries every selected remote for its daemon and per-peer versions
// (issue #971) so CLI/daemon mismatches are visible.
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
		// Name the answering pod (issue #971): behind a load-balanced Service it is arbitrary.
		if ver.Node != "" {
			line += "  node " + ver.Node
		}
		if _, err := fmt.Fprintln(out, line); err != nil {
			return err
		}
		// Per-peer versions from the gossiped peer list (issue #971) expose rolling upgrades;
		// a peers failure is not fatal — standalone answers 503 and the daemon line is printed.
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

// printPeerVersions renders the per-peer daemon versions (issue #971) and warns on a
// mismatch — the rolling-upgrade signal; peers without Version are skipped, not guessed.
func printPeerVersions(out io.Writer, daemonVersion string, peers []api.PeerInfo) error {
	mismatch := false
	for _, p := range peerVersions(daemonVersion, peers) {
		marker := ""
		if p.Mismatch {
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

// currentRemoteSet reports whether the remotes file names a current-remote.
func currentRemoteSet(cmd *cobra.Command) bool {
	rf, err := cli.LoadRemotesFile(cli.ConfigFilePath(cmd))
	return err == nil && rf.CurrentRemote != ""
}

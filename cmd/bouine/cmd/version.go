package cmd

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/internal/buildinfo"
)

func newVersionCmd() *cobra.Command {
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
			// When a remote is selected (--remote/-l or the file's
			// current-remote) also query the daemon so version
			// mismatches (e.g. CLI newer than daemon) are visible.
			// --server alone stays CLI-only: it is usually an ad-hoc
			// probe target, not a named deployment.
			remoteSelected := (lookupFlag(cmd, flagRemote) != nil && lookupFlag(cmd, flagRemote).Changed) ||
				(lookupFlag(cmd, flagSelector) != nil && lookupFlag(cmd, flagSelector).Changed) ||
				currentRemoteSet(cmd)
			if remoteSelected {
				remotes, err := resolveRemotes(cmd)
				if err != nil {
					return err
				}
				for _, r := range remotes {
					client, err := clientForRemote(context.Background(), r)
					if err != nil {
						return err
					}
					ver, err := client.Version(cmd.Context())
					if err != nil {
						return fmt.Errorf("remote %q: %w", r.Name, err)
					}
					if _, err := fmt.Fprintf(out, "daemon %s: %s (commit %s, built %s)\n",
						r.Name, ver.Version, ver.Commit, ver.Date); err != nil {
						return err
					}
				}
			}
			return nil
		},
	}
}

// currentRemoteSet reports whether the remotes file names a current-remote
// (so plain `bouine version` resolves to that daemon).
func currentRemoteSet(cmd *cobra.Command) bool {
	rf, err := loadRemotesFile(configFilePath(cmd))
	return err == nil && rf.CurrentRemote != ""
}

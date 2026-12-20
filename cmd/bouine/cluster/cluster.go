package cluster

import (
	"encoding/json"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/internal/cli"
)

// New returns the cluster command group (peers).
func New() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cluster",
		Short: "Inspect and manage the cluster",
	}
	cmd.AddCommand(newClusterPeersCmd())
	return cmd
}

func newClusterPeersCmd() *cobra.Command {
	c := &cobra.Command{
		Use:   "peers",
		Short: "List live cluster peers",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			client, err := cli.AdminClient(cmd.Context(), cmd)
			if err != nil {
				return err
			}
			peers, err := client.Peers(cmd.Context())
			if err != nil {
				return fmt.Errorf("cluster peers: %w", err)
			}
			format, err := cli.OutputFormat(cmd)
			if err != nil {
				return err
			}
			if format == cli.FormatJSON {
				out, err := json.MarshalIndent(peers, "", "  ")
				if err != nil {
					return fmt.Errorf("marshal peers: %w", err)
				}
				_, err = fmt.Fprintln(cmd.OutOrStdout(), string(out))
				return err
			}
			for _, p := range peers {
				line := fmt.Sprintf("%s\t%s\t%s\t%s\n",
					p.Name, p.Addr, p.Version, p.JoinedAt.Format("2006-01-02 15:04:05"))
				if _, err := fmt.Fprint(cmd.OutOrStdout(), line); err != nil {
					return err
				}
			}
			return nil
		},
	}
	return c
}

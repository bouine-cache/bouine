package purge

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// New returns the purge command: exact-key invalidation, fanned out
// over the selected remotes.
func New() *cobra.Command {
	c := &cobra.Command{
		Use:   "purge <url>",
		Short: "Purge a URL from the cache",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return cli.RunInvalidation(cmd, "purge "+args[0], func(c *bouineapi.Client) (cli.ClosureResult, error) {
				res, err := c.Purge(cmd.Context(), args[0])
				if err != nil {
					return cli.ClosureResult{}, err
				}
				return cli.ClosureResult{Text: res.Status, Payload: res}, nil
			})
		},
	}
	return c
}

// NewBan returns the ban command: predicate-based lazy invalidation.
func NewBan() *cobra.Command {
	c := &cobra.Command{
		Use:   "ban <predicate>",
		Short: "Ban cache entries matching a predicate",
		Long: "ban issues a predicate-based invalidation. " +
			"Example: bouine ban host_regex=example.com path_regex=^/api",
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			expr := api.BanExpr{}
			for _, a := range args {
				k, v, ok := strings.Cut(a, "=")
				if !ok {
					return fmt.Errorf("invalid predicate %q (expected key=value)", a)
				}
				switch k {
				case "host_regex":
					expr.HostRegex = v
				case "path_regex":
					expr.PathRegex = v
				case "surrogate_key":
					expr.SurrogateKey = v
				default:
					return fmt.Errorf("unknown predicate key %q", k)
				}
			}
			return cli.RunInvalidation(cmd, "ban "+strings.Join(args, " "), func(c *bouineapi.Client) (cli.ClosureResult, error) {
				res, err := c.Ban(cmd.Context(), expr)
				if err != nil {
					return cli.ClosureResult{}, err
				}
				return cli.ClosureResult{Text: fmt.Sprintf("%s (count: %d)", res.Status, res.Count), Payload: res}, nil
			})
		},
	}
	return c
}

// NewRefresh returns the refresh command: soft purge that triggers
// revalidation on next access.
func NewRefresh() *cobra.Command {
	var surrogateKey string
	c := &cobra.Command{
		Use:   "refresh <url>",
		Short: "Soft-purge a URL or surrogate key (mark stale, revalidate on next request)",
		Long: "refresh soft-purges one URL, or every cached object carrying a " +
			"surrogate key with --surrogate-key (e.g. a Surrogate-Key / Cache-Tag value). " +
			"Exactly one of the positional URL or --surrogate-key must be given.",
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			plan := "refresh " + surrogateKey
			if surrogateKey == "" {
				if len(args) != 1 {
					return fmt.Errorf("provide a URL or --surrogate-key")
				}
				plan = "refresh " + args[0]
				if len(args) > 0 && surrogateKey != "" {
					return fmt.Errorf("url and --surrogate-key are mutually exclusive")
				}
			}
			return cli.RunInvalidation(cmd, plan, func(c *bouineapi.Client) (cli.ClosureResult, error) {
				var (
					res cli.ClosureResult
					err error
				)
				if surrogateKey != "" {
					r, e := c.RefreshSurrogate(cmd.Context(), surrogateKey)
					res, err = cli.ClosureResult{Text: fmt.Sprintf("%s (count: %d)", r.Status, r.Count), Payload: r}, e
				} else {
					r, e := c.Refresh(cmd.Context(), args[0])
					res, err = cli.ClosureResult{Text: r.Status, Payload: r}, e
				}
				if err != nil {
					return cli.ClosureResult{}, err
				}
				return res, nil
			})
		},
	}
	c.Flags().StringVar(&surrogateKey, "surrogate-key", "", "soft-purge every object carrying this surrogate key")
	return c
}

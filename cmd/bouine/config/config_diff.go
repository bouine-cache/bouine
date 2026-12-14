package config

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/cmd/bouine/internal/configdiff"
	bouinecfg "github.com/bouine-cache/bouine/internal/config"
)

// runConfigFileDiff previews a deploy: both files go through
// bouinecfg.Load (so defaults are filled and both sides are validated),
// then every differing leaf is reported with its YAML path.
func runConfigFileDiff(cmd *cobra.Command, pathA, pathB string) error {
	a, err := bouinecfg.Load(pathA)
	if err != nil {
		return fmt.Errorf("%s: %w", pathA, err)
	}
	b, err := bouinecfg.Load(pathB)
	if err != nil {
		return fmt.Errorf("%s: %w", pathB, err)
	}
	rows := configdiff.Configs(a, b)
	return cli.PrintResult(cmd, renderConfigDiffRows(rows), rows)
}

func renderConfigDiffRows(rows []configdiff.Row) string {
	if len(rows) == 0 {
		return "no differences"
	}
	lines := make([]string, 0, len(rows))
	for _, r := range rows {
		lines = append(lines, fmt.Sprintf("%s: %s -> %s", r.Path, r.A, r.B))
	}
	return strings.Join(lines, "\n")
}

package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

func newStatusCmd() *cobra.Command {
	var node, watch bool
	var interval time.Duration

	c := &cobra.Command{
		Use:   "status",
		Short: "Cluster overview: cache, origins, cluster, insights",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if interval <= 0 {
				return fmt.Errorf("--interval must be positive, got %s", interval)
			}
			// Ctrl-C must exit the watch loop cleanly: cancel the
			// command context on SIGINT so the in-flight fetch aborts
			// and no partial frame is written.
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			return runStatus(ctx, cmd, node, watch, interval)
		},
	}
	c.Flags().BoolVar(&node, "node", false,
		"report the answering node only; the default aggregates peer stats (one peer-metrics round-trip) so a load-balanced admin Service yields one cluster view (issue #971)")
	// --cluster was released in #813 as the opt-IN to the aggregate;
	// the aggregate is now the default (issue #971). Keep the flag as a
	// deprecated no-op for one release so existing scripts keep working.
	c.Flags().Bool("cluster", false, "deprecated: the cluster aggregate is now the default; use --node for the node-local report")
	_ = c.Flags().MarkDeprecated("cluster", "the cluster aggregate is now the default; use --node for the node-local report")
	c.Flags().BoolVar(&watch, "watch", false,
		"keep rendering until interrupted")
	c.Flags().DurationVar(&interval, "interval", 2*time.Second,
		"watch poll interval")
	return c
}

// runStatus fetches one status document and renders it; --watch loops
// on a ticker. Each frame is rendered whole (buffered) so an
// interrupted frame never leaves partial output.
func runStatus(ctx context.Context, cmd *cobra.Command, node, watch bool, interval time.Duration) error {
	format, err := cli.OutputFormat(cmd)
	if err != nil {
		return err
	}
	client, err := cli.AdminClient(cmd)
	if err != nil {
		return err
	}
	// Terminal routing (issue #813): on a TTY, a one-shot prints the
	// styled frame inline and --watch runs the fullscreen alternate-
	// screen TUI. Piped output and --format json keep the line-based
	// rendering so scripts never see escape sequences.
	if format == cli.FormatText && statusIsTTY(os.Stdout.Fd()) {
		if watch {
			return runStatusTUI(ctx, client, node, interval)
		}
		report, err := client.Status(ctx, node)
		if err != nil {
			return err
		}
		return renderInlineFrame(cmd.OutOrStdout(), report, inlineWidth())
	}
	render := func() error {
		return printStatusReport(ctx, cmd, client, format, node)
	}
	if !watch {
		return render()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	if err := render(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := render(); err != nil {
				return err
			}
		}
	}
}

// printStatusReport fetches the status document once and renders it in
// the line-based format (text or JSON) — the non-TTY path shared by
// one-shot output and the --watch loop.
func printStatusReport(ctx context.Context, cmd *cobra.Command, client *bouineapi.Client, format string, node bool) error {
	report, err := client.Status(ctx, node)
	if err != nil {
		return err
	}
	if format == cli.FormatJSON {
		out, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal status: %w", err)
		}
		_, err = fmt.Fprintln(cmd.OutOrStdout(), string(out))
		return err
	}
	var b strings.Builder
	renderStatusText(&b, report)
	_, err = fmt.Fprint(cmd.OutOrStdout(), b.String())
	return err
}

// renderStatusText writes the five sections (node, cache, origins,
// cluster, insights) as plain text. Split from renderStatusTier and
// friends so each stays under the 80-line function budget.
func renderStatusText(b *strings.Builder, r *bouineapi.StatusReport) {
	fmt.Fprintf(b, "node     %s  version %s  uptime %s",
		r.Node.Name, r.Node.Version, formatUptime(r.Node.UptimeSec))
	if !r.Node.Ready {
		b.WriteString("  NOT-READY")
	}
	b.WriteString("\n")

	fmt.Fprintf(b, "cache\n    hit ratio %.1f%%  (%d hits / %d misses)  evictions %d\n",
		r.Cache.HitRatio*100, r.Cache.Hits, r.Cache.Misses, r.Cache.Evictions)
	renderTierLine(b, "hot", r.Cache.Hot)
	renderTierLine(b, "warm", r.Cache.Warm)
	// The cluster-aggregated cache section (issue #971) rides beside
	// the node-local one; the local section above is unchanged.
	if r.CacheCluster != nil {
		cc := r.CacheCluster
		fmt.Fprintf(b, "    cluster: hit ratio %.1f%%  (%d hits / %d misses)  evictions %d over %d peers",
			cc.HitRatio*100, cc.Hits, cc.Misses, cc.Evictions, len(cc.Peers))
		if cc.Partial {
			b.WriteString("  PARTIAL (stale or unreachable peers)")
		}
		b.WriteString("\n")
		renderTierLine(b, "hot*", cc.Hot)
		renderTierLine(b, "warm*", cc.Warm)
	}

	if len(r.Origins) > 0 {
		renderOriginsText(b, r)
	}

	b.WriteString("cluster\n")
	fmt.Fprintf(b, "    peer-fetch %d hits / %d misses  avg %.1fms\n",
		r.Cluster.PeerFetch.Hits, r.Cluster.PeerFetch.Misses, r.Cluster.PeerFetch.AvgLatencyMs)
	if len(r.Cluster.Peers) > 0 {
		for _, p := range r.Cluster.Peers {
			state := "live"
			if p.Stale {
				state = "stale"
			}
			line := fmt.Sprintf("    %s  %s  %s", p.Name, state, p.Version)
			if p.Requests > 0 {
				line = fmt.Sprintf("    %s  %s  %s  %d req  %.1f%% hit",
					p.Name, state, p.Version, p.Requests, hitPct(p))
			}
			b.WriteString(line)
			b.WriteString("\n")
		}
	} else {
		b.WriteString("    no peers (single node)\n")
	}

	if len(r.Insights) > 0 {
		b.WriteString("insights\n")
		head := make([]string, len(r.Insights))
		maxw := 0
		for i, ins := range r.Insights {
			head[i] = fmt.Sprintf("[%s] %s", strings.ToLower(ins.Severity), ins.Title)
			if w := lipgloss.Width(head[i]); w > maxw {
				maxw = w
			}
		}
		for i, ins := range r.Insights {
			line := "  " + head[i]
			if ins.Action != "" {
				line += strings.Repeat(" ", maxw-lipgloss.Width(head[i])) + " - " + ins.Action
			}
			b.WriteString(line)
			b.WriteString("\n")
		}
	} else {
		b.WriteString("insights none\n")
	}
}

func renderTierLine(b *strings.Builder, name string, t bouineapi.StatusTier) {
	line := fmt.Sprintf("    %s: %d entries, %s", name, t.Entries, humanBytes(t.Bytes))
	if t.MaxBytes > 0 {
		line += fmt.Sprintf(" / %s (%.1f%%)", humanBytes(t.MaxBytes), float64(t.Bytes)/float64(t.MaxBytes)*100)
	}
	if t.DiskBytes > 0 {
		line += fmt.Sprintf("  disk %s", humanBytes(t.DiskBytes))
	}
	b.WriteString(line + "\n")
}

// renderOriginsText writes the origins section with the two-pass
// last-change column alignment: collect the rows, measure the widest
// head, then emit. Split from renderStatusText so both stay under
// the complexity budget.
func renderOriginsText(b *strings.Builder, r *bouineapi.StatusReport) {
	b.WriteString("origins\n")
	type originRow struct{ head, change string }
	var rows []originRow
	maxw := 0
	for _, pool := range r.Origins {
		for _, t := range pool.Targets {
			state := "healthy"
			if !t.Healthy {
				state = "SICK"
			}
			head := fmt.Sprintf("    %s/%s  %s", pool.Name, t.Addr, state)
			if cs := targetCounterSignals(t); cs != "" {
				head += "  " + cs
			}
			if w := lipgloss.Width(head); w > maxw {
				maxw = w
			}
			rows = append(rows, originRow{head: head, change: statusRelTime(r, t.LastChange)})
		}
	}
	for _, row := range rows {
		fmt.Fprintf(b, "%s%s  last change %s\n",
			row.head, strings.Repeat(" ", maxw-lipgloss.Width(row.head)), row.change)
	}
}

func hitPct(p bouineapi.StatusPeer) float64 {
	if p.Requests == 0 {
		return 0
	}
	return float64(p.Hits) / float64(p.Requests) * 100
}

func formatUptime(sec int64) string {
	d := time.Duration(sec) * time.Second
	if d < time.Minute {
		return d.Truncate(time.Second).String()
	}
	if d < time.Hour {
		return d.Truncate(time.Minute).String()
	}
	return d.Truncate(time.Hour).String()
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%dB", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f%ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

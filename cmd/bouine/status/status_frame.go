package status

import (
	"fmt"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/view"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// frameMeta carries the options that differ between the fullscreen TUI and the inline frame.
type frameMeta struct {
	fetchEr  error
	node     bool
	keys     bool
	interval time.Duration
	width    int
}

// renderStatusFrame renders the whole status document as a styled plain-text frame.
// Pure — same inputs give the same bytes — so TUI and inline share one layout.
func renderStatusFrame(p view.Palette, r *bouineapi.StatusReport, prev *bouineapi.StatusReport, meta frameMeta) string {
	width := meta.width
	if width < 40 {
		width = 40
	}
	var b strings.Builder
	b.WriteString(statusHeader(p, r, meta, width))
	b.WriteString(statusCacheSection(p, r, prev, meta))
	b.WriteString(statusOriginsSection(p, r, width))
	b.WriteString(statusClusterSection(p, r, width))
	b.WriteString(statusInsightsSection(p, r, width))
	if meta.keys {
		b.WriteString("\n" + p.Dim.Render(strings.Repeat("─", width-2)) + "\n")
		nodeState := "off"
		if meta.node {
			nodeState = "on"
		}
		b.WriteString(p.Dim.Render(fmt.Sprintf(
			" q quit · r refresh · c node (%s) · Ctrl-C quit", nodeState)))
	}
	return b.String()
}

func statusHeader(p view.Palette, r *bouineapi.StatusReport, meta frameMeta, width int) string {
	var b strings.Builder
	ready := p.Healthy.Render("READY")
	if !r.Node.Ready {
		ready = p.Sick.Render("NOT-READY")
	}
	fmt.Fprintf(&b, " %s  %s  up %s  %s",
		p.Title.Render(r.Node.Name), r.Node.Version, formatUptime(r.Node.UptimeSec), ready)
	if meta.node {
		b.WriteString(p.Dim.Render(fmt.Sprintf("  every %s · node on", meta.interval)))
	} else if meta.interval > 0 {
		b.WriteString(p.Dim.Render(fmt.Sprintf("  every %s", meta.interval)))
	}
	if meta.fetchEr != nil {
		b.WriteString("\n " + p.Sick.Render("fetch error: "+meta.fetchEr.Error()))
	}
	b.WriteString("\n" + p.Dim.Render(strings.Repeat("─", width-2)) + "\n")
	return b.String()
}

func statusCacheSection(p view.Palette, r *bouineapi.StatusReport, prev *bouineapi.StatusReport, meta frameMeta) string {
	var b strings.Builder
	b.WriteString(" CACHE\n")
	drift := ""
	if prev != nil && meta.interval > 0 {
		deltaReq := (r.Cache.Hits + r.Cache.Misses) - (prev.Cache.Hits + prev.Cache.Misses)
		rate := float64(deltaReq) / meta.interval.Seconds()
		driftPoints := (r.Cache.HitRatio - prev.Cache.HitRatio) * 100
		drift = fmt.Sprintf("  %s/s  %+.1f%% drift", humanCount(rate), driftPoints)
	}
	fmt.Fprintf(&b, "    hit %s  %s hits / %s misses%s  evictions %s\n",
		humanPct(r.Cache.HitRatio), humanCount(float64(r.Cache.Hits)),
		humanCount(float64(r.Cache.Misses)), drift, humanCount(float64(r.Cache.Evictions)))
	b.WriteString(renderTierBar(p, "hot", r.Cache.Hot))
	b.WriteString(renderTierBar(p, "warm", r.Cache.Warm))
	return b.String()
}

// renderTierBar renders one tier's fill bar, names padded so hot/warm bars align; an
// unbudgeted tier (MaxBytes 0) renders an empty "unlimited" bar — a full bar would misread.
func renderTierBar(p view.Palette, name string, t bouineapi.StatusTier) string {
	var b strings.Builder
	fmt.Fprintf(&b, "    %-4s ", name)
	frac := 0.0
	detail := fmt.Sprintf(" %s", view.HumanBytes(t.Bytes))
	if t.MaxBytes > 0 {
		frac = float64(t.Bytes) / float64(t.MaxBytes)
		detail += fmt.Sprintf(" / %s (%s)", view.HumanBytes(t.MaxBytes), humanPct(frac))
	} else {
		detail += " / unlimited"
	}
	b.WriteString(renderBar(p, frac, 20))
	if t.DiskBytes > 0 {
		detail += fmt.Sprintf("  disk %s", view.HumanBytes(t.DiskBytes))
	}
	b.WriteString(p.Dim.Render(detail))
	b.WriteString("\n")
	return b.String()
}

func renderBar(p view.Palette, frac float64, width int) string {
	if frac < 0 {
		frac = 0
	}
	if frac > 1 {
		frac = 1
	}
	fill := int(frac * float64(width))
	return p.BarFill.Render(strings.Repeat("█", fill)) + p.BarEmpty.Render(strings.Repeat("░", width-fill))
}

func statusOriginsSection(p view.Palette, r *bouineapi.StatusReport, width int) string {
	if len(r.Origins) == 0 {
		return ""
	}
	type originRow struct{ head, change string }
	rows := make([]originRow, 0, len(r.Origins))
	maxw := 0
	for _, pool := range r.Origins {
		for _, t := range pool.Targets {
			state := p.Healthy.Render("healthy")
			if !t.Healthy {
				state = p.Sick.Render("SICK")
			}
			head := fmt.Sprintf("   %s/%s  %s", pool.Name, t.Addr, state)
			if cs := targetCounterSignals(t); cs != "" {
				head += "  " + cs
			}
			if w := lipgloss.Width(head); w > maxw {
				maxw = w
			}
			rows = append(rows, originRow{head: head, change: statusRelTime(r, t.LastChange)})
		}
	}
	var b strings.Builder
	b.WriteString(" ORIGINS\n")
	for _, row := range rows {
		line := row.head + strings.Repeat(" ", maxw-lipgloss.Width(row.head)) +
			"  last change " + row.change
		b.WriteString(truncateLine(p, line, width))
		b.WriteString("\n")
	}
	return b.String()
}

// targetCounterSignals renders a target's non-zero health counters (streaks since
// the last health transition, not totals); zero counters stay hidden.
func targetCounterSignals(t bouineapi.StatusTarget) string {
	var parts []string
	if t.PassiveErrors > 0 {
		parts = append(parts, fmt.Sprintf("passive errors %d", t.PassiveErrors))
	}
	if t.ProbeErrors > 0 {
		parts = append(parts, fmt.Sprintf("probe errors %d", t.ProbeErrors))
	}
	if t.ProbeSuccesses > 0 {
		parts = append(parts, fmt.Sprintf("probe streak %d", t.ProbeSuccesses))
	}
	return strings.Join(parts, "  ")
}

// statusRelTime renders a report timestamp as a short relative string ("42m ago",
// "never" when empty), anchored to the server clock so client skew cannot distort ages.
func statusRelTime(r *bouineapi.StatusReport, ts string) string {
	if ts == "" {
		return "never"
	}
	stamped, err := time.Parse(time.RFC3339, ts)
	if err != nil {
		return ts
	}
	now := time.Now()
	if started, perr := time.Parse(time.RFC3339, r.Node.StartedAt); perr == nil {
		now = started.Add(time.Duration(r.Node.UptimeSec) * time.Second)
	}
	d := now.Sub(stamped)
	switch {
	case d < time.Minute:
		return "just now"
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	}
}

func statusClusterSection(p view.Palette, r *bouineapi.StatusReport, width int) string {
	var b strings.Builder
	b.WriteString(" CLUSTER\n")
	fmt.Fprintf(&b, "    peer-fetch %s hits / %s misses  avg %.1fms\n",
		humanCount(float64(r.Cluster.PeerFetch.Hits)),
		humanCount(float64(r.Cluster.PeerFetch.Misses)),
		r.Cluster.PeerFetch.AvgLatencyMs)
	if len(r.Cluster.Peers) == 0 {
		b.WriteString("    no peers (single node)\n")
		return b.String()
	}
	for _, peer := range r.Cluster.Peers {
		state := "live"
		style := p.Healthy
		if peer.Stale {
			state = "stale"
			style = p.Stale
		}
		line := fmt.Sprintf("    %s  %s  %s", peer.Name, style.Render(state), peer.Version)
		if peer.Requests > 0 {
			line = fmt.Sprintf("    %s  %s  %s  %s req  %s hit",
				peer.Name, style.Render(state), peer.Version,
				humanCount(float64(peer.Requests)), humanPct(hitPeerRatio(peer)))
		}
		b.WriteString(truncateLine(p, line, width))
		b.WriteString("\n")
	}
	return b.String()
}

// statusInsightsSection renders insights, padding heads to the widest so actions align.
func statusInsightsSection(p view.Palette, r *bouineapi.StatusReport, width int) string {
	if len(r.Insights) == 0 {
		return " INSIGHTS  none\n"
	}
	head := make([]string, len(r.Insights))
	maxw := 0
	for i, ins := range r.Insights {
		head[i] = fmt.Sprintf("%s %s",
			severityStyle(p, ins.Severity).Render(
				fmt.Sprintf("[%s]", strings.ToLower(ins.Severity))),
			ins.Title)
		if w := lipgloss.Width(head[i]); w > maxw {
			maxw = w
		}
	}
	var b strings.Builder
	b.WriteString(" INSIGHTS\n")
	for i, ins := range r.Insights {
		line := "   " + head[i]
		if ins.Action != "" {
			line += strings.Repeat(" ", maxw-lipgloss.Width(head[i])) + " - " + ins.Action
		}
		b.WriteString(truncateLine(p, line, width))
		b.WriteString("\n")
	}
	return b.String()
}

func severityStyle(p view.Palette, severity string) lipgloss.Style {
	switch strings.ToLower(severity) {
	case "high":
		return p.High
	case "medium", "med":
		return p.Med
	default:
		return p.Low
	}
}

func hitPeerRatio(p bouineapi.StatusPeer) float64 {
	if p.Requests == 0 {
		return 0
	}
	return float64(p.Hits) / float64(p.Requests)
}

func truncateLine(p view.Palette, line string, width int) string {
	if lipgloss.Width(line) <= width {
		return line
	}
	return p.Dim.MaxWidth(width).Render(line)
}

func humanPct(frac float64) string {
	return fmt.Sprintf("%.1f%%", frac*100)
}

func humanCount(n float64) string {
	switch {
	case n >= 1_000_000:
		return fmt.Sprintf("%.1fM", n/1_000_000)
	case n >= 10_000:
		return fmt.Sprintf("%.0fk", n/1_000)
	case n >= 1_000:
		return fmt.Sprintf("%.1fk", n/1_000)
	default:
		return fmt.Sprintf("%.0f", n)
	}
}

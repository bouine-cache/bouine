package serve

import (
	"context"
	"sort"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/dashboard/insights"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/origin"
)

// statusFn builds GET /v1/status (issue #813): node=false is the cluster view
// via one fan-out (issue #971); node=true is node-local, never peer-dependent.
// The fan-out orchestration stays here: the dashboard aggregator is off-limits
// to the admin layer; the builders live there.
func (e *engine) statusFn(rs *runState, dash *dashboard.Handler) func(ctx context.Context, node bool) admin.StatusReport {
	return func(ctx context.Context, node bool) admin.StatusReport {
		cluster := !node && dash != nil
		var merged observability.MetricsSummary
		var peerResults []dashboard.PeerResult
		var statusInsights []admin.StatusInsight
		switch {
		case cluster:
			merged, peerResults = dash.ClusterSnapshot(ctx)
			statusInsights = statusInsightsFrom(dash.ClusterInsights(ctx, merged, peerResults))
		case dash != nil:
			statusInsights = statusInsightsFrom(dash.LocalInsightSnapshot(ctx))
		}
		report := admin.StatusReport{
			Node:     admin.StatusNodeFor(e.daemonState(rs)),
			Cache:    admin.StatusCacheFor(e.daemonState(rs)),
			Origins:  statusOrigins(rs.pools),
			Cluster:  admin.StatusClusterFor(e.daemonState(rs), peerSamples(peerResults), cluster),
			Insights: statusInsights,
		}
		// Standalone fan-out would duplicate the local Cache section; attach only when >1 peer answered.
		if cluster && len(peerResults) > 1 {
			report.CacheCluster = admin.StatusCacheClusterFor(e.daemonState(rs), peerSamples(peerResults))
		}
		return report
	}
}

// peerSamples converts the dashboard fan-out rows for the admin builders.
func peerSamples(peers []dashboard.PeerResult) []admin.PeerSample {
	out := make([]admin.PeerSample, len(peers))
	for i, pr := range peers {
		out[i] = admin.PeerSample{NodeName: pr.NodeName, Stale: pr.Stale, Err: pr.Err, Summary: pr.Summary}
	}
	return out
}

// statusOrigins snapshots every pool; AdminOverride is reserved and reports "none".
func statusOrigins(pools map[string]*origin.Pool) []admin.StatusPool {
	if len(pools) == 0 {
		return nil
	}
	out := make([]admin.StatusPool, 0, len(pools))
	for name, p := range pools {
		targets := p.Targets()
		pool := admin.StatusPool{
			Name:    name,
			Targets: make([]admin.StatusTarget, len(targets)),
		}
		for i, t := range targets {
			pool.Targets[i] = admin.StatusTarget{
				Addr:              t.Addr,
				Healthy:           t.Healthy,
				AdminOverride:     "none",
				PassiveErrors:     t.PassiveErrors,
				ProbeErrors:       t.ProbeErrors,
				ProbeSuccesses:    t.ProbeSuccesses,
				ConsecutiveErrors: t.ConsecutiveErrors,
				LastChange:        admin.FormatStatusTime(t.LastChangeUnixNano),
			}
		}
		out = append(out, pool)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// statusInsightsFrom maps dashboard insights (same rules it renders) to the wire shape.
func statusInsightsFrom(raw []insights.Insight) []admin.StatusInsight {
	out := make([]admin.StatusInsight, len(raw))
	for i, r := range raw {
		out[i] = admin.StatusInsight{
			ID:       r.ID,
			Severity: string(r.Severity),
			Category: string(r.Category),
			Title:    r.Title,
			Detail:   r.Detail,
			Evidence: r.Evidence,
			Action:   r.Action,
			Routes:   r.Routes,
		}
	}
	return out
}

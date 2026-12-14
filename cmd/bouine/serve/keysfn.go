package serve

import (
	"context"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/observability"
)

// keysFindFn builds the /v1/keys/find provider (issue #816) over the admin builder.
func (e *engine) keysFindFn(rs *runState) func(ctx context.Context, rawURL string, peer bool) (admin.KeysFindResult, error) {
	return func(ctx context.Context, rawURL string, peer bool) (admin.KeysFindResult, error) {
		return admin.KeysFind(e.daemonState(rs), ctx, rawURL, peer)
	}
}

// keysTopFn builds /v1/keys/top and /recent (issue #816): a sampled ring traffic
// view; default merges peer rings via one fan-out (issue #971), node=true local.
// The fan-out branch stays here: the dashboard aggregator is off-limits to admin.
func (e *engine) keysTopFn(rs *runState, dash *dashboard.Handler) func(ctx context.Context, kind, class string, limit int, node bool) admin.KeysTopResult {
	return func(ctx context.Context, kind, class string, limit int, node bool) admin.KeysTopResult {
		result := admin.KeysTopResult{
			Kind:       kind,
			Class:      class,
			Limit:      limit,
			SampleRate: rs.rings.URL.SampleRate(),
			Node:       rs.rings.NodeName,
			Entries:    make([]admin.KeysTopEntry, 0),
		}
		var entries []observability.URLTopStat
		switch {
		case !node && dash != nil:
			entries = keysTopClusterEntries(ctx, dash, kind, class, limit, &result)
			// Standalone fan-out: drop cluster labels, same convention as status cache_cluster.
			if len(result.Peers) > 1 {
				result.Cluster = true
			} else {
				result.Partial = false
				result.Peers = nil
			}
		case kind == "recent":
			entries = rs.rings.URL.RecentURLs(limit, class)
		default:
			entries = rs.rings.URL.TopURLs(limit, class)
		}
		result.Entries = admin.KeysTopEntries(entries)
		return result
	}
}

// keysTopClusterEntries merges per-peer URL stats from one fan-out; stale/missing
// peers mark it partial (issue #971); differing per-peer sample rates make it approximate.
func keysTopClusterEntries(ctx context.Context, dash *dashboard.Handler, kind, class string, limit int, result *admin.KeysTopResult) []observability.URLTopStat {
	peers := dash.ClusterMetricsSnapshot(ctx)
	summaries := make([]observability.MetricsSummary, 0, len(peers))
	for _, pr := range peers {
		summaries = append(summaries, pr.Summary)
		result.Peers = append(result.Peers, admin.PeerCoverage{Name: pr.NodeName, Stale: pr.Stale})
		if pr.Stale || pr.Err != nil {
			result.Partial = true
		}
	}
	merged := observability.MergeSummaries(summaries)
	if kind == "recent" {
		return observability.RecentURLStats(merged.URLStats, limit, class)
	}
	return observability.TopURLStats(merged.URLStats, limit, class)
}

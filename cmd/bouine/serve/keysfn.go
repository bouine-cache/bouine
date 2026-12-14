package serve

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/observability"
)

// keysFindFn builds GET /v1/keys/find (issue #816): compute the URL's key as the
// data plane does, then a side-effect-free probe; peer=true also queries the owner.
func (e *engine) keysFindFn(rs *runState) func(ctx context.Context, rawURL string, peer bool) (admin.KeysFindResult, error) {
	return func(ctx context.Context, rawURL string, peer bool) (admin.KeysFindResult, error) {
		label, handler, policy := routeForURL(rs, rawURL)
		key := cache.BuildKeyFromURL(rawURL, policy)
		if key.IsZero() {
			return admin.KeysFindResult{}, fmt.Errorf("unparseable url %q", rawURL)
		}
		result := admin.KeysFindResult{
			URL:         rawURL,
			KeyHex:      key.Hex(),
			Route:       label,
			QueryPolicy: policy.QuerySummary(),
			Node:        rs.rings.NodeName,
		}
		if u, err := url.Parse(rawURL); err == nil {
			result.Host = u.Host
			result.Path = u.Path
		}
		result.Local, _ = rs.store.Probe(key)
		if !result.Local.Present {
			result.AbsentReason = "no_entry"
		}
		if handler != nil {
			result.Variants = handler.VariantCount(key)
		}
		if rs.clusterNode != nil {
			if owner := rs.clusterNode.Owner(key); owner.Name != "" {
				ownerCopy := owner
				result.Owner = &ownerCopy
				if peer && rs.peerFetcher != nil && !rs.clusterNode.IsLocal(key) {
					st, err := rs.peerFetcher.QueryKeyState(ctx, owner, key)
					switch {
					case err != nil:
						result.OwnerError = err.Error()
					default:
						result.OwnerState = &st
					}
				}
			}
		}
		return result, nil
	}
}

// keysTopFn builds /v1/keys/top and /recent (issue #816): a sampled ring traffic
// view; default merges peer rings via one fan-out (issue #971), node=true local.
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
		result.Entries = keysTopEntries(entries)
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

// keysTopEntries converts ring rows into the wire listing entries.
func keysTopEntries(entries []observability.URLTopStat) []admin.KeysTopEntry {
	out := make([]admin.KeysTopEntry, 0, len(entries))
	for _, st := range entries {
		entry := admin.KeysTopEntry{
			Prefix:      st.Prefix,
			Route:       st.Route,
			Requests:    st.Requests,
			Misses:      st.Misses,
			Stale:       st.Stale,
			Revalidated: st.Revalidated,
			Bypass:      st.Bypass,
		}
		if !st.LastSeen.IsZero() {
			entry.LastSeen = st.LastSeen.UTC().Format(time.RFC3339)
		}
		out = append(out, entry)
	}
	return out
}

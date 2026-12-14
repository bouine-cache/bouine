package serve

import (
	"context"
	"sort"
	"time"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/dashboard/insights"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/origin"
)

// statusFn builds the GET /v1/status document (issue #813) for the
// admin server. The default (node=false, issue #971) is the cluster
// view: ONE peer-metrics fan-out through the dashboard aggregator
// fills the per-peer request counters, the cluster insight
// evaluation, and the aggregated cache section from the same snapshot,
// so a load-balanced admin Service yields one deterministic report in
// one round-trip. node=true serves node-local data only: no peer
// fan-out, so a node's status never depends on peer reachability.
func (e *engine) statusFn(rs *runState, dash *dashboard.Handler) func(ctx context.Context, node bool) admin.StatusReport {
	return func(ctx context.Context, node bool) admin.StatusReport {
		cluster := !node && dash != nil
		var merged observability.MetricsSummary
		var peerResults []dashboard.PeerResult
		var insights []admin.StatusInsight
		switch {
		case cluster:
			merged, peerResults = dash.ClusterSnapshot(ctx)
			insights = statusInsightsFrom(dash.ClusterInsights(ctx, merged, peerResults))
		case dash != nil:
			insights = statusInsightsFrom(dash.LocalInsightSnapshot(ctx))
		}
		report := admin.StatusReport{
			Node:     e.statusNode(rs),
			Cache:    e.statusCache(rs),
			Origins:  statusOrigins(rs.pools),
			Cluster:  e.statusCluster(rs, peerResults, cluster),
			Insights: insights,
		}
		// On a standalone node the fan-out covers only this node, so
		// the aggregate would duplicate the local Cache section; it
		// is attached only when more than one peer contributed.
		if cluster && len(peerResults) > 1 {
			report.CacheCluster = e.statusCacheCluster(peerResults)
		}
		return report
	}
}

func (e *engine) statusNode(rs *runState) admin.StatusNode {
	node := admin.StatusNode{
		Name:      rs.rings.NodeName,
		Version:   buildinfo.Version,
		Commit:    buildinfo.Commit,
		StartedAt: admin.FormatStatusTime(e.startTime.UnixNano()),
		UptimeSec: int64(time.Since(e.startTime).Seconds()),
		Ready:     rs.seq.IsReady(),
	}
	if snap := rs.snapshot.Load(); snap != nil {
		node.ConfigGen = snap.gen
	}
	return node
}

func (e *engine) statusCache(rs *runState) admin.StatusCache {
	st := rs.store.Stats()
	var ratio float64
	if total := st.Hits + st.Misses; total > 0 {
		ratio = float64(st.Hits) / float64(total)
	}
	return admin.StatusCache{
		Hits:      st.Hits,
		Misses:    st.Misses,
		HitRatio:  ratio,
		Evictions: st.Evictions,
		Hot: admin.StatusTier{
			Entries:  st.HotEntries,
			Bytes:    st.HotBytes,
			MaxBytes: e.cfg.Storage.HotMaxBytes.Bytes(),
		},
		Warm: admin.StatusTier{
			Entries:   st.WarmEntries,
			Bytes:     st.WarmBytes,
			MaxBytes:  e.cfg.Storage.WarmMaxBytes.Bytes(),
			DiskBytes: st.WarmDiskBytes,
		},
	}
}

// statusCacheCluster builds the cluster-aggregated cache section
// (issue #971): the sum of the cumulative store stats (entries/bytes
// per tier, hits/misses/evictions since boot) across every peer's
// summary, including last-known summaries of peers that did not answer
// live (same semantics as the keys default cluster merge). The local Cache
// section is untouched — it stays the node-local view — and the
// ring-window counters are a different number, never mixed in here.
// A peer that was unreachable or too old to report store stats marks
// the section partial instead of being silently dropped.
func (e *engine) statusCacheCluster(peers []dashboard.PeerResult) *admin.StatusCacheCluster {
	if len(peers) == 0 {
		return nil
	}
	agg := &admin.StatusCacheCluster{}
	for _, pr := range peers {
		agg.Peers = append(agg.Peers, admin.PeerCoverage{Name: pr.NodeName, Stale: pr.Stale})
		if pr.Stale || pr.Err != nil || pr.Summary.Store == nil {
			// Stale peers still contribute their last-known summary
			// (when it carries store stats); the section is marked
			// partial so the staleness is never silent.
			agg.Partial = true
			if pr.Summary.Store == nil {
				continue
			}
		}
		st := pr.Summary.Store
		agg.Hits += st.Hits
		agg.Misses += st.Misses
		agg.Evictions += st.Evictions
		agg.Hot.Entries += st.HotEntries
		agg.Hot.Bytes += st.HotBytes
		agg.Warm.Entries += st.WarmEntries
		agg.Warm.Bytes += st.WarmBytes
		agg.Warm.DiskBytes += st.WarmDiskBytes
	}
	if total := agg.Hits + agg.Misses; total > 0 {
		agg.HitRatio = float64(agg.Hits) / float64(total)
	}
	// Tier budgets come from local config; the fleet is expected to
	// run one config (config reload fans out), so the local budget is
	// the fleet's budget.
	agg.Hot.MaxBytes = e.cfg.Storage.HotMaxBytes.Bytes()
	agg.Warm.MaxBytes = e.cfg.Storage.WarmMaxBytes.Bytes()
	return agg
}

// statusOrigins snapshots every upstream pool. AdminOverride is the
// reserved field for the future drain/restore write op and reports
// "none" until that lands.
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

// statusCluster builds the cluster section. Node-local mode
// (node=true, or no fan-out) lists peer identity only; the cluster
// default joins that identity with the one round-trip peer-metrics counters
// (requests/hits/misses over the ring window, from each peer's
// /v1/peer/metrics). peerResults is the shared fan-out result so the
// cache aggregate (issue #971) does not pay a second round-trip.
func (e *engine) statusCluster(rs *runState, peerResults []dashboard.PeerResult, cluster bool) admin.StatusCluster {
	out := admin.StatusCluster{}
	identity := map[string]admin.StatusPeer{}
	if rs.peersFn != nil {
		for _, p := range rs.peersFn() {
			identity[p.Name] = admin.StatusPeer{
				Name:      p.Name,
				Addr:      p.Addr,
				AdminAddr: p.AdminAddr,
				DataAddr:  p.DataAddr,
				Version:   p.Version,
				JoinedAt:  admin.FormatStatusTime(p.JoinedAt.UnixNano()),
			}
		}
	}
	if rs.peerFetcher != nil {
		hits, misses, hopLimitHits, latN, latSumMs := rs.peerFetcher.PeerFetchStats()
		var avg float64
		if latN > 0 {
			avg = float64(latSumMs) / float64(latN)
		}
		out.PeerFetch = admin.StatusPeerFetch{
			Hits:         hits,
			Misses:       misses,
			HopLimitHits: hopLimitHits,
			AvgLatencyMs: avg,
		}
	}
	if !cluster {
		for _, p := range identity {
			out.Peers = append(out.Peers, p)
		}
		sortPeers(out.Peers)
		return out
	}
	for _, pr := range peerResults {
		peer := identity[pr.NodeName]
		peer.Name = pr.NodeName
		peer.Stale = pr.Stale
		for _, b := range pr.Summary.RequestSnap {
			peer.Requests += b.Requests
			peer.Hits += b.Hits
			peer.Misses += b.Misses
		}
		out.Peers = append(out.Peers, peer)
		delete(identity, pr.NodeName)
	}
	// Peers that joined but were not in the fan-out result still
	// deserve a row (identity only).
	for _, p := range identity {
		out.Peers = append(out.Peers, p)
	}
	sortPeers(out.Peers)
	return out
}

func sortPeers(peers []admin.StatusPeer) {
	sort.Slice(peers, func(i, j int) bool { return peers[i].Name < peers[j].Name })
}

// statusInsightsFrom maps the dashboard insight engine's output (same
// rules the dashboard renders; no separate engine) to the wire shape.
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

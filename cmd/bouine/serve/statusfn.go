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

// statusFn builds GET /v1/status (issue #813): the default (node=false, #971) is the
// cluster view via ONE fan-out; node=true is node-local, never peer-dependent.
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
		// Standalone fan-out would duplicate the local Cache section; attach only when >1 peer answered.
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

// statusCacheCluster aggregates every peer's store stats, keeping last-known
// summaries of stale peers (issue #971); unreachable/too-old peers mark it partial.
func (e *engine) statusCacheCluster(peers []dashboard.PeerResult) *admin.StatusCacheCluster {
	if len(peers) == 0 {
		return nil
	}
	agg := &admin.StatusCacheCluster{}
	for _, pr := range peers {
		agg.Peers = append(agg.Peers, admin.PeerCoverage{Name: pr.NodeName, Stale: pr.Stale})
		if pr.Stale || pr.Err != nil || pr.Summary.Store == nil {
			// Stale peers keep their last-known summary; Partial marks the staleness.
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
	// Fleet runs one config (reload fans out), so local budgets are the fleet's.
	agg.Hot.MaxBytes = e.cfg.Storage.HotMaxBytes.Bytes()
	agg.Warm.MaxBytes = e.cfg.Storage.WarmMaxBytes.Bytes()
	return agg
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

// statusCluster builds the cluster section; node-local lists peer identity only,
// cluster mode joins ring-window counters from the shared fan-out (issue #971).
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
	// Peers missing from the fan-out still get an identity-only row.
	for _, p := range identity {
		out.Peers = append(out.Peers, p)
	}
	sortPeers(out.Peers)
	return out
}

func sortPeers(peers []admin.StatusPeer) {
	sort.Slice(peers, func(i, j int) bool { return peers[i].Name < peers[j].Name })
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

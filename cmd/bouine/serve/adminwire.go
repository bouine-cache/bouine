package serve

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/internal/cdn/cloudflare"
	"github.com/bouine-cache/bouine/internal/cdn/fastly"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/dashboard/insights"
	"github.com/bouine-cache/bouine/internal/dashboard/templates"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/pkg/api"
	webdash "github.com/bouine-cache/bouine/web/dashboard"
)

// legacyCloudflarePropagate is the handler of POST /v1/cloudflare/propagate: the request goes
// to the Cloudflare pipeline alone, and the errors keep the texts the route gave before the
// pipelines were shared.
func legacyCloudflarePropagate(propagator *cdn.Propagator) func(context.Context, admin.CFPropagateRequest) error {
	return func(ctx context.Context, req admin.CFPropagateRequest) error {
		err := propagator.PropagateExternalTo(ctx, cloudflare.ProviderName, api.CDNPropagateRequest(req))
		if errors.Is(err, cdn.ErrNotEnabled) {
			return errors.New("cloudflare propagation is not enabled")
		}
		if errors.Is(err, cdn.ErrUnsupportedKind) {
			return errors.New("invalid kind: must be one of urls, tags, prefixes, hosts")
		}
		return err
	}
}

// configView is the configuration as shown to administrators: a copy with every secret
// emptied. The running configuration still holds the tokens the daemon dials with.
func (e *engine) configView() config.Config {
	return e.cfg.Redacted()
}

// daemonState snapshots the live admin-provider surfaces; rebuilt per request
// so reload swaps (handlers, routes) are visible without re-wiring.
func (e *engine) daemonState(rs *runState) *admin.DaemonState {
	st := &admin.DaemonState{
		Handlers:  rs.handlers,
		Store:     rs.store,
		Rings:     rs.rings,
		Cluster:   rs.clusterNode,
		PeerFetch: rs.peerFetcher,
		Peers:     rs.peersFn,
		StartedAt: e.startTime,
		Ready:     rs.seq.IsReady,
		Storage:   e.cfg.Storage,
	}
	if rs.router != nil {
		st.MatchRoute = rs.router.MatchByHostPath
	}
	st.Gen = func() uint64 {
		if snap := rs.snapshot.Load(); snap != nil {
			return snap.gen
		}
		return 0
	}
	return st
}

// swapAdminHandler builds the full admin handler and swaps it into the minimal
// server (started early so K8s probes could reach healthz during store load).
func (e *engine) swapAdminHandler(ctx context.Context, rs *runState, minimalAdmin *admin.Server, conditionsFn func() []admin.Condition, drainFn func()) {
	addr := e.adminAddr()

	ops := e.buildInvalidationOps(ctx, rs)
	dash, dashMux := e.buildDashboard(rs, addr, ops) //nolint:contextcheck // dashboard built without context

	srv := admin.New(admin.Config{ //nolint:contextcheck // admin.New does not accept context
		Addr:                  addr,
		Token:                 rs.token,
		NodeName:              rs.rings.NodeName,
		Logger:                e.logger,
		Metrics:               e.metrics,
		PeersFn:               rs.peersFn,
		ClusterDisabledReason: e.clusterDisabledReason(rs),
		CDNStatusFn:           func() []api.CDNStatus { return rs.cdn.Status() },
		CDNPropagateFn: func(ctx context.Context, req api.CDNPropagateRequest) error {
			return rs.cdn.PropagateExternal(ctx, req)
		},
		CFStatusFn:    func() admin.CloudflareStatus { return cloudflareStatus(rs.cdn, e.cfg.Cloudflare) },
		CFPropagateFn: legacyCloudflarePropagate(rs.cdn),
		StatsFn:       func() api.Stats { return rs.store.Stats() },
		StatusFn:      e.statusFn(rs, dash),
		HotKnobsFn: e.hotKnobsFn(func() []hotKnob {
			hotKnobs := e.hotKnobList(rs)
			return hotKnobs
		}),
		HotSetFn: e.hotSetFn(func() []hotKnob {
			hotKnobs := e.hotKnobList(rs)
			return hotKnobs
		}, rs.hotSets, e.hotBroadcastFn(rs)),
		ReloadFn: e.reloadFn(rs, rs.reloads),
		ConfigFn: func() any { return e.configView() },
		CacheCheckFn: func(ctx context.Context, rawURL string) admin.CacheCheckResult {
			return admin.CacheCheck(e.daemonState(rs), ctx, rawURL)
		},
		KeysFindFn:         e.keysFindFn(rs),
		KeysTopFn:          e.keysTopFn(rs, dash),
		ExplainFn:          explainFn(rs),
		ReadyFn:            rs.seq.IsReady,
		ConditionsFn:       conditionsFn,
		DrainFn:            drainFn,
		MaxBatchSize:       e.cfg.Admin.MaxBatchSize,
		MaxBodyBytes:       e.cfg.Admin.MaxBodyBytes,
		RateLimitPerSecond: e.cfg.Admin.RateLimitPerSecond,
		ProxyPeerCIDRs:     e.cfg.Admin.ProxyPeerCIDRs,
		PprofEnabled:       e.cfg.Admin.PprofEnabled,
		IdleTimeout:        e.cfg.Admin.IdleTimeout,
		OpsLogFn:           rs.rings.OpsLog.Record,
		OnPurged:           rs.cdn.PropagateForPurge,
		OnRefreshed:        rs.cdn.PropagateForRefresh,
		OnBanned: func(bCtx context.Context, expr api.BanExpr) {
			rs.cdn.PropagateForBan(bCtx, expr)
		},
		PurgeFn:                     e.adminPurgeFn(rs, ctx),
		PurgeBatchFn:                e.purgeBatchFn(rs, ctx),
		BanFn:                       e.adminBanFn(rs, ctx),
		RefreshFn:                   e.adminRefreshFn(rs, ctx),
		RefreshSurrogateFn:          e.adminRefreshSurrogateFn(rs, ctx),
		OnRefreshSurrogate:          rs.cdn.PropagateForRefreshSurrogate,
		PeerPurgeHandler:            e.peerPurgeApply(rs, ctx),
		PeerBanHandler:              e.peerBanApply(rs, ctx),
		PeerRefreshHandler:          e.peerRefreshApply(rs, ctx),
		PeerRefreshSurrogateHandler: e.peerRefreshSurrogateApply(rs, ctx),
		PeerPurgeBatchHandler:       e.peerPurgeBatchApply(rs, ctx),
		PeerRefreshBatchHandler:     e.peerRefreshBatchApply(rs, ctx),
		PeerHotSetHandler:           e.peerHotSetApply(rs),
		PeerConfigReloadHandler:     e.peerConfigReloadApply(ctx, rs, rs.reloads),
		PeerKeysFindHandler:         cluster.NewPeerKeysFindHandler(rs.store.Probe),
		//nolint:contextcheck // peer handlers get no request context (fasthttp); the boot ctx matches the neighboring peer handlers
		PeerExplainHandler: cluster.NewPeerExplainHandler(func(_ context.Context, rawURL string) any {
			return explainURL(ctx, rawURL, rs)
		}),
		PeerFetchHandler:   cluster.NewPeerFetchHandlerWithMetrics(rs.store, nil, e.cfg.Cluster.HopLimit, rs.clusterMetrics).Handle,
		PeerPutHandler:     e.buildPeerPutHandler(rs).Handle,
		PeerMetricsHandler: dashboard.PeerMetricsHandler(rs.rings, rs.store.Stats),
		DashboardHandler:   dashMux,
		FaviconHandler:     webdash.FaviconHandler(),
	})
	minimalAdmin.SwapHandler(srv.Handler())
}

// adminAddr resolves the admin bind address (":9000" fallback for hand-built configs).
func (e *engine) adminAddr() string {
	if a := e.cfg.Listen.Admin; a != "" {
		return a
	}
	return ":9000"
}

// buildPeerPutHandler wires onStore to handlers[0] (issue #509): StoreFromPeer
// registers peer-put variants in the owner's set (ADR-0068) so purges can't miss them.
func (e *engine) buildPeerPutHandler(rs *runState) *cluster.PeerPutHandler {
	h := cluster.NewPeerPutHandler(rs.store, e.logger)
	if len(rs.handlers) > 0 {
		h.SetOnStore(rs.handlers[0].StoreFromPeer)
	}
	return h
}

// buildDashboard returns the dashboard handler + wrapper; /v1/status reuses it (issue #813).
func (e *engine) buildDashboard(rs *runState, addr string, ops invalidationOps) (*dashboard.Handler, fasthttp.RequestHandler) {
	var ringFn func() []api.RingSegment
	if rs.clusterNode != nil {
		ringFn = rs.clusterNode.RingSegments
	}

	clusterMeta := e.buildClusterMeta(rs)

	dashHandler, dash := dashboard.New(dashboard.Config{
		Rings:        rs.rings,
		Version:      buildinfo.Version,
		PeersFn:      rs.peersFn,
		SelfAddr:     addr,
		Token:        rs.token,
		Logger:       e.logger,
		StoreFn:      rs.store.Stats,
		HotMaxBytes:  e.cfg.Storage.HotMaxBytes.Bytes(),
		WarmMaxBytes: e.cfg.Storage.WarmMaxBytes.Bytes(),
		Config:       e.cfg,
		ConfigPath:   e.configPath,
		StartTime:    e.startTime,
		RingFn:       ringFn,
		ClusterMeta:  clusterMeta,
		PurgeFn:      ops.PurgeFn,
		BanFn:        ops.BanFn,
		RefreshFn:    ops.RefreshFn,
		PeerFetchStatsFn: func() templates.PeerFetchStats {
			if rs.peerFetcher == nil {
				return templates.PeerFetchStats{}
			}
			hits, misses, hopLimitHits, latN, latSumMs := rs.peerFetcher.PeerFetchStats()
			var avgLatMs float64
			if latN > 0 {
				avgLatMs = float64(latSumMs) / float64(latN)
			}
			return templates.PeerFetchStats{
				HitsTotal:    hits,
				MissesTotal:  misses,
				AvgLatMs:     avgLatMs,
				HopLimitHits: hopLimitHits,
			}
		},
		CDNStatusFn: func() []templates.CDNStatusCard {
			return cdnStatusCards(rs.cdn.Status())
		},
		PoolHealthFn:        insightsPoolHealth(rs),
		OriginHeaderAuditFn: insightsHeaderAudit(rs),
		VaryCapHitsFn:       func() int64 { return rs.dpMetrics.VaryCapHitsCount() },
		BroadcastFailuresFn: func() int64 { return rs.clusterMetrics.BroadcastFailuresCount() },
		CDNPurgeSkippedFn:   func() int64 { return rs.cdn.SkippedTotal() },
		FetchShedFn:         func() int64 { return rs.dpMetrics.FetchShedCount() },
	})
	return dash, dashHandler
}

// peerConfigReloadApply applies a peer reload event (issue #951): gen > local AND
// hash must match (else stale_config); never re-broadcast, no loop (decision 9).
func (e *engine) peerConfigReloadApply(ctx context.Context, rs *runState, reloads *prometheus.CounterVec) fasthttp.RequestHandler {
	return cluster.NewPeerConfigReloadHandler(func(evt api.ConfigReloadEvent) (api.ConfigReloadAck, error) {
		//nolint:contextcheck // peer applier runs on the admin handler goroutine; reload is bounded by the swap, not the request ctx
		local := rs.snapshot.Load()
		if local == nil {
			return api.ConfigReloadAck{Status: "error", Gen: 0}, fmt.Errorf("no snapshot")
		}
		if evt.Gen <= local.gen {
			return api.ConfigReloadAck{Status: "current", Gen: local.gen}, nil
		}
		newCfg, err := config.Load(e.configPath)
		if err != nil {
			return api.ConfigReloadAck{Status: "error", Gen: local.gen}, err
		}
		if resolvedConfigSHA256(newCfg) != evt.ConfigSHA256 {
			return api.ConfigReloadAck{Status: "stale_config", Gen: local.gen}, cluster.ErrStaleConfig
		}
		_, gen, _ := e.applyConfigReload(ctx, rs, newCfg, reloads)
		return api.ConfigReloadAck{Status: "applied", Gen: gen}, nil
	})
}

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

// adminState builds the daemon-state slice the explain and cachecheck
// providers read (no engine surfaces); rebuilt per request so reloads show.
func adminState(rs *runState) *admin.DaemonState {
	if rs == nil {
		return &admin.DaemonState{}
	}
	st := &admin.DaemonState{
		Handlers:  rs.handlers,
		Store:     rs.store,
		Rings:     rs.rings,
		Cluster:   rs.clusterNode,
		PeerFetch: rs.peerFetcher,
	}
	if rs.router != nil {
		st.MatchRoute = rs.router.MatchByHostPath
	}
	return st
}

// explainURL serves the local explain document over the admin builder.
func explainURL(ctx context.Context, rawURL string, rs *runState) admin.ExplainResult {
	return admin.Explain(adminState(rs), ctx, rawURL)
}

// explainOwnerTargeted serves the cluster-view explain document over the admin builder.
func explainOwnerTargeted(ctx context.Context, rawURL string, rs *runState) admin.ExplainResult {
	return admin.ExplainOwnerTargeted(adminState(rs), ctx, rawURL)
}

// explainFn builds the admin explain closure (issue #814): default (node=false)
// forwards to the ring owner (issue #971); node=true serves the local document.
func explainFn(rs *runState) func(ctx context.Context, rawURL string, node bool) admin.ExplainResult {
	return func(ctx context.Context, rawURL string, node bool) admin.ExplainResult {
		if node {
			return explainURL(ctx, rawURL, rs)
		}
		return admin.ExplainOwnerTargeted(adminState(rs), ctx, rawURL)
	}
}

// policyForURL resolves the matched route's key policy (test path; the
// invalidation glue calls the admin builder directly).
func policyForURL(rs *runState, rawURL string) *cache.KeyPolicy {
	return admin.PolicyForURL(adminState(rs), rawURL)
}

// cacheCheck serves /v1/debug/cachecheck over the admin builder.
func cacheCheck(ctx context.Context, rawURL string, rs *runState) admin.CacheCheckResult {
	return admin.CacheCheck(adminState(rs), ctx, rawURL)
}

// cdnStatusCards turns the status of every provider into its dashboard card.
func cdnStatusCards(statuses []api.CDNStatus) []templates.CDNStatusCard {
	cards := make([]templates.CDNStatusCard, 0, len(statuses))
	for _, status := range statuses {
		card := templates.CDNStatusCard{
			Provider:     providerLabel(status.Provider),
			ScopeLabel:   providerScopeLabel(status.Provider),
			ScopeID:      status.ScopeID,
			LastLagMs:    status.LastLagMs,
			DLQDepth:     status.DLQDepth,
			CircuitState: status.CircuitState,
			Enabled:      status.Enabled,
			Async:        status.Async,
		}
		if status.LastError != nil {
			card.LastError = *status.LastError
		}
		if status.LastSuccessAt != nil {
			card.LastSuccess = *status.LastSuccessAt
		}
		cards = append(cards, card)
	}
	return cards
}

// providerLabel names a CDN provider for the reader.
func providerLabel(provider string) string {
	switch provider {
	case cloudflare.ProviderName:
		return "Cloudflare"
	case fastly.ProviderName:
		return "Fastly"
	default:
		return provider
	}
}

// providerScopeLabel names what a provider purges: Fastly purges a service, every other
// provider a zone.
func providerScopeLabel(provider string) string {
	if provider == fastly.ProviderName {
		return "service"
	}
	return "zone"
}

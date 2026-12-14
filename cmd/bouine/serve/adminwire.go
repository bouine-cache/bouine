package serve

import (
	"context"
	"fmt"
	"net/url"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/dashboard/templates"
	"github.com/bouine-cache/bouine/pkg/api"
	webdash "github.com/bouine-cache/bouine/web/dashboard"

	"github.com/valyala/fasthttp"
)

// sanitizedConfig deep-copies the config with secrets zeroed so /v1/config never exposes them.
func sanitizedConfig(cfg config.Config) config.Config {
	out := cfg
	out.Admin.Token = ""
	out.Cloudflare.APIToken = ""
	out.TLS = config.TLS{} // zero out cert/key file paths
	out.Cluster.TLS = config.ClusterTLS{}
	return out
}

// policyForURL resolves the data-plane key policy for a URL via the first-match route;
// nil when unmatched. Admin ops must key exactly as the data plane does.
func policyForURL(rs *runState, rawURL string) *cache.KeyPolicy {
	_, _, policy := routeForURL(rs, rawURL)
	return policy
}

// routeForURL matches host+path (first-match-wins): label, handler, policy; zeros if unmatched.
func routeForURL(rs *runState, rawURL string) (label string, handler *cache.Handler, policy *cache.KeyPolicy) {
	if rs == nil || rs.router == nil {
		return "", nil, nil
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return "", nil, nil
	}
	label = rs.router.MatchByHostPath(u.Host, u.Path)
	if label == "" {
		return "", nil, nil
	}
	for _, h := range rs.handlers {
		if h.RouteName() == label {
			return label, h, h.KeyPolicy()
		}
	}
	return label, nil, nil
}

// cacheCheck reports a URL's cache decision, keyed via the matched route's policy.
func cacheCheck(ctx context.Context, rawURL string, rs *runState) admin.CacheCheckResult {
	policy := policyForURL(rs, rawURL)
	key := cache.BuildKeyFromURL(rawURL, policy)
	result := admin.CacheCheckResult{
		URL:    rawURL,
		KeyHex: key.Hex(),
	}
	if key.IsZero() {
		result.CacheResult = "BYPASS"
		result.Source = "origin"
		return result
	}
	obj, source, err := rs.store.Get(ctx, key)
	if err != nil || obj == nil {
		result.CacheResult = "MISS"
		result.Source = "origin"
		return result
	}
	result.Source = string(source)
	now := time.Now()
	switch {
	case obj.Fresh(now):
		result.CacheResult = "HIT"
	case obj.StaleButServable(now):
		result.CacheResult = "STALE"
	default:
		result.CacheResult = "MISS"
	}
	return result
}

// explainFn builds the admin explain closure (issue #814): default (node=false)
// forwards to the ring owner (issue #971); node=true serves the local document.
func explainFn(rs *runState) func(ctx context.Context, rawURL string, node bool) admin.ExplainResult {
	return func(ctx context.Context, rawURL string, node bool) admin.ExplainResult {
		if node {
			return explainURL(ctx, rawURL, rs)
		}
		return explainOwnerTargeted(ctx, rawURL, rs)
	}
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
		CFStatusFn:            rs.cfProp.Status,
		CFPropagateFn: func(ctx context.Context, req admin.CFPropagateRequest) error {
			return rs.cfProp.PropagateExternal(ctx, req)
		},
		StatsFn:  func() api.Stats { return rs.store.Stats() },
		StatusFn: e.statusFn(rs, dash),
		HotKnobsFn: e.hotKnobsFn(func() []hotKnob {
			hotKnobs := e.hotKnobList(rs)
			return hotKnobs
		}),
		HotSetFn: e.hotSetFn(func() []hotKnob {
			hotKnobs := e.hotKnobList(rs)
			return hotKnobs
		}, rs.hotSets, e.hotBroadcastFn(rs)),
		ReloadFn: e.reloadFn(rs, rs.reloads),
		ConfigFn: func() any { return sanitizedConfig(*e.cfg) },
		CacheCheckFn: func(ctx context.Context, rawURL string) admin.CacheCheckResult {
			return cacheCheck(ctx, rawURL, rs)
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
		OnPurged:           rs.cfProp.PropagateForPurge,
		OnRefreshed:        rs.cfProp.PropagateForRefresh,
		OnBanned: func(bCtx context.Context, expr api.BanExpr) {
			rs.cfProp.PropagateForBan(bCtx, expr)
		},
		PurgeFn:                     e.adminPurgeFn(rs, ctx),
		PurgeBatchFn:                e.purgeBatchFn(rs, ctx),
		BanFn:                       e.adminBanFn(rs, ctx),
		RefreshFn:                   e.adminRefreshFn(rs, ctx),
		RefreshSurrogateFn:          e.adminRefreshSurrogateFn(rs, ctx),
		OnRefreshSurrogate:          rs.cfProp.PropagateForRefreshSurrogate,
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
		CFStatusFn: func() templates.CFStatusCard {
			s := rs.cfProp.Status()
			card := templates.CFStatusCard{
				Enabled:   s.Enabled,
				ZoneID:    s.ZoneID,
				Async:     s.Async,
				LastLagMs: s.LastLagMs,
			}
			if s.LastError != nil {
				card.LastError = *s.LastError
			}
			if s.LastSuccessAt != nil {
				card.LastSuccessAt = *s.LastSuccessAt
			}
			if s.BatchEnabled {
				card.CircuitState = s.CircuitState
				card.DLQDepth = s.DLQDepth
			}
			return card
		},
		PoolHealthFn:        insightsPoolHealth(rs),
		OriginHeaderAuditFn: insightsHeaderAudit(rs),
		VaryCapHitsFn:       func() int64 { return rs.dpMetrics.VaryCapHitsCount() },
		BroadcastFailuresFn: func() int64 { return rs.clusterMetrics.BroadcastFailuresCount() },
		CFPurgeSkippedFn:    func() int64 { return rs.dpMetrics.CFPurgeSkippedCount() },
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

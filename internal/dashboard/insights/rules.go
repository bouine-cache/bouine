package insights

import (
	"fmt"
	"strings"

	"github.com/bouine-cache/bouine/internal/config"
)

func init() {
	rules = []ruleFunc{
		ruleCacheLowHitRate,
		ruleCacheDisabledHighTraffic,
		ruleCacheNoTTL,
		ruleCacheNoSWR,
		ruleCacheNoSIE,
		ruleCacheNoNegTTL,
		ruleCacheWarmNearFull,
		ruleCacheStayinAliveOff,
		ruleCacheStayinAliveNoHealthSignal,
		ruleCacheGraceHoldsStaleEjection,
		ruleCacheGraceHoldsNoEjection,
		ruleCacheVaryExplosion,
		ruleAnomalyBypassFlood,
		ruleUpstreamUnhealthyTarget,
		ruleUpstreamHigh5xx,
		ruleUpstreamNoHealthCheck,
		ruleUpstreamNoHedge,
		ruleUpstreamNoCacheControl,
		ruleUpstreamNoETag,
		ruleUpstreamNoSurrogateKey,
		ruleUpstreamPoolNoTraffic,
		ruleCDNNotConfigured,
		ruleCDNAsyncLatency,
		ruleClusterHopLimitNoEffect,
		ruleClusterPeerFetchConcurrencyNoEffect,
		ruleClusterPeerMaxConnsNoEffect,
		ruleClusterPeerIdleConnNoEffect,
		ruleClusterPeerTCPFastOpenNoEffect,
		ruleClusterTLSNoEffect,
		ruleNearCacheNotStrong,
		ruleClusterPeerStale,
		ruleConfigKeyQueryParams,
		ruleConfigAllowSetCookie,
		ruleConfigCookieBypassMissing,
		ruleConfigJitterZero,
		// Tier 1: config-derived standing insights.
		ruleConfigTLSBelow12,
		ruleConfigTracingSamplingZero,
		ruleConfigClusterJoinNoListener,
		ruleConfigPoolNoTimeout,
		ruleConfigPoolNoMaxConnections,
		ruleConfigMaxObjectSizeUnset,
		ruleConfigRouteStripsCacheHeaders,
		// Tier 2: existing ring data.
		ruleCacheHighEvictionRate,
		ruleCacheStaleHitRatioHigh,
		ruleCacheSWRConfiguredButUnused,
		ruleAnomalyLatencyP99Spike,
		ruleAnomalyRevalidationStorm,
		ruleUpstreamTargetErrorStreak,
		ruleCacheHotTierCritical,
		ruleCacheWarmEntriesZero,
		// Tier 3: existing data, new plumbing.
		ruleClusterBroadcastFailures,
		ruleCDNLastError,
		ruleCDNPurgeSkipped,
		ruleClusterPeerHealthDegraded,
		ruleAnomalyFetchShed,
	}
}

func requestsPerMin(sparkline []int64) float64 {
	if len(sparkline) == 0 {
		return 0
	}
	var sum int64
	for _, v := range sparkline {
		sum += v
	}
	return float64(sum) / float64(len(sparkline))
}

func routeNameToConfig(data InsightData, routeName string) *config.Route {
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if r.Name == routeName {
			return r
		}
	}
	return nil
}

func isCacheEnabled(r *config.Route) bool {
	if r.Cache.Enabled == nil {
		return true
	}
	return *r.Cache.Enabled
}

// ── Cache insights ───────────────────────────────────────────────────

func ruleCacheLowHitRate(data InsightData) *Insight {
	var triggered []string
	var worstHitPct float64
	var worstRoute string
	var worstRequests int64
	for _, rs := range data.RouteStats {
		if rs.Requests < 100 {
			continue
		}
		if rs.HitPct < 70 {
			triggered = append(triggered, rs.Route)
			if worstRoute == "" || rs.HitPct < worstHitPct {
				worstHitPct = rs.HitPct
				worstRoute = rs.Route
				worstRequests = rs.Requests
			}
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	sev := SeverityLow
	if worstHitPct < 30 {
		sev = SeverityHigh
	} else if worstHitPct < 50 {
		sev = SeverityMed
	}
	return &Insight{
		ID:       "cache-low-hitrate",
		Severity: sev,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Route %s has %.0f%% hit rate", worstRoute, worstHitPct),
		Detail:   fmt.Sprintf("%d route(s) have hit rates below 70%%", len(triggered)),
		Evidence: fmt.Sprintf("hit%%: %.1f, requests: %d", worstHitPct, worstRequests),
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/routes",
	}
}

func ruleCacheDisabledHighTraffic(data InsightData) *Insight {
	for _, rs := range data.RouteStats {
		rpm := requestsPerMin(rs.Sparkline)
		if rpm < 100 {
			continue
		}
		r := routeNameToConfig(data, rs.Route)
		if r != nil && !isCacheEnabled(r) {
			sev := SeverityMed
			if rpm > 500 {
				sev = SeverityHigh
			}
			return &Insight{
				ID:       "cache-disabled-high-traffic",
				Severity: sev,
				Category: CategoryCache,
				Title:    fmt.Sprintf("Cache disabled on high-traffic route %s", rs.Route),
				Detail:   fmt.Sprintf("Route receives %.0f req/min but caching is disabled", rpm),
				Evidence: fmt.Sprintf("req/min: %.0f", rpm),
				Routes:   []string{rs.Route},
				Action:   "/dashboard/config",
			}
		}
	}
	return nil
}

func ruleCacheNoTTL(data InsightData) *Insight {
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if isCacheEnabled(r) && r.Cache.TTLDefault == 0 {
			triggered = append(triggered, r.Name)
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "cache-no-ttl",
		Severity: SeverityMed,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Route %s has no default TTL", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) have no TTL — relying on origin Cache-Control only", len(triggered)),
		Evidence: "TTLDefault == 0",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

func ruleCacheNoSWR(data InsightData) *Insight {
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if isCacheEnabled(r) && r.Cache.StaleWhileRevalidate == 0 {
			for _, rs := range data.RouteStats {
				if rs.Route == r.Name && requestsPerMin(rs.Sparkline) > 50 {
					triggered = append(triggered, r.Name)
					break
				}
			}
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "cache-no-swr",
		Severity: SeverityLow,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Route %s has no stale-while-revalidate", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) have no SWR — origin gets revalidation traffic", len(triggered)),
		Evidence: "SWR == 0",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

func ruleCacheNoSIE(data InsightData) *Insight {
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if isCacheEnabled(r) && r.Cache.StaleIfError == 0 {
			triggered = append(triggered, r.Name)
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "cache-no-sie",
		Severity: SeverityLow,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Route %s has no stale-if-error", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) have no SIE — origin errors cause client errors", len(triggered)),
		Evidence: "SIE == 0",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

func ruleCacheNoNegTTL(data InsightData) *Insight {
	var triggered []string
	for _, rs := range data.RouteStats {
		if rs.Errors == 0 {
			continue
		}
		r := routeNameToConfig(data, rs.Route)
		if r != nil && isCacheEnabled(r) && !r.Cache.NegativeTTL.Policy().CoversAnything() {
			triggered = append(triggered, rs.Route)
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "cache-no-negttl",
		Severity: SeverityLow,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Route %s has no negative TTL", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) have no NegativeTTL — 404/503 responses not cached", len(triggered)),
		Evidence: "NegativeTTL == 0",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

func ruleCacheWarmNearFull(data InsightData) *Insight {
	maxBytes := int64(data.Config.Storage.WarmMaxBytes)
	if maxBytes <= 0 {
		return nil
	}
	pct := float64(data.StoreStats.WarmBytes) / float64(maxBytes) * 100
	if pct < 90 {
		return nil
	}
	sev := SeverityMed
	if pct > 95 {
		sev = SeverityHigh
	}
	return &Insight{
		ID:       "cache-warm-near-full",
		Severity: sev,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Warm tier at %.0f%% capacity", pct),
		Detail:   "Consider increasing warm_max_bytes or adding eviction pressure",
		Evidence: fmt.Sprintf("%d / %d bytes", data.StoreStats.WarmBytes, maxBytes),
		Action:   "/dashboard/config",
	}
}

func ruleCacheStayinAliveOff(data InsightData) *Insight {
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if isCacheEnabled(r) && !r.Cache.StayinAlive {
			for _, rs := range data.RouteStats {
				if rs.Route == r.Name && rs.Requests > 100 {
					triggered = append(triggered, r.Name)
					break
				}
			}
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "cache-stayinalive-off",
		Severity: SeverityLow,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Route %s has StayinAlive=false", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) with StayinAlive off — origin receives revalidation traffic", len(triggered)),
		Evidence: "StayinAlive == false",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

// ruleCacheStayinAliveNoHealthSignal fires for a stayin_alive route whose
// origin pool has no ejection-capable health signal (no passive
// consecutive_5xx, no active probe): the pool never ejects, so ADR-0051's
// reaper grace gate can never engage — stale serving during an outage is
// capped at TTL+SWR+SIE instead of indefinitely (issue #933; mirrors the
// config validation warning).
func ruleCacheStayinAliveNoHealthSignal(data InsightData) *Insight {
	if data.Config == nil {
		return nil
	}
	poolHasSignal := make(map[string]bool, len(data.Config.UpstreamPools))
	for _, p := range data.Config.UpstreamPools {
		poolHasSignal[p.Name] = p.Health.Passive.Consecutive5xx > 0 || p.Health.Active.Path != ""
	}
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if !isCacheEnabled(r) || !r.Cache.StayinAlive || r.Pool == "" || r.Static.Root != "" {
			continue
		}
		if has, ok := poolHasSignal[r.Pool]; !ok || !has {
			triggered = append(triggered, r.Name)
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "cache-stayinalive-no-health-signal",
		Severity: SeverityMed,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Route %s: stayin_alive without a pool health signal", triggered[0]),
		Detail: fmt.Sprintf("%d stayin_alive route(s) on pools with no health.passive.consecutive_5xx and no active probe — "+
			"during an origin outage the TTL reaper still collects expired entries, capping stale serving at TTL+SWR+SIE (ADR-0051)",
			len(triggered)),
		Evidence: "StayinAlive == true && Consecutive5xx == 0 && Active.Path == \"\"",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

// ruleCacheGraceHoldsStaleEjection fires when the TTL reaper has held
// expired stayin_alive (KeepGrace) entries across passes (grace-hold delta
// > 0) while every target of every stayin_alive route's pool reports healthy
// (issue #937): the holds mean a stale ejection is keeping the gate closed —
// restore the target (active probe or MarkHealthy) and the next reaper pass
// collects the withheld entries.
func ruleCacheGraceHoldsStaleEjection(data InsightData) *Insight {
	holds := data.StoreStats.ReaperGraceHolds - data.PrevStoreStats.ReaperGraceHolds
	if holds <= 0 || data.Config == nil {
		return nil
	}
	stayinPools := stayinAlivePools(data.Config)
	if len(stayinPools) == 0 {
		return nil
	}
	// All targets of all stayin_alive pools healthy?
	allHealthy := true
	for pool := range stayinPools {
		for _, t := range data.PoolHealth[pool] {
			if !t.Healthy {
				allHealthy = false
			}
		}
	}
	if !allHealthy {
		return nil
	}
	return &Insight{
		ID:       "cache-grace-holds-stale-ejection",
		Severity: SeverityHigh,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Reaper held %d expired stayin_alive entries while all pools report healthy", holds),
		Detail:   "Grace holds with no ejected target mean a stale ejection is pinning retention — restore the target (active probe or MarkHealthy) and the next reaper pass collects the withheld entries (runbook 54)",
		Evidence: fmt.Sprintf("reaper_grace_holds_delta: %d, all stayin_alive pools healthy", holds),
		Action:   "/dashboard/upstream",
	}
}

// ruleCacheGraceHoldsNoEjection fires when the reaper is holding expired
// stayin_alive entries but no target of the stayin_alive pools is currently
// ejected (issue #937): retention is engaging without an outage signal —
// pool health configuration (missing passive consecutive_5xx / active
// probe, see #933) or an eject_for restore window that already elapsed
// while the origin is still down.
func ruleCacheGraceHoldsNoEjection(data InsightData) *Insight {
	holds := data.StoreStats.ReaperGraceHolds - data.PrevStoreStats.ReaperGraceHolds
	if holds <= 0 || data.Config == nil {
		return nil
	}
	stayinPools := stayinAlivePools(data.Config)
	if len(stayinPools) == 0 {
		return nil
	}
	anyEjected := false
	for pool := range stayinPools {
		for _, t := range data.PoolHealth[pool] {
			if !t.Healthy {
				anyEjected = true
			}
		}
	}
	if anyEjected {
		return nil
	}
	return &Insight{
		ID:       "cache-grace-holds-no-ejection",
		Severity: SeverityMed,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Reaper held %d expired stayin_alive entries with no ejected target", holds),
		Detail:   "Grace retention is holding entries while no stayin_alive pool target is ejected — check pool health config (health.passive.consecutive_5xx, health.active) and eject_for restore windows (runbook 54, #933)",
		Evidence: fmt.Sprintf("reaper_grace_holds_delta: %d, ejected targets: none", holds),
		Action:   "/dashboard/config",
	}
}

// stayinAlivePools returns the set of pool names referenced by at least
// one cache-enabled stayin_alive route (issue #937).
func stayinAlivePools(cfg *config.Config) map[string]struct{} {
	out := map[string]struct{}{}
	for i := range cfg.Routes {
		r := &cfg.Routes[i]
		if r.Cache.StayinAlive && isCacheEnabled(r) && r.Pool != "" && r.Static.Root == "" {
			out[r.Pool] = struct{}{}
		}
	}
	return out
}

func ruleCacheVaryExplosion(data InsightData) *Insight {
	if data.VaryCapHits <= 0 {
		return nil
	}
	return &Insight{
		ID:       "cache-vary-explosion",
		Severity: SeverityMed,
		Category: CategoryAnomaly,
		Title:    fmt.Sprintf("Vary cap hit %d times — too many variants", data.VaryCapHits),
		Detail:   "A route is generating too many Vary variants, exceeding MaxVariants. Check Vary header and key normalization.",
		Evidence: fmt.Sprintf("vary_cap_hits_total: %d", data.VaryCapHits),
		Action:   "/dashboard/routes",
	}
}

// ruleAnomalyFetchShed reports foreground origin fetches shed after waiting
// fetch_wait_timeout for a fetch-semaphore slot: miss demand exceeded
// max_fetch_concurrency; shed requests were served stale when possible,
// else 503 + Retry-After.
func ruleAnomalyFetchShed(data InsightData) *Insight {
	if data.FetchShed <= 0 {
		return nil
	}
	return &Insight{
		ID:       "anomaly-fetch-shed",
		Severity: SeverityHigh,
		Category: CategoryAnomaly,
		Title:    fmt.Sprintf("%d origin fetches shed — demand exceeds fetch concurrency", data.FetchShed),
		Detail:   "Foreground misses waited past fetch_wait_timeout for a fetch slot and were shed (served stale when possible, else 503). Raise max_fetch_concurrency or fetch_wait_timeout, or check for a slow origin.",
		Evidence: fmt.Sprintf("fetch_shed_total: %d", data.FetchShed),
		Action:   "/dashboard/config",
	}
}

// ── Anomaly insights ─────────────────────────────────────────────────

func ruleAnomalyBypassFlood(data InsightData) *Insight {
	for _, b := range data.RequestBuckets {
		if b.Requests < 50 {
			continue
		}
		bypassPct := float64(b.Bypasses) / float64(b.Requests) * 100
		if bypassPct > 50 {
			return &Insight{
				ID:       "anomaly-bypass-flood",
				Severity: SeverityMed,
				Category: CategoryAnomaly,
				Title:    fmt.Sprintf("%.0f%% bypass rate — cache not engaging", bypassPct),
				Detail:   "More than half of requests are bypassing the cache. Check route cache config and Cache-Control headers.",
				Evidence: fmt.Sprintf("bypasses: %d / requests: %d", b.Bypasses, b.Requests),
				Action:   "/dashboard/routes",
			}
		}
	}
	return nil
}

// ── Upstream insights ────────────────────────────────────────────────

func ruleUpstreamUnhealthyTarget(data InsightData) *Insight {
	for pool, targets := range data.PoolHealth {
		unhealthy := 0
		for _, t := range targets {
			if !t.Healthy {
				unhealthy++
			}
		}
		if unhealthy > 0 {
			sev := SeverityMed
			if unhealthy == len(targets) {
				sev = SeverityHigh
			}
			return &Insight{
				ID:       "upstream-unhealthy-target",
				Severity: sev,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Pool %s has %d/%d targets unhealthy", pool, unhealthy, len(targets)),
				Detail:   "One or more upstream targets are not receiving traffic",
				Evidence: fmt.Sprintf("pool: %s, unhealthy: %d/%d", pool, unhealthy, len(targets)),
				Action:   "/dashboard/config",
			}
		}
	}
	return nil
}

func ruleUpstreamHigh5xx(data InsightData) *Insight {
	for _, rs := range data.RouteStats {
		if rs.Requests < 100 {
			continue
		}
		errPct := float64(rs.Errors) / float64(rs.Requests) * 100
		if errPct > 5 {
			sev := SeverityMed
			if errPct > 10 {
				sev = SeverityHigh
			}
			r := routeNameToConfig(data, rs.Route)
			poolName := "unknown"
			if r != nil {
				poolName = r.Pool
			}
			return &Insight{
				ID:       "upstream-high-5xx",
				Severity: sev,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Pool %s returning %.1f%% 5xx errors", poolName, errPct),
				Detail:   fmt.Sprintf("Route %s has high error rate from upstream", rs.Route),
				Evidence: fmt.Sprintf("errors: %d / requests: %d", rs.Errors, rs.Requests),
				Routes:   []string{rs.Route},
				Action:   "/dashboard/routes",
			}
		}
	}
	return nil
}

func ruleUpstreamNoHealthCheck(data InsightData) *Insight {
	for _, pool := range data.Config.UpstreamPools {
		if pool.Health.Active.Path == "" {
			return &Insight{
				ID:       "upstream-no-health-check",
				Severity: SeverityMed,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Pool %s has no active health check", pool.Name),
				Detail:   "Without active health checks, unhealthy targets are only detected by passive ejection",
				Evidence: "ActiveHealthCheck.Path == \"\"",
				Action:   "/dashboard/config",
			}
		}
	}
	return nil
}

func ruleUpstreamNoHedge(data InsightData) *Insight {
	poolP99 := make(map[string]int64)
	for _, rs := range data.RouteStats {
		r := routeNameToConfig(data, rs.Route)
		if r == nil {
			continue
		}
		if rs.P99MS > poolP99[r.Pool] {
			poolP99[r.Pool] = rs.P99MS
		}
	}
	for _, pool := range data.Config.UpstreamPools {
		p99 := poolP99[pool.Name]
		if p99 > 500 && pool.Connect.HedgeTimeout == 0 {
			return &Insight{
				ID:       "upstream-no-hedge",
				Severity: SeverityLow,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Pool %s p99=%dms but no hedge timeout", pool.Name, p99),
				Detail:   "Hedged requests can mask tail latency for idempotent methods",
				Evidence: fmt.Sprintf("p99: %dms, HedgeTimeout: 0", p99),
				Action:   "/dashboard/config",
			}
		}
	}
	return nil
}

func ruleUpstreamNoCacheControl(data InsightData) *Insight {
	for pool, audit := range data.HeaderAudit {
		if audit.SampleCount < 50 {
			continue
		}
		missingPct := 100 - audit.HasCacheControlPct
		if missingPct > 20 {
			sev := SeverityLow
			if missingPct > 50 {
				sev = SeverityMed
			}
			return &Insight{
				ID:       "upstream-no-cache-control",
				Severity: sev,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Upstream %s missing Cache-Control on %.0f%% of responses", pool, missingPct),
				Detail:   "Without Cache-Control, bouine relies on route TTL defaults. Origin should emit explicit caching directives.",
				Evidence: fmt.Sprintf("samples: %d, missing CC: %.1f%%", audit.SampleCount, missingPct),
				Action:   "/dashboard/routes",
			}
		}
	}
	return nil
}

func ruleUpstreamNoETag(data InsightData) *Insight {
	for pool, audit := range data.HeaderAudit {
		if audit.SampleCount < 50 {
			continue
		}
		if audit.HasETagPct < 20 {
			return &Insight{
				ID:       "upstream-no-etag",
				Severity: SeverityLow,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Upstream %s not emitting ETag", pool),
				Detail:   "Without ETag, revalidation is impossible — bouine cannot serve stale-while-revalidate efficiently",
				Evidence: fmt.Sprintf("samples: %d, has ETag: %.1f%%", audit.SampleCount, audit.HasETagPct),
				Action:   "/dashboard/routes",
			}
		}
	}
	return nil
}

func ruleUpstreamNoSurrogateKey(data InsightData) *Insight {
	for pool, audit := range data.HeaderAudit {
		if audit.SampleCount < 50 {
			continue
		}
		if audit.HasSurrogateKeyPct < 20 {
			return &Insight{
				ID:       "upstream-no-surrogate-key",
				Severity: SeverityLow,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Upstream %s not emitting Surrogate-Key", pool),
				Detail:   "Without Surrogate-Key, granular invalidation by tag is impossible — only URL/prefix purges work",
				Evidence: fmt.Sprintf("samples: %d, has SK: %.1f%%", audit.SampleCount, audit.HasSurrogateKeyPct),
				Action:   "/dashboard/invalidation",
			}
		}
	}
	return nil
}

func ruleUpstreamPoolNoTraffic(data InsightData) *Insight {
	poolReqs := make(map[string]int64)
	for _, rs := range data.RouteStats {
		r := routeNameToConfig(data, rs.Route)
		if r == nil {
			continue
		}
		poolReqs[r.Pool] += rs.Requests
	}
	for _, pool := range data.Config.UpstreamPools {
		if poolReqs[pool.Name] == 0 {
			return &Insight{
				ID:       "upstream-pool-no-traffic",
				Severity: SeverityLow,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Pool %s has received no traffic", pool.Name),
				Detail:   "The upstream pool is configured but no routes have sent requests to it. Check route matching or remove the unused pool.",
				Evidence: fmt.Sprintf("pool: %s, total_requests: 0", pool.Name),
				Action:   "/dashboard/config",
			}
		}
	}
	return nil
}

// ── CDN insights ─────────────────────────────────────────────────────

func ruleCDNNotConfigured(data InsightData) *Insight {
	if data.CDNStatus.Enabled {
		return nil
	}
	return &Insight{
		ID:       "cdn-not-configured",
		Severity: SeverityLow,
		Category: CategoryCDN,
		Title:    "CDN propagation not configured",
		Detail:   "Set cloudflare.zone_id with CF_API_TOKEN, or fastly.service_id with FASTLY_API_TOKEN, to propagate invalidations to a CDN",
		Evidence: "CDNStatus.Enabled == false",
		Action:   "/dashboard/config",
	}
}

func ruleCDNAsyncLatency(data InsightData) *Insight {
	if !data.CDNStatus.Enabled || !data.CDNStatus.Async || data.CDNStatus.LastLagMs <= 0 {
		return nil
	}
	return &Insight{
		ID:       "cdn-async-latency",
		Severity: SeverityLow,
		Category: CategoryCDN,
		Title:    fmt.Sprintf("%s propagation is async: last purge lagged %dms", data.CDNStatus.Provider, data.CDNStatus.LastLagMs),
		Detail:   "Async propagation fires after the admin response returns. Invalidations may lag behind local cache state.",
		Evidence: fmt.Sprintf("last_lag_ms: %d", data.CDNStatus.LastLagMs),
		Action:   "/dashboard/invalidation",
	}
}

// ── Cluster insights ─────────────────────────────────────────────────

func ruleClusterHopLimitNoEffect(data InsightData) *Insight {
	if data.Config.Cluster.HopLimit > 0 && data.Config.Cluster.Mode != config.ClusterModeStrong {
		return &Insight{
			ID:       "cluster-hoplimit-no-effect",
			Severity: SeverityMed,
			Category: CategoryCluster,
			Title:    fmt.Sprintf("hop_limit=%d has no effect in '%s' mode", data.Config.Cluster.HopLimit, data.Config.Cluster.Mode),
			Detail:   "Hop limits only apply to strong consistency mode. In other modes, peer fetch is not hop-limited.",
			Evidence: fmt.Sprintf("hop_limit: %d, mode: %s", data.Config.Cluster.HopLimit, data.Config.Cluster.Mode),
			Action:   "/dashboard/config",
		}
	}
	return nil
}

// effectiveModeLabel returns a human-readable label for the current cluster
// mode, including the single-node case where no cluster listener is set.
func effectiveModeLabel(data InsightData) string {
	if data.Config.Listen.Cluster == "" {
		return "single-node (no listen.cluster)"
	}
	return string(data.Config.Cluster.Mode)
}

// strongModeInactive returns true when peer-fetch and HTTP fan-out are inert:
// either eventual mode or no cluster listener at all.
func strongModeInactive(data InsightData) bool {
	return data.Config.Listen.Cluster == "" || data.Config.Cluster.Mode != config.ClusterModeStrong
}

func ruleClusterPeerFetchConcurrencyNoEffect(data InsightData) *Insight {
	if data.Config.Cluster.PeerFetchConcurrency > 0 && strongModeInactive(data) {
		return &Insight{
			ID:       "cluster-peer-fetch-concurrency-no-effect",
			Severity: SeverityMed,
			Category: CategoryCluster,
			Title:    fmt.Sprintf("peer_fetch_concurrency=%d has no effect in %s mode", data.Config.Cluster.PeerFetchConcurrency, effectiveModeLabel(data)),
			Detail:   "Peer fetch concurrency only applies to strong consistency mode. In eventual or single-node mode, there is no peer fetch to bound.",
			Evidence: fmt.Sprintf("peer_fetch_concurrency: %d, mode: %s", data.Config.Cluster.PeerFetchConcurrency, effectiveModeLabel(data)),
			Action:   "/dashboard/config",
		}
	}
	return nil
}

func ruleClusterPeerMaxConnsNoEffect(data InsightData) *Insight {
	if data.Config.Cluster.PeerMaxConnsPerHost > 0 && strongModeInactive(data) {
		return &Insight{
			ID:       "cluster-peer-max-conns-no-effect",
			Severity: SeverityMed,
			Category: CategoryCluster,
			Title:    fmt.Sprintf("peer_max_conns_per_host=%d has no effect in %s mode", data.Config.Cluster.PeerMaxConnsPerHost, effectiveModeLabel(data)),
			Detail:   "Peer connection pipelining only applies to strong consistency mode. In eventual or single-node mode, there are no peer connections to pipeline.",
			Evidence: fmt.Sprintf("peer_max_conns_per_host: %d, mode: %s", data.Config.Cluster.PeerMaxConnsPerHost, effectiveModeLabel(data)),
			Action:   "/dashboard/config",
		}
	}
	return nil
}

func ruleClusterPeerIdleConnNoEffect(data InsightData) *Insight {
	if data.Config.Cluster.PeerMaxIdleConnDuration > 0 && strongModeInactive(data) {
		return &Insight{
			ID:       "cluster-peer-idle-conn-no-effect",
			Severity: SeverityMed,
			Category: CategoryCluster,
			Title:    fmt.Sprintf("peer_max_idle_conn_duration=%v has no effect in %s mode", data.Config.Cluster.PeerMaxIdleConnDuration, effectiveModeLabel(data)),
			Detail:   "Peer idle connection duration only applies to strong consistency mode. In eventual or single-node mode, there are no peer connections to keep alive.",
			Evidence: fmt.Sprintf("peer_max_idle_conn_duration: %v, mode: %s", data.Config.Cluster.PeerMaxIdleConnDuration, effectiveModeLabel(data)),
			Action:   "/dashboard/config",
		}
	}
	return nil
}

func ruleClusterPeerTCPFastOpenNoEffect(data InsightData) *Insight {
	if data.Config.Cluster.PeerTCPFastOpen != nil && *data.Config.Cluster.PeerTCPFastOpen && strongModeInactive(data) {
		return &Insight{
			ID:       "cluster-peer-tcp-fast-open-no-effect",
			Severity: SeverityMed,
			Category: CategoryCluster,
			Title:    fmt.Sprintf("peer_tcp_fast_open has no effect in %s mode", effectiveModeLabel(data)),
			Detail:   "TCP Fast Open on peer dials only applies to strong consistency mode. In eventual or single-node mode, there are no peer-bound dials to optimize.",
			Evidence: fmt.Sprintf("peer_tcp_fast_open: true, mode: %s", effectiveModeLabel(data)),
			Action:   "/dashboard/config",
		}
	}
	return nil
}

func ruleClusterTLSNoEffect(data InsightData) *Insight {
	tls := data.Config.Cluster.TLS
	if (tls.CABundle != "" || tls.CertFile != "" || tls.KeyFile != "") && strongModeInactive(data) {
		return &Insight{
			ID:       "cluster-tls-no-effect",
			Severity: SeverityMed,
			Category: CategoryCluster,
			Title:    fmt.Sprintf("cluster.tls has no effect in %s mode", effectiveModeLabel(data)),
			Detail:   "Cluster mTLS secures peer-fetch and HTTP fan-out RPCs, which only run in strong mode. Gossip uses memberlist's own transport.",
			Evidence: fmt.Sprintf("cluster.tls configured, mode: %s", effectiveModeLabel(data)),
			Action:   "/dashboard/config",
		}
	}
	return nil
}

func ruleNearCacheNotStrong(data InsightData) *Insight {
	nc := data.Config.Experimental.NearCache
	if nc != nil && nc.Enabled && strongModeInactive(data) {
		return &Insight{
			ID:       "near-cache-not-strong-mode",
			Severity: SeverityMed,
			Category: CategoryCluster,
			Title:    fmt.Sprintf("near_cache enabled but has no effect in %s mode", effectiveModeLabel(data)),
			Detail:   "The experimental near-cache lives inside the peer-ask path, which only runs in strong mode with a live cluster.",
			Evidence: fmt.Sprintf("near_cache.enabled: true, mode: %s", effectiveModeLabel(data)),
			Action:   "/dashboard/config",
		}
	}
	return nil
}

func ruleClusterPeerStale(data InsightData) *Insight {
	for _, p := range data.PeerResults {
		if p.Stale {
			return &Insight{
				ID:       "cluster-peer-stale",
				Severity: SeverityMed,
				Category: CategoryCluster,
				Title:    fmt.Sprintf("Peer %s is stale (unreachable)", p.Name),
				Detail:   "The peer is not responding to dashboard metrics fan-out. Last known data is being shown.",
				Evidence: fmt.Sprintf("peer: %s, stale: true", p.Name),
				Action:   "/dashboard/cluster",
			}
		}
	}
	return nil
}

// ── Config insights ──────────────────────────────────────────────────

func ruleConfigKeyQueryParams(data InsightData) *Insight {
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if len(r.Cache.Key.StripQueryParams) == 0 {
			path := r.Match.PathLabel()
			if strings.Contains(strings.ToLower(path), "search") || strings.Contains(strings.ToLower(path), "query") {
				triggered = append(triggered, r.Name)
			}
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "config-key-query-params",
		Severity: SeverityLow,
		Category: CategoryConfig,
		Title:    fmt.Sprintf("Route %s includes all query params in cache key", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) with search-like paths do not strip query params — each query variant creates a separate cache entry", len(triggered)),
		Evidence: "StripQueryParams is empty",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

func ruleConfigAllowSetCookie(data InsightData) *Insight {
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if r.Cache.AllowSetCookie != nil && *r.Cache.AllowSetCookie {
			triggered = append(triggered, r.Name)
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "config-allow-set-cookie",
		Severity: SeverityMed,
		Category: CategoryConfig,
		Title:    fmt.Sprintf("Route %s allows Set-Cookie in cache", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) allow Set-Cookie — may cache session-specific responses", len(triggered)),
		Evidence: "AllowSetCookie == true",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

// ruleConfigCookieBypassMissing fires when a route that stores responses
// receives cookie-bearing traffic without bypass_on_cookie (ADR-0054,
// issue #762). Storing is operator-visible: ttl_default > 0 or
// ttl_override > 0 make no-freshness responses storable — the exact knob
// that turns a personalized SSR page into a stored cross-user leak, because
// the Set-Cookie block (ADR-0012) never fires for origins that only READ the
// cookie. The traffic condition is measured: at least
// cookieBypassMinRequests requests in the window with at least
// cookieBypassMinCookiedPct% carrying a Cookie header — analytics noise
// alone won't fire it, and a route with real cookie traffic will.
func ruleConfigCookieBypassMissing(data InsightData) *Insight {
	var triggered []string
	var worstCookiedPct float64
	var worstEvidence string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if !isCacheEnabled(r) {
			continue
		}
		if r.Cache.BypassOnCookie != nil && *r.Cache.BypassOnCookie {
			continue
		}
		// A named-cookie bypass (issue #768) counts as coverage only when the
		// operator actually listed the session cookie: the rule cannot know
		// which cookie name personalizes the origin, so a non-empty list is
		// taken as the operator's explicit choice and suppresses the finding.
		if len(r.Cache.BypassOnCookieNames) > 0 {
			continue
		}
		storing := r.Cache.TTLDefault > 0 || r.Cache.TTLOverride > 0
		if !storing {
			continue
		}
		for _, rs := range data.RouteStats {
			if rs.Route != r.Name || rs.Requests < cookieBypassMinRequests {
				continue
			}
			cookiedPct := float64(rs.Cookied) / float64(rs.Requests) * 100
			if cookiedPct < cookieBypassMinCookiedPct {
				continue
			}
			triggered = append(triggered, r.Name)
			if cookiedPct > worstCookiedPct {
				worstCookiedPct = cookiedPct
				worstEvidence = fmt.Sprintf("cookied: %d / requests: %d (%.0f%%), ttl_default: %s, ttl_override: %s",
					rs.Cookied, rs.Requests, cookiedPct, r.Cache.TTLDefault, r.Cache.TTLOverride)
			}
			break
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "config-cookie-bypass-missing",
		Severity: SeverityMed,
		Category: CategoryConfig,
		Title:    fmt.Sprintf("Route %s caches cookie-bearing traffic without bypass_on_cookie", triggered[0]),
		Detail: fmt.Sprintf("%d route(s) store responses (ttl_default/ttl_override) while serving cookie-bearing requests without bypass_on_cookie — personalized content can be stored and served cross-user (ADR-0054)",
			len(triggered)),
		Evidence: worstEvidence,
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

// cookieBypassMinRequests and cookieBypassMinCookiedPct gate the
// cookie-bypass insight: small-sample routes and analytics-cookie-only
// noise must not fire it, but any route with a real cookied share will.
const (
	cookieBypassMinRequests   = 100
	cookieBypassMinCookiedPct = 5.0
)

func ruleConfigJitterZero(data InsightData) *Insight {
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if isCacheEnabled(r) && r.Cache.JitterPercent == 0 && r.Cache.TTLDefault > 0 {
			triggered = append(triggered, r.Name)
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "config-jitter-zero",
		Severity: SeverityLow,
		Category: CategoryConfig,
		Title:    fmt.Sprintf("Route %s has jitter=0", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) have no TTL jitter — synchronized expiries cause origin bursts", len(triggered)),
		Evidence: "JitterPercent == 0, TTL > 0",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

// ── Tier 1: Config-derived standing insights ─────────────────────────

func ruleConfigTLSBelow12(data InsightData) *Insight {
	mv := data.Config.TLS.MinVersion
	if mv == "" || data.Config.Listen.HTTPS == "" {
		return nil
	}
	if mv == config.TLSVersion1_2 || mv == config.TLSVersion1_3 {
		return nil
	}
	return &Insight{
		ID:       "config-tls-below-12",
		Severity: SeverityMed,
		Category: CategoryConfig,
		Title:    fmt.Sprintf("TLS min version is %s (below 1.2)", mv),
		Detail:   "TLS 1.0/1.1 are deprecated and vulnerable to known attacks",
		Evidence: fmt.Sprintf("min_version: %s", mv),
		Action:   "/dashboard/config",
	}
}

func ruleConfigClusterJoinNoListener(data InsightData) *Insight {
	if data.Config.Listen.Cluster != "" {
		return nil
	}
	if len(data.Config.Cluster.Join) == 0 {
		return nil
	}
	return &Insight{
		ID:       "config-cluster-join-no-listener",
		Severity: SeverityMed,
		Category: CategoryConfig,
		Title:    "Cluster join addresses configured but no cluster listener",
		Detail:   fmt.Sprintf("%d join address(es) configured but listen.cluster is empty", len(data.Config.Cluster.Join)),
		Evidence: fmt.Sprintf("join: %d entries, listen.cluster: empty", len(data.Config.Cluster.Join)),
		Action:   "/dashboard/config",
	}
}

func ruleConfigTracingSamplingZero(data InsightData) *Insight {
	if data.Config.Tracing.Endpoint == "" {
		return nil
	}
	if data.Config.Tracing.SamplingRate > 0 {
		return nil
	}
	return &Insight{
		ID:       "config-tracing-sampling-zero",
		Severity: SeverityLow,
		Category: CategoryConfig,
		Title:    "Tracing endpoint configured but sampling rate is 0",
		Detail:   "Traces are exported to the collector but nothing is sampled — no traces will be sent",
		Evidence: fmt.Sprintf("endpoint: %s, sampling: 0", data.Config.Tracing.Endpoint),
		Action:   "/dashboard/config",
	}
}

func ruleConfigPoolNoTimeout(data InsightData) *Insight {
	for _, pool := range data.Config.UpstreamPools {
		if pool.Connect.Timeout == 0 {
			return &Insight{
				ID:       "config-pool-no-timeout",
				Severity: SeverityMed,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Pool %s has no connect timeout", pool.Name),
				Detail:   "Without a connect timeout, origin can hang indefinitely and exhaust the connection pool",
				Evidence: fmt.Sprintf("pool: %s, connect_timeout: 0", pool.Name),
				Action:   "/dashboard/config",
			}
		}
	}
	return nil
}

func ruleConfigPoolNoMaxConnections(data InsightData) *Insight {
	for _, pool := range data.Config.UpstreamPools {
		if pool.Connect.MaxConcurrentFetches == 0 {
			return &Insight{
				ID:       "config-pool-no-max-connections",
				Severity: SeverityLow,
				Category: CategoryUpstream,
				Title:    fmt.Sprintf("Pool %s has no max concurrent fetches limit", pool.Name),
				Detail:   "Without a fetch concurrency limit, a slow origin can exhaust file descriptors",
				Evidence: fmt.Sprintf("pool: %s, max_concurrent_fetches: 0", pool.Name),
				Action:   "/dashboard/config",
			}
		}
	}
	return nil
}

func ruleConfigMaxObjectSizeUnset(data InsightData) *Insight {
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if isCacheEnabled(r) && r.Cache.MaxObjectSize == 0 {
			triggered = append(triggered, r.Name)
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "config-max-object-size-unset",
		Severity: SeverityLow,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Route %s has no max object size", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) have no MaxObjectSize — large responses can exhaust RAM", len(triggered)),
		Evidence: "MaxObjectSize == 0",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

var cachingHeaders = map[string]bool{
	"cache-control": true,
	"etag":          true,
	"last-modified": true,
	"vary":          true,
	"surrogate-key": true,
	"age":           true,
	"expires":       true,
}

func ruleConfigRouteStripsCacheHeaders(data InsightData) *Insight {
	var triggered []string
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		for _, h := range r.Response.HeaderRemove {
			if cachingHeaders[strings.ToLower(h)] {
				triggered = append(triggered, r.Name)
				break
			}
		}
	}
	if len(triggered) == 0 {
		return nil
	}
	return &Insight{
		ID:       "config-route-strips-cache-headers",
		Severity: SeverityMed,
		Category: CategoryConfig,
		Title:    fmt.Sprintf("Route %s strips caching headers", triggered[0]),
		Detail:   fmt.Sprintf("%d route(s) remove caching-relevant response headers (Cache-Control, ETag, etc.)", len(triggered)),
		Evidence: "HeaderRemove contains caching headers",
		Routes:   truncateRoutes(triggered),
		Action:   "/dashboard/config",
	}
}

// ── Tier 2: Existing ring data ────────────────────────────────────────

func ruleCacheHighEvictionRate(data InsightData) *Insight {
	if data.StoreStats.HotEntries < 100 {
		return nil
	}
	evictDelta := data.StoreStats.Evictions - data.PrevStoreStats.Evictions
	if evictDelta <= 0 {
		return nil
	}
	ratio := float64(evictDelta) / float64(data.StoreStats.HotEntries) * 100
	if ratio < 5 {
		return nil
	}
	sev := SeverityMed
	if ratio > 10 {
		sev = SeverityHigh
	}
	return &Insight{
		ID:       "cache-high-eviction-rate",
		Severity: sev,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Hot tier evicting %.1f%% of entries per cycle", ratio),
		Detail:   "High eviction rate indicates the hot tier is too small for the working set",
		Evidence: fmt.Sprintf("evictions_delta: %d, hot_entries: %d, ratio: %.1f%%", evictDelta, data.StoreStats.HotEntries, ratio),
		Action:   "/dashboard/config",
	}
}

func ruleCacheStaleHitRatioHigh(data InsightData) *Insight {
	var totalReqs, totalStale int64
	for _, b := range data.RequestBuckets {
		totalReqs += b.Requests
		totalStale += b.StaleHits
	}
	if totalReqs < 100 {
		return nil
	}
	ratio := float64(totalStale) / float64(totalReqs) * 100
	if ratio < 20 {
		return nil
	}
	return &Insight{
		ID:       "cache-stale-hit-ratio-high",
		Severity: SeverityLow,
		Category: CategoryCache,
		Title:    fmt.Sprintf("%.0f%% of hits are stale (SWR)", ratio),
		Detail:   "SWR is carrying the cache — the origin may be under-provisioned or TTLs are too short",
		Evidence: fmt.Sprintf("stale_hits: %d, requests: %d, ratio: %.1f%%", totalStale, totalReqs, ratio),
		Action:   "/dashboard/routes",
	}
}

func ruleCacheSWRConfiguredButUnused(data InsightData) *Insight {
	var totalMisses, totalStale int64
	for _, b := range data.RequestBuckets {
		totalMisses += b.Misses
		totalStale += b.StaleHits
	}
	if totalStale > 0 || totalMisses < 100 {
		return nil
	}
	swrRoutes := 0
	for i := range data.Config.Routes {
		r := &data.Config.Routes[i]
		if isCacheEnabled(r) && r.Cache.StaleWhileRevalidate > 0 {
			swrRoutes++
		}
	}
	if swrRoutes == 0 {
		return nil
	}
	return &Insight{
		ID:       "cache-swr-configured-but-unused",
		Severity: SeverityLow,
		Category: CategoryCache,
		Title:    "SWR configured but never serving stale",
		Detail:   fmt.Sprintf("%d route(s) have SWR but 0 stale hits with %d misses — SWR could have helped but didn't", swrRoutes, totalMisses),
		Evidence: fmt.Sprintf("stale_hits: 0, misses: %d, swr_routes: %d", totalMisses, swrRoutes),
		Action:   "/dashboard/config",
	}
}

func ruleAnomalyLatencyP99Spike(data InsightData) *Insight {
	n := len(data.RequestBuckets)
	if n < 7 {
		return nil
	}
	current := data.RequestBuckets[n-1]
	prev := data.RequestBuckets[n-6 : n-1]
	currentP99 := current.LatHist.Percentile(0.99)
	if currentP99 == 0 {
		return nil
	}
	var prevSum int64
	count := 0
	for _, b := range prev {
		p := b.LatHist.Percentile(0.99)
		if p > 0 {
			prevSum += p
			count++
		}
	}
	if count == 0 {
		return nil
	}
	avgPrev := float64(prevSum) / float64(count)
	if avgPrev == 0 {
		return nil
	}
	ratio := float64(currentP99) / avgPrev
	if ratio < 2 {
		return nil
	}
	sev := SeverityMed
	if ratio > 3 {
		sev = SeverityHigh
	}
	return &Insight{
		ID:       "anomaly-latency-p99-spike",
		Severity: sev,
		Category: CategoryAnomaly,
		Title:    fmt.Sprintf("p99 latency spike: %dms (%.1fx above average)", currentP99, ratio),
		Detail:   "Recent p99 latency is significantly higher than the preceding window",
		Evidence: fmt.Sprintf("current_p99: %dms, avg_prev_p99: %.0fms, ratio: %.1f", currentP99, avgPrev, ratio),
		Action:   "/dashboard/performance",
	}
}

func ruleAnomalyRevalidationStorm(data InsightData) *Insight {
	n := len(data.RequestBuckets)
	if n < 7 {
		return nil
	}
	current := data.RequestBuckets[n-1].Revalidated
	if current == 0 {
		return nil
	}
	prev := data.RequestBuckets[n-6 : n-1]
	var prevSum int64
	count := 0
	for _, b := range prev {
		if b.Revalidated > 0 {
			prevSum += b.Revalidated
			count++
		}
	}
	if count == 0 {
		return nil
	}
	avgPrev := float64(prevSum) / float64(count)
	if avgPrev == 0 {
		return nil
	}
	ratio := float64(current) / avgPrev
	if ratio < 3 {
		return nil
	}
	return &Insight{
		ID:       "anomaly-revalidation-storm",
		Severity: SeverityMed,
		Category: CategoryAnomaly,
		Title:    fmt.Sprintf("Revalidation storm: %d revalidations (%.1fx above average)", current, ratio),
		Detail:   "Sudden spike in conditional requests — TTLs may have expired simultaneously",
		Evidence: fmt.Sprintf("current: %d, avg_prev: %.0f, ratio: %.1f", current, avgPrev, ratio),
		Action:   "/dashboard/routes",
	}
}

func ruleUpstreamTargetErrorStreak(data InsightData) *Insight {
	for pool, targets := range data.PoolHealth {
		for _, t := range targets {
			if t.Healthy && t.ConsecutiveErrors >= 5 {
				return &Insight{
					ID:       "upstream-target-error-streak",
					Severity: SeverityMed,
					Category: CategoryUpstream,
					Title:    fmt.Sprintf("Target %s has %d consecutive errors (still healthy)", t.Addr, t.ConsecutiveErrors),
					Detail:   fmt.Sprintf("Pool %s target is about to be passively ejected", pool),
					Evidence: fmt.Sprintf("target: %s, errors: %d, pool: %s", t.Addr, t.ConsecutiveErrors, pool),
					Action:   "/dashboard/config",
				}
			}
		}
	}
	return nil
}

func ruleCacheHotTierCritical(data InsightData) *Insight {
	hotMax := int64(data.Config.Storage.HotMaxBytes)
	if hotMax <= 0 {
		return nil
	}
	pct := float64(data.StoreStats.HotBytes) / float64(hotMax) * 100
	if pct < 95 {
		return nil
	}
	if pct > 100 {
		pct = 100
	}
	return &Insight{
		ID:       "cache-hot-tier-critical",
		Severity: SeverityHigh,
		Category: CategoryCache,
		Title:    fmt.Sprintf("Hot tier at %.0f%% capacity (critical)", pct),
		Detail:   "Hot tier is nearly full — new entries will evict existing ones immediately",
		Evidence: fmt.Sprintf("hot_bytes: %d, hot_max: %d, pct: %.1f%%", data.StoreStats.HotBytes, hotMax, pct),
		Action:   "/dashboard/config",
	}
}

func ruleCacheWarmEntriesZero(data InsightData) *Insight {
	if data.Config.Storage.WarmMaxBytes <= 0 {
		return nil
	}
	if data.StoreStats.WarmEntries > 0 {
		return nil
	}
	return &Insight{
		ID:       "cache-warm-entries-zero",
		Severity: SeverityLow,
		Category: CategoryCache,
		Title:    "Warm tier configured but empty",
		Detail:   "WarmMaxBytes is set but WarmEntries is 0 — the warm tier is not receiving objects",
		Evidence: fmt.Sprintf("warm_entries: 0, warm_max_bytes: %d", data.Config.Storage.WarmMaxBytes),
		Action:   "/dashboard/config",
	}
}

func ruleClusterBroadcastFailures(data InsightData) *Insight {
	if data.BroadcastFailures <= 0 {
		return nil
	}
	return &Insight{
		ID:       "cluster-broadcast-failures",
		Severity: SeverityMed,
		Category: CategoryCluster,
		Title:    fmt.Sprintf("%d cluster broadcast failures", data.BroadcastFailures),
		Detail:   "Invalidation fan-out to peers is failing — some peers may not receive purges or bans",
		Evidence: fmt.Sprintf("broadcast_failures: %d", data.BroadcastFailures),
		Action:   "/dashboard/cluster",
	}
}

func ruleCDNLastError(data InsightData) *Insight {
	if !data.CDNStatus.Enabled || data.CDNStatus.LastError == "" {
		return nil
	}
	return &Insight{
		ID:       "cdn-last-error",
		Severity: SeverityMed,
		Category: CategoryCDN,
		Title:    fmt.Sprintf("%s last error: %s", data.CDNStatus.Provider, data.CDNStatus.LastError),
		Detail:   "The last propagation attempt failed. The CDN may be serving stale content.",
		Evidence: fmt.Sprintf("last_error: %s", data.CDNStatus.LastError),
		Action:   "/dashboard/invalidation",
	}
}

func ruleCDNPurgeSkipped(data InsightData) *Insight {
	if data.CDNPurgeSkipped <= 0 {
		return nil
	}
	return &Insight{
		ID:       "cdn-purge-skipped",
		Severity: SeverityLow,
		Category: CategoryCDN,
		Title:    fmt.Sprintf("%d CDN purges skipped", data.CDNPurgeSkipped),
		Detail:   "Invalidations, or parts of them, are not reaching a CDN: its purge API cannot express them, or the input maps to nothing there. The CDN may lag behind the local cache.",
		Evidence: fmt.Sprintf("purge_skipped: %d", data.CDNPurgeSkipped),
		Action:   "/dashboard/invalidation",
	}
}

func ruleClusterPeerHealthDegraded(data InsightData) *Insight {
	for peer, uptime := range data.PeerHealth {
		if uptime < 90 {
			return &Insight{
				ID:       "cluster-peer-health-degraded",
				Severity: SeverityLow,
				Category: CategoryCluster,
				Title:    fmt.Sprintf("Peer %s uptime %.0f%%", peer, uptime),
				Detail:   "Peer uptime is below 90% over the 30-minute window — check network or node health",
				Evidence: fmt.Sprintf("peer: %s, uptime: %.1f%%", peer, uptime),
				Action:   "/dashboard/cluster",
			}
		}
	}
	return nil
}

// ── Helpers ──────────────────────────────────────────────────────────

func truncateRoutes(routes []string) []string {
	if len(routes) <= 5 {
		return routes
	}
	return routes[:5]
}

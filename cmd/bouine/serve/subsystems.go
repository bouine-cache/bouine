package serve

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cloudflare"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/dashboard/templates"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/runtime/shutdown"
	"github.com/bouine-cache/bouine/internal/runtime/supervised"
	"github.com/bouine-cache/bouine/internal/storage/wal"
	"github.com/bouine-cache/bouine/internal/storage/warm"
	"github.com/bouine-cache/bouine/pkg/api"
)

// initSubsystems creates all subsystem instances and wires them together.
func (e *engine) initSubsystems(ctx context.Context, seq *shutdown.Sequencer) (*runState, func(), error) {
	originMetrics := origin.RegisterMetrics(e.metrics.Registry)
	pools, err := e.buildPools(originMetrics)
	if err != nil {
		return nil, func() {}, err
	}
	// Warm metrics only when configured; else misleading bouine_warm_* collectors on warm-less nodes.
	var warmMetrics *warm.Metrics
	var walMetrics *wal.Metrics
	if e.cfg.Storage.WarmDir != "" {
		warmMetrics = warm.RegisterMetrics(e.metrics.Registry)
		walMetrics = wal.RegisterMetrics(e.metrics.Registry)
	}
	store, err := e.buildStore(warmMetrics, walMetrics, pools)
	if err != nil {
		return nil, func() {}, err
	}

	dpMetrics := observability.NewDataPlaneMetrics(e.metrics.Registry)
	dpMetrics.SetAccessLog(e.logger, observability.DefaultKeySampleRate)

	dpMetrics.HotStoreMaxBytes.Set(float64(e.cfg.Storage.HotMaxBytes.Bytes()))
	dpMetrics.WarmStoreMaxBytes.Set(float64(e.cfg.Storage.WarmMaxBytes.Bytes()))
	// Marks init; a restart jump here explains histogram count discontinuities.
	dpMetrics.MetricsResetTotal.Inc()

	startupMetrics := observability.NewStartupMetrics(e.metrics.Registry)

	// Fall back to the chassis-injected OTLP endpoint env var when YAML omits tracing.endpoint.
	endpoint := e.cfg.Tracing.Endpoint
	if endpoint == "" {
		endpoint = os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	}

	shutdownTracer, err := tracing.InitTracer(ctx, tracing.TracingConfig{
		Endpoint:     endpoint,
		ServiceName:  e.cfg.Tracing.ServiceName,
		SamplingRate: e.cfg.Tracing.SamplingRate,
	})
	if err != nil {
		e.logger.Warn("tracing init failed, continuing without traces", "error", err)
	}

	token := e.resolveAdminToken()
	rings, snapshotPath := e.initRings()
	dpMetrics.Rings = rings

	clusterNode, peerFetcher, broadcaster, peersFn, clusterMetrics := e.initCluster(ctx, token)

	cfCtx, cfCancel := context.WithCancel(context.Background()) //nolint:gosec // G118: cfCancel is stored in runState and called during shutdown
	cfProp := e.initCloudflare(dpMetrics, cfCtx)                //nolint:contextcheck // detached lifecycle for CF async goroutines

	rings.HeaderRing = observability.NewOriginHeaderRing()

	// Experimental peer near-cache (ADR-0088): one shared instance
	// per engine — every selected route Handler, fast path and
	// invalidation surface serves from and reaches the same near
	// entries.
	nearCache := e.buildNearCache(clusterNode != nil)

	rs := &runState{
		store:          store,
		pools:          pools,
		dpMetrics:      dpMetrics,
		rings:          rings,
		snapshotPath:   snapshotPath,
		token:          token,
		clusterNode:    clusterNode,
		peerFetcher:    peerFetcher,
		broadcaster:    broadcaster,
		peersFn:        peersFn,
		clusterMetrics: clusterMetrics,
		hotSets:        e.hotSetsMetric(),
		reloads:        e.reloadMetrics(),
		reloadG:        supervised.NewGroup(ctx, e.logger),
		warmMetrics:    warmMetrics,
		walMetrics:     walMetrics,
		startupMetrics: startupMetrics,
		cfProp:         cfProp,
		cfCancel:       cfCancel,
		seq:            seq,
		nearCache:      nearCache,
		nearRoutes:     nearRouteAllowlist(e.cfg.Experimental.NearCache),
	}
	return rs, shutdownTracer, nil
}

func (e *engine) resolveAdminToken() string {
	// Env var wins so tokens can be injected via Vault without baking into the ConfigMap.
	if token := os.Getenv("BOUINE_ADMIN_TOKEN"); token != "" {
		return token
	}

	token := e.cfg.Admin.Token
	if token == "" {
		tok := make([]byte, 16)
		_, _ = rand.Read(tok)
		token = hex.EncodeToString(tok)
		e.logger.Warn("admin token not configured — using auto-generated token",
			"token", token,
			"hint", "set admin.token in config or BOUINE_ADMIN_TOKEN env var to silence this warning")
	}
	return token
}

// buildNearCache constructs the engine's shared experimental
// near-cache (ADR-0088): one instance injected into every selected
// route Handler, fast path and invalidation surface, so invalidation
// applied through any surface reaches the same near entries. Nil
// unless experimental.near_cache.enabled — the disabled deployment
// costs nothing (every *cache.NearCache method is nil-safe).
//
// clusterLive reports whether the gossip cluster actually came up. The
// near branch lives inside the peer-ask path (both the H1 fast path
// and the slow path), which only runs in strong mode with a live
// cluster: an enabled-but-inert feature is a config the operator
// should hear about, not silently ignore, so the inert shapes log a
// warning.
func (e *engine) buildNearCache(clusterLive bool) *cache.NearCache {
	nc := e.cfg.Experimental.NearCache
	if nc == nil || !nc.Enabled {
		return nil
	}
	nearMetrics := observability.NewNearCacheMetrics()
	e.metrics.Registry.MustRegister(nearMetrics.Hits, nearMetrics.Admissions, nearMetrics.Invalidations)
	near := cache.NewNearCache(cache.NearCacheConfig{
		MaxBytes:       int64(nc.MaxBytes),
		MaxTTL:         nc.MaxTTL,
		MaxObjectBytes: int64(nc.MaxObjectSize),
		Counters: cache.NearCacheCounters{
			Hits:          nearMetrics.Hits,
			Admissions:    nearMetrics.Admissions,
			Invalidations: nearMetrics.Invalidations,
		},
	})
	// The settings in effect, not the raw config: a zero means "use the
	// built-in default" there.
	e.logger.Info("experimental near-cache enabled",
		"max_bytes", near.MaxBytes(), "max_object_size", near.MaxObjectBytes(),
		"max_ttl", near.MaxTTL().String(),
		"routes", len(nc.Routes))
	if len(nc.Routes) == 0 {
		e.logger.Warn("experimental near-cache enabled but no routes selected (experimental.near_cache.routes is empty): the near path runs nowhere")
	}
	if e.cfg.Cluster.Mode != config.ClusterModeStrong || !clusterLive {
		e.logger.Warn("experimental near-cache enabled but the cluster is not in strong mode: the near path never runs")
	}
	return near
}

// nearRouteAllowlist resolves experimental.near_cache.routes into the
// set of route names the feature may act on (ADR-0088 am #2). Nil
// config (feature off) or an empty list yields a set that selects
// nothing — the fail-closed rollout shape. Names here are the
// post-validation route names (validateRoute derives them when unset,
// same normalization the engine's route table sees), and
// config.Validate has already rejected names matching no route.
func nearRouteAllowlist(nc *config.NearCacheConfig) map[string]bool {
	if nc == nil || len(nc.Routes) == 0 {
		return nil
	}
	m := make(map[string]bool, len(nc.Routes))
	for _, r := range nc.Routes {
		m[r] = true
	}
	return m
}

// nearCacheFor resolves the route-scoped near-cache instance for one
// route: the shared instance when the route's name is allowlisted,
// nil otherwise (unnamed routes never are — their names are derived
// at validation, so every route HAS a name by this point). A nil
// result scopes the route out: its Handler and the fast path built
// from it carry no near branch, and admission on that route never
// runs, so no near entry can ever exist for its keys.
func (rs *runState) nearCacheFor(route string) *cache.NearCache {
	if rs.nearCache == nil || !rs.nearRoutes[route] {
		return nil
	}
	return rs.nearCache
}

func (e *engine) initRings() (*observability.Rings, string) {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "bouine"
	}
	rings := observability.NewRings(hostname)
	rings.URL.SetSampleRate(e.cfg.URLRingSampleRate)
	snapshotPath := ""
	if e.cfg.Storage.WarmDir != "" {
		snapshotPath = e.cfg.Storage.WarmDir + "/metrics.snap"
	}
	if snapshotPath != "" {
		if err := rings.Load(snapshotPath); err != nil {
			e.logger.Warn("rings snapshot load failed", "error", err)
		}
	}
	return rings, snapshotPath
}

func (e *engine) initCluster(
	ctx context.Context,
	token string,
) (*cluster.Cluster, *cluster.PeerFetcher, *cluster.Broadcaster, func() []api.PeerInfo, *cluster.Metrics) {
	if e.cfg.Listen.Cluster == "" {
		return nil, nil, nil, nil, nil
	}

	clusterNode, err := e.buildCluster(ctx)
	if err != nil {
		e.logger.Error("cluster init failed", "error", err)
		return nil, nil, nil, nil, nil
	}

	var clusterTLS *tls.Config
	if e.cfg.Cluster.TLS.CABundle != "" {
		clusterTLS, err = buildClusterTLSConfig(e.cfg.Cluster.TLS)
		if err != nil {
			e.logger.Error("cluster TLS failed", "error", err)
			return nil, nil, nil, nil, nil
		}
	}

	clusterMetrics := cluster.RegisterMetrics(e.metrics.Registry)
	clusterMetrics.SetMode(string(e.cfg.Cluster.Mode))
	clusterNode.SetMetrics(clusterMetrics)

	peerFetcher := cluster.NewPeerFetcherWithConfig(cluster.PeerFetcherConfig{
		TLSConfig:           clusterTLS,
		HopLimit:            e.cfg.Cluster.HopLimit,
		MaxConnsPerHost:     e.cfg.Cluster.PeerMaxConnsPerHost,
		MaxIdleConnDuration: e.cfg.Cluster.PeerMaxIdleConnDuration,
		FetchConcurrency:    e.cfg.Cluster.PeerFetchConcurrency,
		DialControl:         outboundFastOpenDialControl(e.cfg.Cluster.PeerTCPFastOpen, "peer", e.logger),
	}, e.metrics.Registry, e.logger)
	clusterNode.SetOnPeerRetired(peerFetcher.RetireAddress, peerFetcher.UnretireAddress)
	broadcaster := cluster.NewBroadcaster(clusterNode, peerFetcher, token)

	if e.cfg.Cluster.HopLimit > 0 && e.cfg.Cluster.Mode != config.ClusterModeStrong {
		e.logger.Warn("cluster.hop_limit has no effect in non-strong mode",
			"mode", e.cfg.Cluster.Mode, "hop_limit", e.cfg.Cluster.HopLimit)
	}

	return clusterNode, peerFetcher, broadcaster, clusterNode.Members, clusterMetrics
}

func (e *engine) initCloudflare(dpMetrics *observability.DataPlaneMetrics, closeCtx context.Context) *cloudflare.Propagator {
	cfAPIToken := e.cfg.Cloudflare.APIToken
	if cfAPIToken == "" {
		cfAPIToken = os.Getenv("CF_API_TOKEN")
	}
	cfAPITokens := e.cfg.Cloudflare.APITokens
	if len(cfAPITokens) == 0 {
		if envTokens := os.Getenv("CF_API_TOKENS"); envTokens != "" {
			cfAPITokens = strings.Split(envTokens, ",")
			for i := range cfAPITokens {
				cfAPITokens[i] = strings.TrimSpace(cfAPITokens[i])
			}
		}
	}
	var cfInvalidator cloudflare.Invalidator
	if e.cfg.Cloudflare.ZoneID != "" && (cfAPIToken != "" || len(cfAPITokens) > 0) {
		cfClient, cfErr := cloudflare.New(cloudflare.Config{
			ZoneID:    e.cfg.Cloudflare.ZoneID,
			APIToken:  cfAPIToken,
			APITokens: cfAPITokens,
			Timeout:   e.cfg.Cloudflare.Timeout,
		})
		if cfErr != nil {
			e.logger.Warn("cloudflare init failed — propagation disabled", "error", cfErr)
		} else {
			cfInvalidator = cfClient
			if pool := cfClient.TokenPool(); pool != nil {
				pool.OnRotate(func(idx int) {
					dpMetrics.CFTokenRotated.Inc()
					dpMetrics.CFTokenAvailable.Set(float64(pool.AvailableCount()))
				})
			}
			e.logger.Info("cloudflare invalidation enabled",
				"zone", cfClient.ZoneID(),
				"async", e.cfg.Cloudflare.IsAsync(),
				"propagate", e.cfg.Cloudflare.Propagate,
				"token_count", 1+len(cfAPITokens))
		}
	}
	// Purge-by-URL shares a per-account CF rate limit; unbatched writes exhaust it fast.
	if e.cfg.Cloudflare.Propagate.Writes && e.cfg.Cloudflare.Batch.MaxBatchSize == 0 {
		e.logger.Warn("cloudflare propagate.writes enabled without batching: every origin write sends one purge-by-URL call; enable cloudflare.batch under write-heavy traffic")
	}
	return cloudflare.NewPropagator(cfInvalidator, e.cfg.Cloudflare, dpMetrics, e.logger, closeCtx)
}

// buildClusterMeta constructs the cluster metadata card for the dashboard.
func (e *engine) buildClusterMeta(rs *runState) templates.ClusterMeta {
	meta := templates.ClusterMeta{
		ProtocolVersion:  cluster.ClusterProtocolVersion,
		PeerFetchTimeout: cluster.PeerFetchTimeout.String(),
	}
	// Effective values (incl. defaults) so the card cannot drift from runtime behavior.
	joinTimeout := e.cfg.Cluster.JoinTimeout
	if joinTimeout == 0 {
		joinTimeout = defaultJoinTimeout
	}
	meta.JoinRetryBudget = fmt.Sprintf("%s · %s step", joinTimeout, joinRetryInterval)
	if rs.clusterNode != nil {
		nodeCfg := rs.clusterNode.Config()
		meta.VirtualNodes = nodeCfg.VirtualNodes
		meta.Mode = string(rs.clusterNode.Mode())
		if nodeCfg.PushPullInterval > 0 {
			meta.GossipInterval = nodeCfg.PushPullInterval.String()
		} else {
			meta.GossipInterval = cluster.DefaultPushPullInterval.String()
		}
	} else {
		meta.Mode = "single-node"
	}
	// Unset hop_limit means MaxHops; show the effective value, not a misleading 0.
	meta.HopLimit = cluster.MaxHops
	if e.cfg.Cluster.HopLimit > 0 {
		meta.HopLimit = e.cfg.Cluster.HopLimit
	}
	return meta
}

// insightsPoolHealth returns a closure snapshotting pool target health for the dashboard.
func insightsPoolHealth(rs *runState) func() map[string][]origin.TargetStatus {
	return func() map[string][]origin.TargetStatus {
		if rs.pools == nil {
			return nil
		}
		out := make(map[string][]origin.TargetStatus, len(rs.pools))
		for name, p := range rs.pools {
			out[name] = p.Targets()
		}
		return out
	}
}

// insightsHeaderAudit returns a closure snapshotting the header audit ring for the dashboard.
func insightsHeaderAudit(rs *runState) func() map[string]observability.HeaderAuditSummary {
	return func() map[string]observability.HeaderAuditSummary {
		if rs.rings.HeaderRing == nil {
			return nil
		}
		return rs.rings.HeaderRing.HeaderAudit()
	}
}

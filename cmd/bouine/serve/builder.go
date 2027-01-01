package serve

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/platform"
	"github.com/bouine-cache/bouine/internal/server"
	"github.com/bouine-cache/bouine/internal/staticfile"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/storage/wal"
	"github.com/bouine-cache/bouine/internal/storage/warm"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// buildStore returns a TieredStore (hot+warm+WAL) when WarmDir is set, else a HotStore;
// non-nil metrics are injected, non-empty pools arm the reaper grace gate (ADR-0051).
func (e *engine) buildStore(warmMetrics *warm.Metrics, walMetrics *wal.Metrics, pools map[string]*origin.Pool) (storage.Store, error) {
	hotAlgo := e.cfg.Storage.HotEvictionAlgorithm
	if hotAlgo == "" {
		hotAlgo = e.cfg.Storage.EvictionAlgorithm
	}
	warmAlgo := e.cfg.Storage.WarmEvictionAlgorithm
	if warmAlgo == "" {
		warmAlgo = e.cfg.Storage.EvictionAlgorithm
	}
	hotCfg := storage.HotConfig{
		MaxBytes:             e.cfg.Storage.HotMaxBytes.Bytes(),
		Slab:                 e.cfg.Storage.HotMmapSlab,
		HotEvictionAlgorithm: hotAlgo,
		BanTTL:               e.cfg.Cluster.BanTTL,
	}
	if len(pools) > 0 {
		hotCfg.MayReap = mayReapDecider(pools)
	}
	if e.cfg.Storage.WarmDir == "" {
		return storage.NewHotStore(hotCfg), nil
	}
	return storage.NewTieredStore(storage.TieredConfig{
		Hot:                    hotCfg,
		Warm:                   &warm.Config{Dir: e.cfg.Storage.WarmDir, MaxBytes: e.cfg.Storage.WarmMaxBytes.Bytes(), MaxEntries: e.cfg.Storage.WarmMaxEntries, SegmentCacheSize: e.cfg.Storage.SegmentCacheSize, MaxDiskBytes: e.cfg.Storage.WarmMaxDiskBytes.Bytes(), MinFreeDisk: e.cfg.Storage.MinFreeDisk.Bytes(), Preallocate: e.cfg.Storage.WarmPreallocate.Bytes(), WarmEvictionAlgorithm: warmAlgo},
		WALDir:                 e.cfg.Storage.WarmDir + "/bouine.wal",
		BodyThreshold:          e.cfg.Storage.BodyThreshold.Bytes(),
		WarmSyncInterval:       e.cfg.Storage.WarmSyncInterval,
		WarmSyncBatchSize:      e.cfg.Storage.WarmSyncBatchSize,
		WALSyncInterval:        e.cfg.Storage.WALSyncInterval,
		CompactStartupDelay:    e.cfg.Storage.CompactStartupDelay,
		CompactInterval:        e.cfg.Storage.CompactInterval,
		CheckpointInterval:     e.cfg.Storage.CheckpointInterval,
		CheckpointWALThreshold: e.cfg.Storage.CheckpointWALThreshold,
		TombstoneQueueSize:     e.cfg.Storage.TombstoneQueueSize,
		TombstoneDrainInterval: e.cfg.Storage.TombstoneDrainInterval,
		Logger:                 e.logger,
		WarmMetrics:            warmMetrics,
		WALMetrics:             walMetrics,
	})
}

// mayReapDecider builds the TTL-reaper grace gate (ADR-0051): graced entries
// reap only while their pool has a healthy target; ungraced/pool-less always reap.
func mayReapDecider(pools map[string]*origin.Pool) func(obj *api.Object) bool {
	return func(obj *api.Object) bool {
		if !obj.KeepGrace {
			return true
		}
		p, ok := pools[obj.Pool]
		if !ok {
			return true
		}
		return p.HasHealthyTarget()
	}
}

// buildCluster builds the gossip node; POD_IP (K8s Downward API) yields routable
// cluster/admin/data advertise addresses, hostname values resolved with retries.
func (e *engine) buildCluster(ctx context.Context) (*cluster.Cluster, error) {
	hostname := e.cfg.Cluster.NodeName
	if hostname == "" {
		hostname, _ = os.Hostname()
	}
	if hostname == "" {
		hostname = "bouine"
	}

	// POD_IP makes advertised addrs routable; bind addrs like ":9000" are unreachable cross-pod.
	advertiseAddr := ""
	peerInfo := api.PeerInfo{
		Name:      hostname,
		Addr:      e.cfg.Listen.Cluster,
		AdminAddr: e.cfg.Listen.Admin,
		DataAddr:  e.cfg.Listen.HTTP,
		// Rides gossip metadata for upgrade-mismatch warnings (issue #971); old peers ignore it.
		Version: buildinfo.Version,
		Weight:  1.0,
	}
	if podIP := os.Getenv("POD_IP"); podIP != "" {
		// memberlist rejects hostnames for AdvertiseAddr, so resolve the POD_IP hostname to an IP.
		resolvedIP := podIP
		if net.ParseIP(podIP) == nil {
			// DNS may lag container startup in Compose; retry before giving up.
			for i := range 5 {
				addrs, err := net.DefaultResolver.LookupHost(ctx, podIP)
				if err == nil && len(addrs) > 0 {
					resolvedIP = addrs[0]
					break
				}
				if i < 4 {
					time.Sleep(time.Duration(i+1) * 500 * time.Millisecond)
				}
			}
			if resolvedIP == podIP {
				e.logger.Warn("cluster: could not resolve POD_IP hostname after retries, using as-is",
					"pod_ip", podIP)
			}
		}
		advertiseAddr = resolvedIP + ":" + listenPort(e.cfg.Listen.Cluster, "8443")
		peerInfo.Addr = advertiseAddr
		peerInfo.AdminAddr = resolvedIP + ":" + listenPort(e.cfg.Listen.Admin, "9000")
		peerInfo.DataAddr = resolvedIP + ":" + listenPort(e.cfg.Listen.HTTP, "80")
	}

	//nolint:contextcheck // cluster.New takes no context; the gossip apply loop it starts is stopped by Close and bounds each apply by its own timeout
	return cluster.New(cluster.Config{
		NodeName:          hostname,
		BindAddr:          e.cfg.Listen.Cluster,
		AdvertiseAddr:     advertiseAddr,
		Join:              e.cfg.Cluster.Join,
		PeerInfo:          peerInfo,
		Logger:            e.logger,
		Mode:              e.cfg.Cluster.Mode,
		HandoffQueueDepth: e.cfg.Cluster.HandoffQueueDepth,
	})
}

// listenPort extracts the port number from a ":port" bind address,
// falling back to defaultPort when the address is empty or unparseable.
func listenPort(addr, defaultPort string) string {
	if addr == "" {
		return defaultPort
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil || port == "" {
		return defaultPort
	}
	return port
}

// stripPrefixFastHTTP strips the prefix before next (static routes); proxied routes
// strip inside cache.Handler — both share StripRequestURI so semantics are defined once.
func stripPrefixFastHTTP(prefix string, next fasthttp.RequestHandler) fasthttp.RequestHandler {
	prefixBytes := []byte(prefix)
	return func(ctx *fasthttp.RequestCtx) {
		// StripRequestURI returns the URI unchanged when no strip applies; re-setting is a no-op.
		ctx.Request.SetRequestURIBytes(cache.StripRequestURI(prefixBytes, ctx.RequestURI()))
		next(ctx)
	}
}

// pathRewriteFastHTTP applies the compiled path_rewrite before next; the regex
// sibling of stripPrefixFastHTTP (static routes without cache).
func pathRewriteFastHTTP(rw *cache.PathRewrite, next fasthttp.RequestHandler) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		rw.Apply(&ctx.Request)
		next(ctx)
	}
}

// buildPathRewrite compiles request.path_rewrite into a cache.PathRewrite;
// nil when unset.
func buildPathRewrite(rc config.Route) *cache.PathRewrite {
	pw := rc.Request.PathRewrite
	if pw.Match == "" || pw.Replace == "" {
		return nil
	}
	return cache.NewPathRewrite(pw.Match, pw.Replace)
}

// buildForwardedPolicy maps the validated request.forwarded block (issue #769);
// zero policy when unset.
func buildForwardedPolicy(rc config.Route) cache.ForwardedPolicy {
	f := rc.Request.Forwarded
	return cache.ForwardedPolicy{
		ClientIP:  f.ClientIP,
		Proto:     f.Proto,
		Host:      f.Host,
		Via:       f.Via,
		MaxAppend: f.MaxAppend,
	}
}

// buildHandler assembles the per-listener stack: tracing → metrics → router.
func (e *engine) buildHandler(rs *runState) fasthttp.RequestHandler {
	router := e.buildRouter(rs)
	// Retained for the routed H1 fast path (issue #696); set before listeners start.
	rs.router = router
	// Attribute by pool, not route: labels stay bounded by pool config.
	poolNames := make([]string, 0, len(e.cfg.UpstreamPools))
	for _, pc := range e.cfg.UpstreamPools {
		poolNames = append(poolNames, pc.Name)
	}
	rs.dpMetrics.PreResolveRoutes(poolNames)
	// Same config slice the classifier was built from, so outputs hit pre-resolved slots.
	rs.dpMetrics.PreResolveTrafficClasses(rs.trafficClassify.ClassNames())
	// The data-plane middleware measures per-request durations with this
	// clock and the histogram resolves 0.5ms, so it stays on the precise
	// CoarseNow (= time.Now): it runs on the fallback path only, never the
	// hit path, so the cached clock would buy nothing and quantize
	// sub-millisecond responses (404s, static routes) to 0.
	rs.dpMetrics.SetNowFunc(platform.CoarseNow)

	// ServeRequest is synchronous, so reading ctx.Response after it returns is race-free.
	metricsWrapped := rs.dpMetrics.FastHTTPMiddleware(router.ServeRequest)
	return tracing.FastHTTPMiddleware("bouine.pipeline", metricsWrapped)
}

// trafficClassSpecs maps config traffic classes onto the server layer's spec type.
func trafficClassSpecs(classes []config.TrafficClass) []server.TrafficClassSpec {
	if len(classes) == 0 {
		return nil
	}
	specs := make([]server.TrafficClassSpec, len(classes))
	for i := range classes {
		specs[i] = server.TrafficClassSpec{Name: classes[i].Name, Hosts: classes[i].Hosts}
	}
	return specs
}

// buildPools builds one origin.Pool per upstream_pools entry, keyed by name.
func (e *engine) buildPools(metrics *origin.Metrics) (map[string]*origin.Pool, error) {
	pools := make(map[string]*origin.Pool, len(e.cfg.UpstreamPools))
	for _, pc := range e.cfg.UpstreamPools {
		p, err := origin.NewPool(buildPoolConfig(pc, e.logger, metrics))
		if err != nil {
			return nil, err
		}
		pools[pc.Name] = p
	}
	return pools, nil
}

// buildPoolConfig maps a pool's config into origin.PoolConfig; zeros default
// inside origin.NewPool.
func buildPoolConfig(pc config.UpstreamPool, logger observability.Logger, metrics *origin.Metrics) origin.PoolConfig {
	return origin.PoolConfig{
		Name:                  pc.Name,
		Targets:               pc.Targets,
		Logger:                logger,
		Consecutive5xx:        pc.Health.Passive.Consecutive5xx,
		EjectFor:              pc.Health.Passive.EjectFor,
		HedgeTimeout:          buildHedgeTimeout(pc),
		PreserveHost:          pc.Connect.PreserveHost,
		Metrics:               metrics,
		DialTimeout:           pc.Connect.Timeout,
		KeepAlive:             pc.Connect.KeepAlive,
		MaxConcurrentFetches:  pc.Connect.MaxConcurrentFetches,
		MaxIdleConnDuration:   pc.Connect.MaxIdleConnDuration,
		ResponseHeaderTimeout: pc.Connect.ResponseHeaderTimeout,
		DialControl:           outboundFastOpenDialControl(pc.Connect.TCPFastOpen, "origin", logger),
	}
}

// outboundFastOpenDialControl returns a Control enabling TCP Fast Open on dials of
// surface what, or nil when disabled/unsupported (probed once); failures best-effort.
func outboundFastOpenDialControl(enabled *bool, what string, logger observability.Logger) func(network, addr string, c syscall.RawConn) error {
	if !boolDefault(enabled, false) {
		return nil
	}
	if !platform.TCPFastOpenConnectSupported() {
		logger.Warn("outbound TCP Fast Open requested but not supported by this kernel",
			"surface", what)
		return nil
	}
	logger.Info("outbound TCP Fast Open enabled",
		"surface", what,
		"option", "tcp_fast_open_connect",
		"note", "first request bytes ride in the SYN packet once a TFO cookie is cached")
	return func(network, addr string, rc syscall.RawConn) error {
		_ = rc.Control(func(fd uintptr) {
			_ = platform.SetTCPFastOpenConnect(int(fd))
		})
		return nil
	}
}

// resolveRouteFetchTimeout: explicit fetch_timeout wins, else the pool's
// response_header_timeout; the only defaulting site — never the 60s default.
func resolveRouteFetchTimeout(rc config.Route, p *origin.Pool) time.Duration {
	if rc.Cache.FetchTimeout > 0 {
		return rc.Cache.FetchTimeout
	}
	if p != nil {
		return p.ResolvedClientConfig().ResponseHeaderTimeout
	}
	return 0
}

// buildRouter lowers routes onto the router as cache.Handlers (RFC 9111 state machine);
// cluster closures wired here; cache-disabled routes (ADR-0074) via buildDisabledPoolRoute.
func (e *engine) buildRouter(rs *runState) *server.Router {
	router := server.NewRouter(server.RouterConfig{Logger: e.logger, TrafficClassify: e.buildTrafficClassifier(rs)})
	buildRouteFP := e.routeFPBuilder(rs)
	for _, rc := range e.cfg.Routes {
		if rc.Static.Root != "" {
			e.buildStaticRoute(router, rs, rc, buildRouteFP)
			continue
		}
		p := rs.pools[rc.Pool]
		if p == nil {
			continue
		}
		if rc.Cache.Disabled() {
			e.buildDisabledPoolRoute(router, rs, rc, p)
			continue
		}
		cfg := cache.HandlerConfig{
			Upstream:                p.FastHandler(0),
			FastClient:              p.FastClient(),
			DirectFetch:             p.FastClient(),
			FetchSem:                p.FetchSem(),
			StripPrefix:             rc.Request.StripPrefix,
			PathRewrite:             buildPathRewrite(rc),
			RequestHeaderSet:        rc.Request.HeaderSet,
			RequestHeaderRemove:     rc.Request.HeaderRemove,
			Forwarded:               buildForwardedPolicy(rc),
			ResponseHeaderSet:       rc.Response.HeaderSet,
			ResponseHeaderRemove:    rc.Response.HeaderRemove,
			Store:                   rs.store,
			Logger:                  e.logger,
			Negative:                rc.Cache.NegativeTTL.Policy(),
			JitterPercent:           rc.Cache.JitterPercent,
			StayinAlive:             rc.Cache.StayinAlive,
			LogCacheKeys:            true,
			DefaultTTL:              rc.Cache.TTLDefault,
			OverrideTTL:             rc.Cache.TTLOverride,
			DownstreamFreshness:     string(rc.Cache.DownstreamFreshness),
			DefaultSWR:              rc.Cache.StaleWhileRevalidate,
			SWROverride:             rc.Cache.SWROverride,
			DefaultSIE:              rc.Cache.StaleIfError,
			AllowSetCookie:          rc.Cache.AllowSetCookie != nil && *rc.Cache.AllowSetCookie,
			BypassOnCookie:          rc.Cache.BypassOnCookie != nil && *rc.Cache.BypassOnCookie,
			BypassOnUserAgent:       rc.Cache.BypassOnUserAgent,
			BypassOnCookieNames:     rc.Cache.BypassOnCookieNames,
			MaxObjectSize:           rc.Cache.MaxObjectSize.Bytes(),
			MaxResponseBytes:        rc.Cache.MaxResponseBytes.Bytes(),
			FetchTimeout:            resolveRouteFetchTimeout(rc, p),
			MaxVariants:             rc.Cache.MaxVariants,
			FetchWaitTimeout:        rc.Cache.FetchWaitTimeout,
			MaxStreamingBufferBytes: rc.Cache.MaxStreamingBufferBytes.Bytes(),
			Policy:                  buildKeyPolicy(rc.Cache.Key),
			Compression: cache.CompressionSpec{
				Enabled:      rc.Cache.Compression.Enabled,
				Encodings:    rc.Cache.Compression.Encodings,
				MinSize:      rc.Cache.Compression.MinSize.Bytes(),
				MaxSize:      rc.Cache.Compression.MaxSize.Bytes(),
				ContentTypes: rc.Cache.Compression.ContentTypes,
			},
			VaryCapHits:          rs.dpMetrics.VaryCapHits,
			StreamingBufferBytes: rs.dpMetrics.StreamingBufferBytes,
			StreamingFallback:    rs.dpMetrics.StreamingFallbackTotal,
			FetchShed:            rs.dpMetrics.FetchShedTotal,
			RewarmFill:           rs.dpMetrics.RewarmFillTotal,
			FillBypass:           rs.dpMetrics.FillBypassTotal,
			VaryDrift:            rs.dpMetrics.VaryDriftTotal,
			RefreshBeforeExpiry:  rc.Cache.RefreshBeforeExpiry,
			RouteName:            rc.Name,
			PoolName:             rc.Pool,
			RefreshMetrics:       rs.dpMetrics.RefreshMetricsVec(),
		}
		applyRefreshConfig(&cfg, rc.Cache)
		applyClusterClosures(&cfg, e, rs, rc.Name)
		// Data-plane invalidation fan-out (issue #753).
		cfg.PurgeBroadcast = rs.dataPlanePurgeBroadcast()
		cfg.OnInvalidated = rs.cdn.PropagateForWrite
		cached := cache.NewHandler(cfg)
		rs.handlers = append(rs.handlers, cached)
		e.addRoute(router, rc, cached.ServeRequest, buildRouteFP(cached))
	}
	// Shadowed routes are dead config; Error-level but boot proceeds (issue #772).
	for _, msg := range router.ShadowedRoutes() {
		e.logger.Error(msg)
	}
	return router
}

// addRoute lowers one route with the full match predicate (issue #772); a bad
// regex is log-and-skip, never panic.
func (e *engine) addRoute(router *server.Router, rc config.Route, handler fasthttp.RequestHandler, fastPath api.FastPathHandler) {
	err := router.AddRouteSpec(server.RouteSpec{
		Host:       rc.Match.Host,
		PathPrefix: rc.Match.PathPrefix,
		Path:       rc.Match.Path,
		Label:      rc.Name,
		Pool:       rc.Pool,
		Methods:    rc.Match.Methods,
		Handler:    handler,
		FastPath:   fastPath,
	})
	if err != nil {
		e.logger.Error("route init failed, skipping", "route", rc.Name, "error", err)
	}
}

// buildDisabledPoolRoute wires cache.enabled:false (ADR-0074) as a pure proxy: bypass
// knobs only, not in rs.handlers; store stays for RFC 9111 §4.4 unsafe-method dispatch.
func (e *engine) buildDisabledPoolRoute(router *server.Router, rs *runState, rc config.Route, p *origin.Pool) {
	cfg := cache.HandlerConfig{
		Upstream:                p.FastHandler(0),
		FastClient:              p.FastClient(),
		FetchSem:                p.FetchSem(),
		StripPrefix:             rc.Request.StripPrefix,
		PathRewrite:             buildPathRewrite(rc),
		RequestHeaderSet:        rc.Request.HeaderSet,
		RequestHeaderRemove:     rc.Request.HeaderRemove,
		Forwarded:               buildForwardedPolicy(rc),
		ResponseHeaderSet:       rc.Response.HeaderSet,
		ResponseHeaderRemove:    rc.Response.HeaderRemove,
		Store:                   rs.store,
		Logger:                  e.logger,
		MaxResponseBytes:        rc.Cache.MaxResponseBytes.Bytes(),
		FetchTimeout:            resolveRouteFetchTimeout(rc, p),
		FetchWaitTimeout:        rc.Cache.FetchWaitTimeout,
		MaxStreamingBufferBytes: rc.Cache.MaxStreamingBufferBytes.Bytes(),
		FetchShed:               rs.dpMetrics.FetchShedTotal,
		RouteName:               rc.Name,
		PoolName:                rc.Pool,
		Disabled:                true,
	}
	disabled := cache.NewHandler(cfg)
	e.addRoute(router, rc, disabled.ServeRequest, nil)
}

// routeFPBuilder yields the per-route fast-path constructor so hits carry the
// route's attribution and KeyPolicy (issue #696); handlers join the drain list.
func (e *engine) routeFPBuilder(rs *runState) func(*cache.Handler) *cache.FastPathHandler {
	return func(cached *cache.Handler) *cache.FastPathHandler {
		fp := cache.NewFastPathHandler(cached)
		rs.fastPathHandlers = append(rs.fastPathHandlers, fp)
		return fp
	}
}

// buildTrafficClassifier compiles traffic classes once and logs shadowed
// patterns at Error while boot proceeds; shared by router and fast path.
func (e *engine) buildTrafficClassifier(rs *runState) *server.TrafficClassifier {
	rs.trafficClassify = server.NewTrafficClassifier(trafficClassSpecs(e.cfg.Metrics.TrafficClasses))
	for _, msg := range rs.trafficClassify.ShadowedPatterns() {
		e.logger.Error(msg)
	}
	return rs.trafficClassify
}

// buildStaticRoute serves files from a local directory; explicit cache.enabled
// wraps the handler for TTL/SWR/SIE/replication parity, else disk + page cache.
func (e *engine) buildStaticRoute(router *server.Router, rs *runState, rc config.Route, buildRouteFP func(*cache.Handler) *cache.FastPathHandler) {
	handler, ok := e.newStaticUpstream(rc)
	if !ok {
		return
	}

	// nil means cache OFF on static routes (pool routes: ON) — read Enabled directly.
	cacheEnabled := rc.Cache.Enabled != nil && *rc.Cache.Enabled
	if !cacheEnabled {
		e.addRoute(router, rc, wrapStaticUncached(rc, handler), nil)
		return
	}

	cfg := e.staticRouteHandlerConfig(rs, rc, handler)
	cached := cache.NewHandler(cfg)
	rs.handlers = append(rs.handlers, cached)
	// Pool-less routes attribute to "_default", matching the slow path's middleware.
	e.addRoute(router, rc, cached.ServeRequest, buildRouteFP(cached))
}

// newStaticUpstream builds the static handler; ok false logs-and-skips a bad root.
func (e *engine) newStaticUpstream(rc config.Route) (fasthttp.RequestHandler, bool) {
	sh, err := staticfile.New(staticfile.Config{
		Root:       rc.Static.Root,
		IndexFiles: rc.Static.Index,
		MaxBytes:   rc.Static.MaxFileSize.Bytes(),
		Logger:     e.logger,
		RouteLabel: rc.Name,
	})
	if err != nil {
		e.logger.Error("static route init failed, skipping", "route", rc.Name, "error", err)
		return nil, false
	}
	return sh.ServeRequest, true
}

// wrapStaticUncached wires strip_prefix, path_rewrite, and header rewrites ONLY here —
// cache.Handler owns the origin URI when enabled, so wrapping both sides double-applies.
func wrapStaticUncached(rc config.Route, handler fasthttp.RequestHandler) fasthttp.RequestHandler {
	if rc.Request.StripPrefix != "" {
		handler = stripPrefixFastHTTP(rc.Request.StripPrefix, handler)
	}
	if rw := buildPathRewrite(rc); rw != nil {
		handler = pathRewriteFastHTTP(rw, handler)
	}
	return wrapStaticRewrites(rc, handler)
}

// staticRouteHandlerConfig assembles a cache-enabled static route's config,
// shared by boot and reload (issue #951).
func (e *engine) staticRouteHandlerConfig(rs *runState, rc config.Route, upstream fasthttp.RequestHandler) cache.HandlerConfig {
	cfg := cache.HandlerConfig{
		Upstream:                upstream,
		StripPrefix:             rc.Request.StripPrefix,
		PathRewrite:             buildPathRewrite(rc),
		RequestHeaderSet:        rc.Request.HeaderSet,
		RequestHeaderRemove:     rc.Request.HeaderRemove,
		ResponseHeaderSet:       rc.Response.HeaderSet,
		ResponseHeaderRemove:    rc.Response.HeaderRemove,
		Store:                   rs.store,
		Logger:                  e.logger,
		Negative:                rc.Cache.NegativeTTL.Policy(),
		JitterPercent:           rc.Cache.JitterPercent,
		StayinAlive:             rc.Cache.StayinAlive,
		LogCacheKeys:            true,
		DefaultTTL:              rc.Cache.TTLDefault,
		OverrideTTL:             rc.Cache.TTLOverride,
		DownstreamFreshness:     string(rc.Cache.DownstreamFreshness),
		DefaultSWR:              rc.Cache.StaleWhileRevalidate,
		SWROverride:             rc.Cache.SWROverride,
		DefaultSIE:              rc.Cache.StaleIfError,
		MaxObjectSize:           rc.Cache.MaxObjectSize.Bytes(),
		MaxResponseBytes:        rc.Cache.MaxResponseBytes.Bytes(),
		FetchTimeout:            rc.Cache.FetchTimeout,
		MaxVariants:             rc.Cache.MaxVariants,
		FetchWaitTimeout:        rc.Cache.FetchWaitTimeout,
		MaxStreamingBufferBytes: rc.Cache.MaxStreamingBufferBytes.Bytes(),
		Policy:                  buildKeyPolicy(rc.Cache.Key),
		VaryCapHits:             rs.dpMetrics.VaryCapHits,
		StreamingBufferBytes:    rs.dpMetrics.StreamingBufferBytes,
		StreamingFallback:       rs.dpMetrics.StreamingFallbackTotal,
		FetchShed:               rs.dpMetrics.FetchShedTotal,
		RewarmFill:              rs.dpMetrics.RewarmFillTotal,
		FillBypass:              rs.dpMetrics.FillBypassTotal,
		VaryDrift:               rs.dpMetrics.VaryDriftTotal,
	}
	applyRefreshConfig(&cfg, rc.Cache)
	applyClusterClosures(&cfg, e, rs, rc.Name)
	// Data-plane invalidation fan-out, same as proxied routes (issue #753).
	cfg.PurgeBroadcast = rs.dataPlanePurgeBroadcast()
	cfg.OnInvalidated = rs.cdn.PropagateForWrite
	return cfg
}

// applyClusterClosures wires strong-mode cluster surfaces onto a handler
// config, shared by both route builders (ADR-0068); no-op outside strong mode.
func applyClusterClosures(cfg *cache.HandlerConfig, e *engine, rs *runState, route string) {
	ownerFn, peerFetchFn := clusterFastPathClosures(e, rs)
	if ownerFn == nil || peerFetchFn == nil {
		return
	}
	cfg.OwnerFn = ownerFn
	cfg.PeerFetch = peerFetchFn
	// Experimental peer near-cache (ADR-0088): the engine shares one
	// instance across the route Handlers selected by
	// experimental.near_cache.routes (nearCacheFor returns nil for every
	// other route, am #2), so every invalidation surface reaches the same
	// near entries. Near entries exist only for keys this node does not
	// own, so the near cache is wired only where peer fetch is.
	cfg.NearCache = rs.nearCacheFor(route)
	cfg.OnPeerVariantMismatch = func() { rs.clusterMetrics.IncPeerFetchVariantMismatch("consumer") }
	cfg.OnResolverTwoStep = func() { rs.clusterMetrics.IncPeerFetchResolverAnswer("consumer") }
	cfg.OnResolverDerivedFallback = func() { rs.clusterMetrics.IncPeerFetchDerivedFallback() }
	// Write-to-owner RPC (issue #509): fire-and-forget so the response path never blocks.
	cfg.PeerPut = func(ctx context.Context, owner api.PeerInfo, obj *api.Object) {
		go func() {
			putCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cluster.PeerFetchTimeout)
			defer cancel()
			if err := rs.peerFetcher.Put(putCtx, owner, obj); err != nil {
				// Oversize is deterministic, so warn (issue #754); transient errors stay Debug.
				if errors.Is(err, cluster.ErrPeerPutOversize) {
					e.logger.Warn("peer put skipped: object exceeds the peer body ceiling",
						"owner", owner.Name, "key", obj.Key,
						"body_bytes", len(obj.Body), "ceiling", api.MaxPeerObjectBytes)
					return
				}
				e.logger.Debug("peer put error (non-fatal)",
					"owner", owner.Name, "key", obj.Key, "error", err)
			}
		}()
	}
}

// clusterFastPathClosures builds the ownerFn/peerFetch pair shared by slow and
// fast paths; nils outside strong mode.
func clusterFastPathClosures(e *engine, rs *runState) (func(key api.Key) (owner api.PeerInfo, isLocal bool), func(ctx context.Context, peer api.PeerInfo, key api.Key, varyKey string) (*api.Object, error)) {
	if rs.clusterNode == nil || rs.peerFetcher == nil || e.cfg.Cluster.Mode != config.ClusterModeStrong {
		return nil, nil
	}
	ownerFn := func(key api.Key) (api.PeerInfo, bool) {
		owner := rs.clusterNode.Owner(key)
		if owner.Name == "" {
			return api.PeerInfo{}, true
		}
		return owner, rs.clusterNode.IsLocal(key)
	}
	peerFetch := func(ctx context.Context, peer api.PeerInfo, key api.Key, varyKey string) (*api.Object, error) {
		return rs.peerFetcher.Fetch(ctx, peer, api.PeerFetchRequest{Key: key, VaryKey: varyKey})
	}
	return ownerFn, peerFetch
}

// staticHeaderRewriter applies route header rewrites around a non-cached
// static handler; cache.Handler implements the same semantics when cached.
type staticHeaderRewriter struct {
	reqSet     map[string]string
	reqRemove  map[string]bool // lower-cased names
	respSet    map[string]string
	respRemove map[string]bool // canonical names
}

// wrapStaticRewrites applies the route's header rewrites when any are
// configured, else returns next unwrapped.
func wrapStaticRewrites(rc config.Route, next fasthttp.RequestHandler) fasthttp.RequestHandler {
	if len(rc.Request.HeaderSet) == 0 && len(rc.Request.HeaderRemove) == 0 &&
		len(rc.Response.HeaderSet) == 0 && len(rc.Response.HeaderRemove) == 0 {
		return next
	}
	rew := &staticHeaderRewriter{
		reqSet:     rc.Request.HeaderSet,
		reqRemove:  lowerRemoveList(rc.Request.HeaderRemove),
		respSet:    rc.Response.HeaderSet,
		respRemove: canonicalizeRemoveList(rc.Response.HeaderRemove),
	}
	return rew.wrap(next)
}

// canonicalizeRemoveList pre-canonicalizes names for fasthttp's canonical Del.
func canonicalizeRemoveList(names []string) map[string]bool {
	if len(names) == 0 {
		return nil
	}
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[header.InternKey(n)] = true
	}
	return m
}

// lowerRemoveList lower-cases names for case-insensitive RequestHeader.Del.
func lowerRemoveList(names []string) map[string]bool {
	if len(names) == 0 {
		return nil
	}
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[strings.ToLower(n)] = true
	}
	return m
}

func (r *staticHeaderRewriter) wrap(next fasthttp.RequestHandler) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		for name := range r.reqRemove {
			ctx.Request.Header.Del(name)
		}
		for k, v := range r.reqSet {
			ctx.Request.Header.Set(k, v)
		}
		next(ctx)
		for name := range r.respRemove {
			ctx.Response.Header.Del(name)
		}
		for k, v := range r.respSet {
			ctx.Response.Header.Set(k, v)
		}
	}
}

// buildKeyPolicy compiles cache.key into a KeyPolicy; nil when no policy is
// active (no allocation).
func buildKeyPolicy(rk config.RouteKey) *cache.KeyPolicy {
	if !hasKeyPolicy(rk) {
		return nil
	}
	p := cache.NewKeyPolicy(
		buildStringSet(rk.StripQueryParams),
		buildStringSet(rk.KeepQueryParams),
		buildExcludeHeaderSet(rk.ExcludeHeaders),
		rk.StripQueryPrefix,
		rk.StripEmptyParams,
		rk.DedupQueryParams,
		rk.IncludeHeaders,
		excludeHost(rk),
	)
	p.SetVerbatimAE(rk.VerbatimEncoding)
	p.WithCookiePresence(rk.CookiePresence)
	p.WithCookieValues(rk.CookieValues)
	return p
}

// excludeHost resolves include_host's tri-state: only explicit false drops
// host from the key.
func excludeHost(rk config.RouteKey) bool {
	return rk.IncludeHost != nil && !*rk.IncludeHost
}

// hasKeyPolicy checks the query/header/host fields only.
func hasKeyPolicy(rk config.RouteKey) bool {
	return len(rk.StripQueryParams) > 0 || len(rk.ExcludeHeaders) > 0 ||
		len(rk.IncludeHeaders) > 0 ||
		len(rk.KeepQueryParams) > 0 || len(rk.StripQueryPrefix) > 0 ||
		rk.StripEmptyParams || rk.DedupQueryParams ||
		excludeHost(rk) ||
		rk.VerbatimEncoding ||
		len(rk.CookiePresence) > 0 ||
		len(rk.CookieValues) > 0
}

// buildStringSet converts a config []string into a set for O(1) lookup.
// Returns nil when the list is empty (no allocation).
func buildStringSet(params []string) map[string]bool {
	if len(params) == 0 {
		return nil
	}
	m := make(map[string]bool, len(params))
	for _, p := range params {
		m[p] = true
	}
	return m
}

// buildExcludeHeaderSet lower-cases header names for O(1) lookup; nil when empty.
func buildExcludeHeaderSet(headers []string) map[string]bool {
	if len(headers) == 0 {
		return nil
	}
	m := make(map[string]bool, len(headers))
	for _, h := range headers {
		m[strings.ToLower(h)] = true
	}
	return m
}

// applyRefreshConfig sets refresh timing fields; no-op unless RefreshBeforeExpiry.
func applyRefreshConfig(cfg *cache.HandlerConfig, rc config.RouteCache) {
	if !rc.RefreshBeforeExpiry {
		return
	}
	ttlBasis := rc.TTLOverride
	if ttlBasis <= 0 {
		ttlBasis = rc.TTLDefault
	}
	marginPct := rc.RefreshMarginPercent
	if marginPct <= 0 {
		marginPct = 10
	}
	cfg.RefreshMargin = ttlBasis * time.Duration(marginPct) / 100
	cfg.RefreshTimeout = rc.RefreshTimeout
	cfg.RefreshConcurrency = rc.RefreshConcurrency
	cfg.RefreshMinHits = rc.RefreshMinHits
	cfg.RefreshPersistCycles = rc.RefreshPersistCycles
	cfg.RefreshMinScore = rc.RefreshMinScore
	cfg.RefreshMaxRPS = rc.RefreshMaxRPS
	cfg.RefreshReactiveFirst = rc.RefreshReactiveFirst
}

// buildHedgeTimeout returns the pool's hedge timeout, or 0 when hedging is unset.
func buildHedgeTimeout(pc config.UpstreamPool) time.Duration {
	return pc.Connect.HedgeTimeout
}

// buildRouteHandlerForReload builds one route's handler+fast-path pair for a
// reload swap (issue #951); nil handler means log-and-skip like boot.
func (e *engine) buildRouteHandlerForReload(rs *runState, rc config.Route, pools map[string]*origin.Pool) (fasthttp.RequestHandler, api.FastPathHandler, error) {
	if rc.Static.Root != "" {
		var handler fasthttp.RequestHandler
		var fp *cache.FastPathHandler
		// Static root stays cold (path-traversal boundary); index/max_file_size ride hot.
		e.buildStaticRouteInto(rc, rs, &handler, &fp)
		if handler == nil {
			return nil, nil, fmt.Errorf("static route %q init failed", rc.Name)
		}
		if h := lastHandler(rs); h != nil {
			rs.trackHandler(routeIdentity(rc), h)
		}
		return handler, fp, nil
	}
	p := pools[rc.Pool]
	if p == nil {
		return nil, nil, fmt.Errorf("unknown pool %q", rc.Pool)
	}
	if rc.Cache.Disabled() {
		handler := e.buildDisabledPoolRouteHandler(rs, rc, p)
		return handler, nil, nil
	}
	cfg := e.routeHandlerConfig(rs, rc, p)
	cached := cache.NewHandler(cfg)
	rs.trackHandler(routeIdentity(rc), cached)
	return cached.ServeRequest, cache.NewFastPathHandler(cached), nil
}

// poolRouteBaseConfig assembles the proxy plumbing shared by enabled and
// disabled pool routes.
func (e *engine) poolRouteBaseConfig(rs *runState, rc config.Route, p *origin.Pool) cache.HandlerConfig {
	return cache.HandlerConfig{
		Upstream:                p.FastHandler(0),
		FastClient:              p.FastClient(),
		DirectFetch:             p.FastClient(),
		FetchSem:                p.FetchSem(),
		StripPrefix:             rc.Request.StripPrefix,
		PathRewrite:             buildPathRewrite(rc),
		RequestHeaderSet:        rc.Request.HeaderSet,
		RequestHeaderRemove:     rc.Request.HeaderRemove,
		Forwarded:               buildForwardedPolicy(rc),
		ResponseHeaderSet:       rc.Response.HeaderSet,
		ResponseHeaderRemove:    rc.Response.HeaderRemove,
		Store:                   rs.store,
		Logger:                  e.logger,
		MaxResponseBytes:        rc.Cache.MaxResponseBytes.Bytes(),
		FetchTimeout:            resolveRouteFetchTimeout(rc, p),
		FetchWaitTimeout:        rc.Cache.FetchWaitTimeout,
		MaxStreamingBufferBytes: rc.Cache.MaxStreamingBufferBytes.Bytes(),
		FetchShed:               rs.dpMetrics.FetchShedTotal,
		RouteName:               rc.Name,
		PoolName:                rc.Pool,
	}
}

// routeHandlerConfig assembles a pool route's HandlerConfig for boot and
// reload (issue #951).
func (e *engine) routeHandlerConfig(rs *runState, rc config.Route, p *origin.Pool) cache.HandlerConfig {
	cfg := e.poolRouteBaseConfig(rs, rc, p)
	cfg.Negative = rc.Cache.NegativeTTL.Policy()
	cfg.JitterPercent = rc.Cache.JitterPercent
	cfg.StayinAlive = rc.Cache.StayinAlive
	cfg.LogCacheKeys = true
	cfg.DefaultTTL = rc.Cache.TTLDefault
	cfg.OverrideTTL = rc.Cache.TTLOverride
	cfg.DownstreamFreshness = string(rc.Cache.DownstreamFreshness)
	cfg.DefaultSWR = rc.Cache.StaleWhileRevalidate
	cfg.SWROverride = rc.Cache.SWROverride
	cfg.DefaultSIE = rc.Cache.StaleIfError
	cfg.AllowSetCookie = rc.Cache.AllowSetCookie != nil && *rc.Cache.AllowSetCookie
	cfg.BypassOnCookie = rc.Cache.BypassOnCookie != nil && *rc.Cache.BypassOnCookie
	cfg.BypassOnUserAgent = rc.Cache.BypassOnUserAgent
	cfg.BypassOnCookieNames = rc.Cache.BypassOnCookieNames
	cfg.MaxObjectSize = rc.Cache.MaxObjectSize.Bytes()
	cfg.MaxVariants = rc.Cache.MaxVariants
	cfg.Policy = buildKeyPolicy(rc.Cache.Key)
	cfg.VaryCapHits = rs.dpMetrics.VaryCapHits
	cfg.StreamingBufferBytes = rs.dpMetrics.StreamingBufferBytes
	cfg.StreamingFallback = rs.dpMetrics.StreamingFallbackTotal
	cfg.FetchShed = rs.dpMetrics.FetchShedTotal
	cfg.RewarmFill = rs.dpMetrics.RewarmFillTotal
	cfg.FillBypass = rs.dpMetrics.FillBypassTotal
	cfg.VaryDrift = rs.dpMetrics.VaryDriftTotal
	cfg.RefreshBeforeExpiry = rc.Cache.RefreshBeforeExpiry
	cfg.RefreshMetrics = rs.dpMetrics.RefreshMetricsVec()
	applyRefreshConfig(&cfg, rc.Cache)
	applyClusterClosures(&cfg, e, rs, rc.Name)
	cfg.PurgeBroadcast = rs.dataPlanePurgeBroadcast()
	cfg.OnInvalidated = rs.cdn.PropagateForWrite
	return cfg
}

// buildDisabledPoolRouteHandler wires a cache-disabled pool route for reload:
// base config only — no key policy, no fan-out.
func (e *engine) buildDisabledPoolRouteHandler(rs *runState, rc config.Route, p *origin.Pool) fasthttp.RequestHandler {
	cfg := e.poolRouteBaseConfig(rs, rc, p)
	cfg.Disabled = true
	return cache.NewHandler(cfg).ServeRequest
}

// buildStaticRouteInto wires a static route into the given slots; nil *handler
// means the build failed.
func (e *engine) buildStaticRouteInto(rc config.Route, rs *runState, handler *fasthttp.RequestHandler, fp **cache.FastPathHandler) {
	h, ok := e.newStaticUpstream(rc)
	if !ok {
		return
	}
	if rc.Cache.Enabled != nil && *rc.Cache.Enabled {
		cfg := e.staticRouteHandlerConfig(rs, rc, h)
		cached := cache.NewHandler(cfg)
		rs.trackHandler(routeIdentity(rc), cached)
		*handler = cached.ServeRequest
		*fp = cache.NewFastPathHandler(cached)
		return
	}
	*handler = wrapStaticUncached(rc, h)
}

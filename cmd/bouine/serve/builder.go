package serve

// builder.go contains the wiring helpers that construct bouine subsystems
// from configuration: buildStore, buildCluster, buildHandler, buildPools,
// buildRouter, and the listenPort utility. Lifecycle orchestration (run,
// startAdmin, startListeners, etc.) remains in engine.go.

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

// buildStore creates a TieredStore (hot + warm + WAL) when WarmDir is
// configured, or a plain HotStore for ephemeral/dev deployments.
// warmMetrics, when non-nil, is injected into the warm store so it can
// increment over-budget, eviction, and compaction counters inline.
// walMetrics, when non-nil, is injected into the WAL log so it can
// record write duration, queue depth, and write count metrics.
// pools, when non-empty, arms the TTL reaper's stayin_alive grace gate
// (ADR-0051): graced entries are reaped only while their origin pool
// still has a healthy target. An empty map leaves the gate unset —
// the store reaps every expired entry (historical behavior).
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

// mayReapDecider builds the HotStore's TTL-reaper grace gate
// (ADR-0051). An expired KeepGrace entry may be reaped only while the
// route's origin pool can still refill a miss; when every target is
// ejected the entry is held so the stayin_alive route keeps serving
// stale through the outage. Ungraced entries, unknown pools (and
// pool-less routes, whose Pool stamp is empty) always reap — grace
// cannot engage without a resolvable health signal.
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

// buildCluster initialises the gossip cluster node from the Listen and Cluster
// config sections. When POD_IP is set (Kubernetes Downward API), it resolves the
// IP and builds fully-qualified advertise addresses for the cluster, admin, and
// data-plane ports so that peer-to-peer RPCs are routable across pods. If POD_IP
// is a hostname rather than a dotted IP, DNS lookup is retried up to five times
// with back-off to tolerate slow container start order in Docker Compose.
func (e *engine) buildCluster(ctx context.Context) (*cluster.Cluster, error) {
	hostname := e.cfg.Cluster.NodeName
	if hostname == "" {
		hostname, _ = os.Hostname()
	}
	if hostname == "" {
		hostname = "bouine"
	}

	// In Kubernetes, POD_IP is injected via the Downward API.
	// Use it to make all advertised addresses routable by peers.
	// Without this, PeerInfo fields contain bind addresses like ":9000"
	// which are not reachable from other pods.
	advertiseAddr := ""
	peerInfo := api.PeerInfo{
		Name:      hostname,
		Addr:      e.cfg.Listen.Cluster,
		AdminAddr: e.cfg.Listen.Admin,
		DataAddr:  e.cfg.Listen.HTTP,
		// Version rides the gossip metadata so peers can report each
		// other's daemon version (issue #971: `bouine version` warns
		// on mismatch during a rolling upgrade). Old peers ignore the
		// new non-empty string.
		Version: buildinfo.Version,
		Weight:  1.0,
	}
	if podIP := os.Getenv("POD_IP"); podIP != "" {
		// Resolve hostname to IP if needed. memberlist requires a routable IP
		// for AdvertiseAddr (hostnames are rejected). Docker Compose service
		// names are valid DNS names but memberlist won't accept them directly.
		resolvedIP := podIP
		if net.ParseIP(podIP) == nil {
			// DNS may not be ready yet in Docker Compose (other containers
			// may still be starting). Retry a few times.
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

// buildHandler assembles the full data-plane stack for a single HTTP
// listener. The middleware chain is:
//
//  1. tracing.FastHTTPMiddleware — single OTel span for the pipeline layer.
//  2. DataPlaneMetrics.FastHTTPMiddleware — Prometheus counters, histograms,
//     ring buffers, and merged structured access log.

// stripPrefixFastHTTP strips the given prefix from the request path before
// forwarding to next. Used by static routes; proxied routes are stripped
// inside cache.Handler. Both share cache.StripRequestURI so boundary
// semantics (exact match → "/", "?query" keeps its "/" root, mid-segment
// pass-through) are defined in exactly one place.
func stripPrefixFastHTTP(prefix string, next fasthttp.RequestHandler) fasthttp.RequestHandler {
	prefixBytes := []byte(prefix)
	return func(ctx *fasthttp.RequestCtx) {
		// When no strip applies, StripRequestURI returns the URI
		// unchanged, so re-setting it is a no-op.
		ctx.Request.SetRequestURIBytes(cache.StripRequestURI(prefixBytes, ctx.RequestURI()))
		next(ctx)
	}
}

// pathRewriteFastHTTP rewrites the request path with the compiled
// path_rewrite before forwarding to next. The regex sibling of
// stripPrefixFastHTTP: same surface (static routes without cache),
// same boundary semantics via cache.PathRewrite.RewriteURI.
func pathRewriteFastHTTP(rw *cache.PathRewrite, next fasthttp.RequestHandler) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		rw.Apply(&ctx.Request)
		next(ctx)
	}
}

// buildPathRewrite compiles the route's request.path_rewrite into a
// cache.PathRewrite. The pattern was validated and compiled once by
// config.validatePathRewrite; the second compile here is the one the
// handler keeps. Returns nil when path_rewrite is not configured.
func buildPathRewrite(rc config.Route) *cache.PathRewrite {
	pw := rc.Request.PathRewrite
	if pw.Match == "" || pw.Replace == "" {
		return nil
	}
	return cache.NewPathRewrite(pw.Match, pw.Replace)
}

// buildForwardedPolicy compiles the route's request.forwarded block into
// a cache.ForwardedPolicy (issue #769). Validation rejects forwarded on
// static routes and any header_set overlap, and defaults max_append, so
// this only maps the validated fields. Returns the zero (disabled)
// policy when the block is unset.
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

func (e *engine) buildHandler(rs *runState) fasthttp.RequestHandler {
	router := e.buildRouter(rs)
	// Retain the router: startListeners wraps it into the routed H1
	// fast path (issue #696). Must be set before listeners start.
	rs.router = router
	// The metrics middleware attributes by upstream pool: the label set
	// stays bounded by the pool configuration, unlike route names.
	poolNames := make([]string, 0, len(e.cfg.UpstreamPools))
	for _, pc := range e.cfg.UpstreamPools {
		poolNames = append(poolNames, pc.Name)
	}
	rs.dpMetrics.PreResolveRoutes(poolNames)
	// The traffic-class slot table comes from the same config slice the
	// classifier was compiled from, so classifier outputs always hit
	// pre-resolved slots.
	rs.dpMetrics.PreResolveTrafficClasses(rs.trafficClassify.ClassNames())
	rs.dpMetrics.SetNowFunc(platform.CoarseNow)

	// Native fasthttp middleware chain: tracing → metrics → router.
	// The cache handler's ServeRequest is synchronous (no adaptor
	// goroutine), so reading ctx.Response in the metrics middleware
	// after the handler returns is race-free.
	metricsWrapped := rs.dpMetrics.FastHTTPMiddleware(router.ServeRequest)
	return tracing.FastHTTPMiddleware("bouine.pipeline", metricsWrapped)
}

// trafficClassSpecs maps the config tree's traffic classes onto the
// server layer's spec type so the server layer keeps its dependency
// diet.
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

// buildPools constructs one origin.Pool per upstream_pools entry in the config.
// Each pool holds the target addresses and passive health state for a named
// upstream. Pools are keyed by name and passed to buildRouter so each route can
// reference its upstream by the name declared in config.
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

// buildPoolConfig maps an upstream pool's config into the origin pool
// constructor, including the connect policy (dial timeout, TCP
// keep-alive, per-host connection cap, idle duration, response header
// timeout). Zero values are resolved to built-in defaults inside
// origin.NewPool.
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
		MaxConnsPerHost:       pc.Connect.MaxConnections,
		MaxIdleConnDuration:   pc.Connect.MaxIdleConnDuration,
		ResponseHeaderTimeout: pc.Connect.ResponseHeaderTimeout,
		DialControl:           outboundFastOpenDialControl(pc.Connect.TCPFastOpen, "origin", logger),
	}
}

// outboundFastOpenDialControl returns a net.Dialer Control that
// enables outbound TCP Fast Open (TCP_FASTOPEN_CONNECT) on every dial
// of the surface named what ("origin" or "peer", used in the startup
// log), or nil when disabled or unsupported. Defaults to disabled —
// an unset connect.tcp_fast_open / cluster.peer_tcp_fast_open stays
// unwired; set the key to true to opt in. The option is probed once
// here so a kernel without it (pre-4.11) skips the Control entirely
// instead of paying a failing setsockopt on every dial. Per-socket
// failures inside the Control are best-effort and never fail the
// dial: TFO is advisory, and a latency optimization must not
// manufacture connection errors.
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

// resolveRouteFetchTimeout applies the per-route origin-fetch timeout
// resolution order: an explicit cache.fetch_timeout wins; otherwise the
// route inherits the pool's connect.response_header_timeout (resolved
// with its built-in default by origin.NewPool), so a route without its
// own knob keeps today's effective origin-wait bound. With the pool
// client no longer carrying a client-level ReadTimeout cap (see
// newOriginClient), this is the only defaulting site — an unset value
// must never fall through to cache.defaultFetchTimeout (60s), which
// would silently double the historical origin wait.
func resolveRouteFetchTimeout(rc config.Route, p *origin.Pool) time.Duration {
	if rc.Cache.FetchTimeout > 0 {
		return rc.Cache.FetchTimeout
	}
	if p != nil {
		return p.ResolvedClientConfig().ResponseHeaderTimeout
	}
	return 0
}

// buildRouter constructs the server.Router by iterating over the route table
// and wiring each route to its upstream pool and cache handler. For every route
// it resolves connection settings (dial timeout, keep-alive, optional hedge
// transport) from the matching upstream pool config, then builds a
// cache.Handler that owns the RFC 9111 state machine for that route.
//
// A pool route with cache.enabled: false (ADR-0074) is wired by
// buildDisabledPoolRoute instead.
//
// Cluster extensions are wired here rather than in cache.Handler so that the
// handler itself stays cluster-agnostic:
//
//   - In strong mode, OwnerFn and PeerFetch are set so on a MISS the handler
//     can route the request to the consistent-hash owner node.
//   - In eventual mode neither is set; every node caches independently.
//
// All cache handlers are collected into rs.handlers; the engine
// filters via Handler.RefreshEnabled() for shutdown drain and metric polling.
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
			MaxFetchConcurrency:     rc.Cache.MaxFetchConcurrency,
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
		applyClusterClosures(&cfg, e, rs)
		// Data-plane invalidation fan-out (issue #753).
		cfg.PurgeBroadcast = rs.dataPlanePurgeBroadcast()
		cfg.OnInvalidated = rs.cfProp.PropagateForWrite
		cached := cache.NewHandler(cfg)
		rs.handlers = append(rs.handlers, cached)
		e.addRoute(router, rc, cached.ServeRequest, buildRouteFP(cached))
	}
	// Route shadow detection is boot-only, mirroring the traffic-class
	// report above: a fully-shadowed later route can never be selected,
	// so the dead config is surfaced at Error level while boot proceeds
	// with declaration-order precedence (issue #772).
	for _, msg := range router.ShadowedRoutes() {
		e.logger.Error(msg)
	}
	return router
}

// addRoute lowers one configured route onto the router with the full
// match predicate (issue #772): wildcard host and anchored RE2 path
// included. A regex that fails to compile here cannot happen for a
// config that passed config.Validate; it is still log-and-skip (the
// static-route failure mode) rather than panic so a hand-built route
// table degrades the same way a bad static root does.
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

// buildDisabledPoolRoute wires a pool route with cache.enabled: false
// (ADR-0074) as a pure reverse proxy: a cache.Handler with the bypass
// gate permanently open (cache.HandlerConfig.Disabled). It keeps only
// what the BYPASS path exercises — policies, forwarded, fetch knobs,
// fetch-shed counter, attribution — no key policy or TTL knobs (dead
// config, rejected at load), no refresh/cluster/purge wiring, no fast
// path, and it is not appended to rs.handlers. Store stays wired for
// the RFC 9111 §4.4 invalidating dispatch on unsafe methods only.
func (e *engine) buildDisabledPoolRoute(router *server.Router, rs *runState, rc config.Route, p *origin.Pool) {
	cfg := cache.HandlerConfig{
		Upstream:                p.FastHandler(0),
		FastClient:              p.FastClient(),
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
		MaxFetchConcurrency:     rc.Cache.MaxFetchConcurrency,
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

// routeFPBuilder produces the per-route H1 fast-path constructor: each
// cache-enabled route registers the FastPathHandler built from its own
// Handler, so hits carry the route's pool attribution and run under the
// route's KeyPolicy (issue #696). A single store-level handler cannot —
// the store is shared across routes and knows nothing about them. Every
// built handler joins rs.fastPathHandlers for shutdown drain.
func (e *engine) routeFPBuilder(rs *runState) func(*cache.Handler) *cache.FastPathHandler {
	return func(cached *cache.Handler) *cache.FastPathHandler {
		fp := cache.NewFastPathHandler(cached)
		rs.fastPathHandlers = append(rs.fastPathHandlers, fp)
		return fp
	}
}

// buildTrafficClassifier compiles the configured traffic classes once
// and reports boot-only shadow findings: a fully-shadowed later
// pattern can never select its class, so the dead config is surfaced
// at Error level while boot proceeds with declaration-order
// precedence. The classifier is shared by the router (slow path) and
// the routed fast path — both run the same classify over the same
// Host.
func (e *engine) buildTrafficClassifier(rs *runState) *server.TrafficClassifier {
	rs.trafficClassify = server.NewTrafficClassifier(trafficClassSpecs(e.cfg.Metrics.TrafficClasses))
	for _, msg := range rs.trafficClassify.ShadowedPatterns() {
		e.logger.Error(msg)
	}
	return rs.trafficClassify
}

// buildStaticRoute wires a route that serves files from a local directory
// instead of proxying to an upstream pool. When cache is explicitly enabled
// for the route, the static handler is wrapped in a cache.Handler so cached
// objects benefit from the same TTL, SWR, SIE, eviction, and cluster
// replication as proxied responses. When cache is not explicitly enabled
// (default for static routes), the static handler serves directly from disk
// and the OS page cache provides the hot caching layer.
//
//nolint:funlen // 84: the cached-static-route wiring mirrors the proxied-route block by design; splitting it would hide the symmetry
func (e *engine) buildStaticRoute(router *server.Router, rs *runState, rc config.Route, buildRouteFP func(*cache.Handler) *cache.FastPathHandler) {
	sh, err := staticfile.New(staticfile.Config{
		Root:       rc.Static.Root,
		IndexFiles: rc.Static.Index,
		MaxBytes:   rc.Static.MaxFileSize.Bytes(),
		Logger:     e.logger,
		RouteLabel: rc.Name,
	})
	if err != nil {
		e.logger.Error("static route init failed, skipping", "route", rc.Name, "error", err)
		return
	}

	// strip_prefix / path_rewrite wrappers are wired ONLY on the
	// non-cached path: the router dispatches straight into this chain,
	// so the wrappers are the single application point there. When cache
	// is enabled the cache.Handler owns the origin-bound URI — its
	// originURI applies strip/rewrite on every miss, revalidate, and
	// bypass — so the upstream handed to it must be the bare static
	// handler. Wrapping both double-applies on every miss: a
	// non-idempotent pattern (/x/ -> /y/ on /x/x/f) silently resolved to
	// /y/y/f. The same restructure fixes strip_prefix, which carried the
	// identical double-strip on cached static routes (a /api prefix
	// stripped /api/api/f down to /f).
	var handler fasthttp.RequestHandler = sh.ServeRequest
	// cacheFP holds the route's fast-path handler when the static route
	// is cache-enabled; nil (no fast path) otherwise.
	var cacheFP *cache.FastPathHandler

	// nil means cache OFF on static routes (pool routes: ON) — read Enabled directly.
	cacheEnabled := rc.Cache.Enabled != nil && *rc.Cache.Enabled
	if !cacheEnabled {
		if rc.Request.StripPrefix != "" {
			handler = stripPrefixFastHTTP(rc.Request.StripPrefix, handler)
		}
		if rw := buildPathRewrite(rc); rw != nil {
			handler = pathRewriteFastHTTP(rw, handler)
		}
	}

	if cacheEnabled {
		cfg := cache.HandlerConfig{
			Upstream:                handler,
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
			MaxFetchConcurrency:     rc.Cache.MaxFetchConcurrency,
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
		applyClusterClosures(&cfg, e, rs)
		// Data-plane invalidation fan-out for cache-enabled static routes;
		// same rationale as the proxied-route wiring (issue #753).
		cfg.PurgeBroadcast = rs.dataPlanePurgeBroadcast()
		cfg.OnInvalidated = rs.cfProp.PropagateForWrite
		cached := cache.NewHandler(cfg)
		rs.handlers = append(rs.handlers, cached)
		handler = cached.ServeRequest
		// Cache-enabled static routes register the per-route fast path
		// like proxied ones. Pool-less routes leave resp.Pool empty and
		// the metrics hook attributes them to "_default" — matching the
		// slow path's middleware behavior for pool-less routes.
		cacheFP = buildRouteFP(cached)
	}

	// When cache is not enabled, wire the staticfile handler's native
	// fasthttp ServeRequest method directly — no adaptor needed. Header
	// rewrites still apply: they wrap the handler the same way. Path
	// rewrites already landed in the handler chain above.
	if !cacheEnabled {
		e.addRoute(router, rc, wrapStaticRewrites(rc, handler), nil)
		return
	}

	e.addRoute(router, rc, handler, cacheFP)
}

// applyClusterClosures wires the strong-mode cluster surfaces onto a
// cache handler config: the ownerFn/peerFetch pair (same closures the
// fast path uses), the consumer-side peer-fetch counters, and the
// write-to-owner RPC. Shared by the proxied-route and static-route
// builders — the wiring is identical and was duplicated inline before
// the ADR-0068 counter made it drift-prone. No-op when clustering is
// not in strong mode.
func applyClusterClosures(cfg *cache.HandlerConfig, e *engine, rs *runState) {
	ownerFn, peerFetchFn := clusterFastPathClosures(e, rs)
	if ownerFn == nil || peerFetchFn == nil {
		return
	}
	cfg.OwnerFn = ownerFn
	cfg.PeerFetch = peerFetchFn
	cfg.OnPeerVariantMismatch = func() { rs.clusterMetrics.IncPeerFetchVariantMismatch("consumer") }
	cfg.OnResolverTwoStep = func() { rs.clusterMetrics.IncPeerFetchResolverAnswer("consumer") }
	cfg.OnResolverDerivedFallback = func() { rs.clusterMetrics.IncPeerFetchDerivedFallback() }
	// Write-to-owner RPC: a non-owner that fetches from origin
	// forwards the object to the owner so subsequent peer-fetches
	// hit (issue #509). Fire-and-forget in a bounded goroutine so
	// the response path is never blocked on the RPC.
	cfg.PeerPut = func(ctx context.Context, owner api.PeerInfo, obj *api.Object) {
		go func() {
			putCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cluster.PeerFetchTimeout)
			defer cancel()
			if err := rs.peerFetcher.Put(putCtx, owner, obj); err != nil {
				// Oversize is deterministic — every fill of this object
				// skips forever — unlike transient put errors, so it warns
				// like the gossip oversized-drop path (issue #754).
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

// clusterFastPathClosures builds the ownerFn/peerFetch closures shared
// by the slow-path HandlerConfig and the fast-path handler (strong mode
// only). Reused so both paths hit the same ring and fetcher; nil when
// clustering is not in strong mode.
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

// staticHeaderRewriter applies a route's header rewrite directives around
// a non-cached static handler. The cache.Handler implements the same
// semantics for cached routes; this keeps the two surfaces honest.
type staticHeaderRewriter struct {
	reqSet     map[string]string
	reqRemove  map[string]bool // lower-cased names
	respSet    map[string]string
	respRemove map[string]bool // canonical names
}

// wrapStaticRewrites wraps a non-cached static handler with the route's
// header rewrite directives when any are configured; otherwise it
// returns the handler unwrapped. The cache.Handler implements the same
// semantics for cached routes.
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

// canonicalizeRemoveList interns the response-side remove names so
// fasthttp's ResponseHeader.Del does canonical comparisons with
// pre-canonicalized keys.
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

// lowerRemoveList lower-cases the request-side remove names for
// case-insensitive RequestHeader.Del matching.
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

// buildKeyPolicy compiles the route's cache key config into a
// pre-compiled KeyPolicy. Returns nil when no query/header/host policy
// is active (no allocation). A verbatim encoding_policy constructs a
// policy on its own: bucketing is the KeyPolicy zero value.
func buildKeyPolicy(rk config.RouteKey) *cache.KeyPolicy {
	if !hasKeyPolicy(rk) {
		return nil
	}
	p := cache.NewKeyPolicy(
		buildStripSet(rk.StripQueryParams),
		buildKeepSet(rk.KeepQueryParams),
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

// excludeHost resolves cache.key.include_host's tri-state: nil/true
// keep host in the key (the default since the field was added); only an
// explicit false produces a host-agnostic key.
func excludeHost(rk config.RouteKey) bool {
	return rk.IncludeHost != nil && !*rk.IncludeHost
}

func buildKeepSet(params []string) map[string]bool {
	if len(params) == 0 {
		return nil
	}
	m := make(map[string]bool, len(params))
	for _, p := range params {
		m[p] = true
	}
	return m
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

// buildStripSet converts a config []string into a map for O(1) lookup.
// Returns nil when the list is empty (no allocation).
func buildStripSet(params []string) map[string]bool {
	if len(params) == 0 {
		return nil
	}
	m := make(map[string]bool, len(params))
	for _, p := range params {
		m[p] = true
	}
	return m
}

// buildExcludeHeaderSet converts a config []string of header names into
// a lowercase map for case-insensitive O(1) lookup. Returns nil when
// the list is empty.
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

// applyRefreshConfig sets the refresh-before-expiry timing fields on
// the handler config from the route's cache policy. Called only when
// RefreshBeforeExpiry is true.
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

// buildHedgeTimeout returns the hedge timeout from the pool config,
// or 0 if hedging is not configured.
func buildHedgeTimeout(pc config.UpstreamPool) time.Duration {
	return pc.Connect.HedgeTimeout
}

// buildRouteHandlerForReload builds the handler + fast-path pair for
// one route during a config reload swap (issue #951 phase 2). It is
// the same wiring buildRouter does per route, factored so a swap can
// rebuild only changed routes against the new pool registry. A nil
// handler return means the route is skipped (static root failure,
// unknown pool — both log-and-skip like boot).
func (e *engine) buildRouteHandlerForReload(rs *runState, rc config.Route, pools map[string]*origin.Pool) (fasthttp.RequestHandler, api.FastPathHandler, error) {
	if rc.Static.Root != "" {
		var handler fasthttp.RequestHandler
		var fp *cache.FastPathHandler
		// static root stays cold (path-traversal boundary); a changed
		// static root therefore never reaches here with a differing
		// root, but index/max_file_size ride along hot.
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

// routeHandlerConfig assembles the cache.HandlerConfig for one pool
// route — the shared body of the boot proxied-route block and the
// reload rebuild (issue #951 phase 2).
func (e *engine) routeHandlerConfig(rs *runState, rc config.Route, p *origin.Pool) cache.HandlerConfig {
	cfg := cache.HandlerConfig{
		Upstream:                p.FastHandler(0),
		FastClient:              p.FastClient(),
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
		MaxFetchConcurrency:     rc.Cache.MaxFetchConcurrency,
		FetchTimeout:            resolveRouteFetchTimeout(rc, p),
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
		RefreshBeforeExpiry:     rc.Cache.RefreshBeforeExpiry,
		RouteName:               rc.Name,
		PoolName:                rc.Pool,
		RefreshMetrics:          rs.dpMetrics.RefreshMetricsVec(),
	}
	applyRefreshConfig(&cfg, rc.Cache)
	applyClusterClosures(&cfg, e, rs)
	cfg.PurgeBroadcast = rs.dataPlanePurgeBroadcast()
	cfg.OnInvalidated = rs.cfProp.PropagateForWrite
	return cfg
}

// buildDisabledPoolRouteHandler is the cache-disabled pool-route
// wiring as a single handler (reload rebuild path).
func (e *engine) buildDisabledPoolRouteHandler(rs *runState, rc config.Route, p *origin.Pool) fasthttp.RequestHandler {
	cfg := cache.HandlerConfig{
		Upstream:                p.FastHandler(0),
		FastClient:              p.FastClient(),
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
		MaxFetchConcurrency:     rc.Cache.MaxFetchConcurrency,
		FetchTimeout:            resolveRouteFetchTimeout(rc, p),
		FetchWaitTimeout:        rc.Cache.FetchWaitTimeout,
		MaxStreamingBufferBytes: rc.Cache.MaxStreamingBufferBytes.Bytes(),
		FetchShed:               rs.dpMetrics.FetchShedTotal,
		RouteName:               rc.Name,
		PoolName:                rc.Pool,
		Disabled:                true,
	}
	return cache.NewHandler(cfg).ServeRequest
}

// buildStaticRouteInto wires a static route into the given handler/fp
// slots (reload rebuild path; static root stays cold).
func (e *engine) buildStaticRouteInto(rc config.Route, rs *runState, handler *fasthttp.RequestHandler, fp **cache.FastPathHandler) {
	sh, err := staticfile.New(staticfile.Config{
		Root:       rc.Static.Root,
		IndexFiles: rc.Static.Index,
		MaxBytes:   rc.Static.MaxFileSize.Bytes(),
		Logger:     e.logger,
		RouteLabel: rc.Name,
	})
	if err != nil {
		e.logger.Error("static route init failed, skipping", "route", rc.Name, "error", err)
		return
	}
	var h fasthttp.RequestHandler = sh.ServeRequest
	cacheEnabled := rc.Cache.Enabled != nil && *rc.Cache.Enabled
	if !cacheEnabled {
		if rc.Request.StripPrefix != "" {
			h = stripPrefixFastHTTP(rc.Request.StripPrefix, h)
		}
		if rw := buildPathRewrite(rc); rw != nil {
			h = pathRewriteFastHTTP(rw, h)
		}
		h = wrapStaticRewrites(rc, h)
		*handler = h
		return
	}
	cfg := cache.HandlerConfig{
		Upstream:                h,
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
		MaxFetchConcurrency:     rc.Cache.MaxFetchConcurrency,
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
	applyClusterClosures(&cfg, e, rs)
	cfg.PurgeBroadcast = rs.dataPlanePurgeBroadcast()
	cfg.OnInvalidated = rs.cfProp.PropagateForWrite
	cached := cache.NewHandler(cfg)
	rs.trackHandler(routeIdentity(rc), cached)
	*handler = cached.ServeRequest
	*fp = cache.NewFastPathHandler(cached)
}

package serve

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/buildinfo"
	"github.com/bouine-cache/bouine/internal/cache"
	bouinecf "github.com/bouine-cache/bouine/internal/cloudflare"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/dashboard/templates"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/observability/tracing"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/platform"
	"github.com/bouine-cache/bouine/internal/runtime/shutdown"
	"github.com/bouine-cache/bouine/internal/runtime/supervised"
	"github.com/bouine-cache/bouine/internal/server"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/storage/wal"
	"github.com/bouine-cache/bouine/internal/storage/warm"
	"github.com/bouine-cache/bouine/pkg/api"
	webdash "github.com/bouine-cache/bouine/web/dashboard"

	"golang.org/x/sync/errgroup"

	"github.com/valyala/fasthttp"
)

type engine struct {
	// hotCfg is the config the hot-knob registry reports file values
	// from: the boot config at startup, swapped to each successfully
	// reloaded config (issue #817) so drift reporting answers against
	// the last-loaded file. The boot truth in cfg never changes —
	// cold fields always describe what is actually running. Phase 2
	// (#951) folds the last-applied config into runState.snapshot.cfg,
	// which new code must read instead. Pointer-bearing fields lead
	// the struct so the GC scan prefix stays minimal (fieldalignment).
	hotCfg atomic.Pointer[config.Config]

	startTime  time.Time
	logger     observability.Logger
	cfg        *config.Config
	metrics    *observability.Metrics
	configPath string
}

func newEngine(cfg *config.Config, configPath string, logger *slog.Logger) *engine {
	e := &engine{
		cfg:        cfg,
		configPath: configPath,
		startTime:  time.Now(),
		logger:     observability.NewSampledLogger(logger, observability.DefaultKeySampleRate),
		metrics:    observability.NewMetrics(),
	}
	e.hotCfg.Store(cfg)
	return e
}

// defaultJoinTimeout bounds the cluster join retry budget when
// cluster.join_timeout is unset; surfaced on the dashboard cluster page.
const defaultJoinTimeout = 120 * time.Second

// joinRetryInterval steps the cluster join retry loop; surfaced on the
// dashboard cluster page.
const joinRetryInterval = 2 * time.Second

// runState bundles subsystem references created during engine startup.
// Passed to startAdmin and buildDashboard instead of 10+ positional args.
//
//nolint:govet // fieldalignment: admin-plane wiring struct, not on any hot path
type runState struct {
	store      storage.Store
	pools      map[string]*origin.Pool
	dpMetrics  *observability.DataPlaneMetrics
	rings      *observability.Rings
	headerRing *observability.OriginHeaderRing
	handlers   []*cache.Handler // all cache.Handler instances; per-route knobs filtered via accessor methods

	// fastPathHandlers holds one FastPathHandler per cache-enabled
	// route (proxied and cached-static), built from that route's
	// Handler so pool/policy attribution matches the slow path
	// (issue #696). The engine wires SWR/peer closures onto them and
	// exposes them to the listeners through the router's route table
	// (buildRouter). nil entries never occur: routes without a cache
	// handler register no fast path at all.
	fastPathHandlers []*cache.FastPathHandler

	// router is the data-plane router built by buildHandler/buildRouter;
	// startListeners wraps it into the routed H1 fast path. nil when
	// buildDataPlane has not run (tests that only exercise builders).
	router *server.Router

	// trafficClassify maps the request Host to a configured traffic
	// class, shared by the router and the routed fast path. nil when
	// no classes are configured — everything then carries
	// "unclassified".
	trafficClassify *server.TrafficClassifier

	clusterNode    *cluster.Cluster
	peerFetcher    *cluster.PeerFetcher
	broadcaster    *cluster.Broadcaster
	peersFn        func() []api.PeerInfo
	clusterMetrics *cluster.Metrics

	// snapshot is the atomic hot-swappable routes+pools snapshot
	// (issue #951 phase 2), published at boot by buildRouter and
	// swapped by config reload. The route table inside it is what the
	// router serves from. hotCfg is folded into snapshot.cfg.
	snapshot atomic.Pointer[configSnapshot]
	// originMetrics is the origin metrics registry built at boot, kept
	// so reload-built pools share the same collectors.
	originMetrics *origin.Metrics
	// reloadG is the supervised group for pool probe/reaper goroutines
	// started by a reload swap (decision 11); boot pools' goroutines
	// live on the run() group.
	reloadG *supervised.Group
	// handlersByRoute maps route identity -> live *cache.Handler,
	// used by the reload diff for handler reuse (handlerMu guards it).
	handlersByRoute map[string]*cache.Handler
	// swappedHandlers is the draining set of handlers Closed at swap;
	// engine shutdown joins them (decision 10). swappedMu guards it.
	swappedHandlers []*cache.Handler

	// hotSets is the hot-config audit counter
	// (bouine_config_hot_sets_total), created once at startup so the
	// admin surface and the peer fan-out route share one registration.
	hotSets *prometheus.CounterVec

	// reloads is the config-reload audit counter
	// (bouine_config_reloads_total), created once at startup so the
	// admin reload endpoint and the peer fan-out route share one
	// registration.
	reloads *prometheus.CounterVec

	warmMetrics    *warm.Metrics
	walMetrics     *wal.Metrics
	startupMetrics *observability.StartupMetrics

	cfProp    *cfPropagator
	cfCancel  context.CancelFunc
	seq       *shutdown.Sequencer
	listeners []*server.Listener

	swappedMu    sync.Mutex
	handlerMu    sync.Mutex
	snapshotPath string
	token        string
}

// drainSwapped records a handler Closed at reload-swap so engine
// shutdown joins it (decision 10: swapped-out handlers must stay in a
// draining set that shutdown also joins).
func (rs *runState) drainSwapped(h *cache.Handler) {
	rs.swappedMu.Lock()
	rs.swappedHandlers = append(rs.swappedHandlers, h)
	rs.swappedMu.Unlock()
}

// swappedOut returns the current draining set (shutdown join).
func (rs *runState) swappedOut() []*cache.Handler {
	rs.swappedMu.Lock()
	defer rs.swappedMu.Unlock()
	out := make([]*cache.Handler, len(rs.swappedHandlers))
	copy(out, rs.swappedHandlers)
	return out
}

// invalidationOps provides shared purge/ban/refresh closures used by
// both the admin API and the dashboard, eliminating duplication.
type invalidationOps struct {
	PurgeFn   func(ctx context.Context, url string) error
	BanFn     func(ctx context.Context, hostRegex, pathRegex string) (int, error)
	RefreshFn func(ctx context.Context, url string) error
}

// applyRuntimeTuning sets GOMAXPROCS from the cgroup CPU quota, raises
// the file descriptor limit, and applies the GOGC override from config.
// Called once at startup before any subsystems are initialized.
func (e *engine) applyRuntimeTuning() {
	if n, err := platform.RaiseFileLimit(65536); err != nil {
		e.logger.Warn("failed to raise file descriptor limit", "error", err)
	} else if n > 0 {
		e.logger.Info("file descriptor limit", "soft", n)
	}

	if os.Getenv("GOMAXPROCS") == "" {
		if n := platform.EffectiveGOMAXPROCS(); n > 0 && n != runtime.GOMAXPROCS(0) {
			runtime.GOMAXPROCS(n)
			e.logger.Info("set GOMAXPROCS from cgroup quota",
				"value", n, "num_cpu", runtime.NumCPU())
		}
	}

	if e.cfg.GOGC != nil {
		old := debug.SetGCPercent(*e.cfg.GOGC)
		e.logger.Info("set GOGC from config",
			"value", *e.cfg.GOGC, "previous", old)
	} else if gogcEnv := os.Getenv("GOGC"); gogcEnv != "" {
		e.logger.Info("GOGC from env var", "value", gogcEnv)
	} else {
		e.logger.Info("GOGC using Go default", "value", 100)
	}
}

func (e *engine) run(ctx context.Context) error {
	e.applyRuntimeTuning()

	// Create the sequencer early so the readiness gate is available
	// before initSubsystems. The admin server (started below) wires
	// ReadyFn to seq.IsReady, which checks both the shutdown flag and
	// all registered startup conditions.
	seq := shutdown.NewSequencer(e.logger)
	seq.Gate().Register("store-loaded")
	seq.Gate().Register("listeners-bound")

	// Create a ConditionsFn closure for the /readyz?detail=1 endpoint.
	// This exposes per-condition state so operators can see which startup
	// step is blocking readiness during slow startup.
	conditionsFn := func() []admin.Condition {
		conds := seq.Gate().Conditions()
		result := make([]admin.Condition, len(conds))
		for i, c := range conds {
			result[i] = admin.Condition{Name: c.Name, Ready: c.Ready}
		}
		return result
	}

	// Create a DrainFn closure for the /drain preStop endpoint. It marks
	// the pod as not-ready (so /readyz starts failing and kube-proxy
	// deregisters the pod) and then blocks for the configured drain
	// duration to give endpoint propagation time before SIGTERM arrives.
	drainDuration := e.cfg.Admin.DrainDuration
	if drainDuration <= 0 {
		drainDuration = 10 * time.Second
	}
	drainFn := func() {
		seq.Drain()
		e.logger.Info("drain: marking not-ready, sleeping", "duration", drainDuration.String())
		time.Sleep(drainDuration)
	}

	// Start a minimal admin server (healthz/readyz/version only) before
	// initSubsystems so K8s probes can reach the admin port during the
	// potentially long store-loading phase. The full admin handler is
	// swapped in after subsystems are ready.
	g := supervised.NewGroup(ctx, e.logger)
	adminAddr := e.cfg.Listen.Admin
	if adminAddr == "" {
		adminAddr = ":9000"
	}
	minimalAdmin := admin.NewMinimal(adminAddr, seq.IsReady, conditionsFn, drainFn, e.logger)
	g.Go("admin", minimalAdmin.Serve)

	startupBegin := time.Now()
	e.logger.Info("startup: init subsystems")

	rs, shutdownTracer, err := e.initSubsystems(ctx, seq)
	if err != nil {
		return err
	}
	defer shutdownTracer()

	e.logger.Info("startup: store loaded", "duration", time.Since(startupBegin).String())

	// Store loaded successfully — mark the condition ready.
	seq.Gate().MarkReady("store-loaded")
	updateStartupMetrics(seq, rs.startupMetrics)

	handler := e.buildDataPlane(rs) //nolint:contextcheck // fasthttp handlers take no ctx; the middleware chain derives per-request state from RequestCtx
	e.publishBootSnapshot(rs)       // phase 2 snapshot (issue #951)
	rs.wireGossipInvalidator()      // after buildDataPlane: the callbacks iterate rs.handlers, which buildRouter appends

	e.startBackgroundTasks(g, rs)                                    // rings snapshot, store metrics
	e.swapAdminHandler(ctx, rs, minimalAdmin, conditionsFn, drainFn) // swap full admin routes into the minimal server
	e.startListeners(g, handler, rs)                                 // HTTP/HTTPS data-plane listeners
	e.startHealthChecks(g, rs.pools)                                 // active health probes per upstream pool
	e.startEjectReapers(g, rs.pools)                                 // eject_for window reapers (no-op pools without the knob)
	e.wireRejoinCatchup(ctx, rs)                                     // rejoin catch-up push (issue #951 decision 13)
	e.startClusterJoin(g, rs)                                        // gossip join with retry against seed peers
	e.registerShutdownSteps(g, rs)                                   // ordered drain: readiness, store flush, cluster leave

	// Listeners are started by startListeners (synchronous call above
	// starts the supervised goroutines). Mark ready after the call
	// returns — by then the listeners are bound.
	seq.Gate().MarkReady("listeners-bound")
	updateStartupMetrics(seq, rs.startupMetrics)

	// Cluster join runs in a supervised goroutine (startClusterJoin) and
	// does not gate readiness. This avoids a StatefulSet bootstrapping
	// deadlock where pod-0 can't join because pod-1 hasn't started, but
	// pod-1 won't start until pod-0 is ready.
	e.logStartupCompletion(ctx, seq, rs, startupBegin)

	// Pool probe/reaper goroutines started by reload swaps live on
	// rs.reloadG; wait for them too so they don't outlive the engine
	// (issue #951 decision 11). Their context derives from the run
	// context, so they stop when g.Wait() returns below.
	go func() { _ = rs.reloadG.Wait() }()
	return g.Wait()
}

// logStartupCompletion records the total startup duration once every
// readiness condition is met: synchronously when already ready, or via
// a ticker goroutine while the async cluster join is still in flight.
func (e *engine) logStartupCompletion(ctx context.Context, seq *shutdown.Sequencer, rs *runState, startupBegin time.Time) {
	if seq.IsReady() {
		startupDur := time.Since(startupBegin)
		e.logger.Info("startup: complete", "duration", startupDur.String())
		rs.startupMetrics.ObserveStartupDuration(startupDur.Seconds())
		return
	}
	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if seq.IsReady() {
					startupDur := time.Since(startupBegin)
					e.logger.Info("startup: complete", "duration", startupDur.String())
					rs.startupMetrics.ObserveStartupDuration(startupDur.Seconds())
					rs.startupMetrics.SetPhase("ready")
					return
				}
			}
		}
	}()
}

// initSubsystems creates all subsystem instances and wires them together.
func (e *engine) initSubsystems(ctx context.Context, seq *shutdown.Sequencer) (*runState, func(), error) {
	originMetrics := origin.RegisterMetrics(e.metrics.Registry)
	pools, err := e.buildPools(originMetrics)
	if err != nil {
		return nil, func() {}, err
	}
	// Register warm-tier metrics only when a warm tier is configured.
	// Without this gate, single-node / ephemeral deployments (WarmDir == "")
	// would still expose bouine_warm_* collectors reporting a 0-byte
	// "unlimited" budget, which misleads operators and alert rules into
	// thinking a warm tier exists and is healthy.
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
	// Record that metrics were initialized. If the process restarts,
	// this counter will jump, explaining histogram count discontinuities.
	dpMetrics.MetricsResetTotal.Inc()

	startupMetrics := observability.NewStartupMetrics(e.metrics.Registry)

	// Fall back to OTEL_EXPORTER_OTLP_ENDPOINT env var when the YAML
	// config doesn't set tracing.endpoint. The chassis chart injects
	// this env var pointing at the node-local OTel collector agent.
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

	headerRing := observability.NewOriginHeaderRing()
	rings.HeaderRing = headerRing

	rs := &runState{
		store:          store,
		pools:          pools,
		dpMetrics:      dpMetrics,
		rings:          rings,
		headerRing:     headerRing,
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
	}
	return rs, shutdownTracer, nil
}

// wireGossipInvalidator registers the purge/ban/refresh callbacks that
// apply gossip-received invalidations to rs. Called AFTER buildDataPlane
// completes: the callbacks iterate rs.handlers, which buildRouter is
// still appending during initSubsystems — registering earlier lets a
// gossip frame arriving in that window (a peer retransmitting while
// this node joins mid-boot) race the handler-table append. Before Join
// a node receives no peer frames, so registering at this point drops
// nothing.
func (rs *runState) wireGossipInvalidator() {
	if rs.clusterNode == nil {
		return
	}
	rs.clusterNode.SetInvalidator(cluster.Invalidator{
		PurgeFn: func(ctx context.Context, evt api.PurgeEvent) error {
			return rs.purgeKey(ctx, evt.Key)
		},
		BanFn: func(ctx context.Context, evt api.BanEvent) error {
			_, err := rs.store.Ban(ctx, evt.Predicate)
			return err
		},
		RefreshFn: func(ctx context.Context, evt api.RefreshEvent) error {
			_, err := rs.softPurgeKey(ctx, evt.Key)
			return err
		},
		RefreshSurrogateFn: func(ctx context.Context, evt api.RefreshSurrogateEvent) error {
			_, err := rs.softPurgeSurrogate(ctx, evt.SurrogateKey)
			return err
		},
	})
}

// updateStartupMetrics syncs the readiness gate condition states into
// the Prometheus startup metrics gauges.
func updateStartupMetrics(seq *shutdown.Sequencer, m *observability.StartupMetrics) {
	if m == nil {
		return
	}
	for _, c := range seq.Gate().Conditions() {
		m.SetCondition(c.Name, c.Ready)
	}
}

func (e *engine) resolveAdminToken() string {
	// Env var takes precedence so operators can inject a token via Vault
	// without baking it into the config ConfigMap.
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

func (e *engine) initCloudflare(dpMetrics *observability.DataPlaneMetrics, closeCtx context.Context) *cfPropagator {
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
	var cfInvalidator bouinecf.Invalidator
	if e.cfg.Cloudflare.ZoneID != "" && (cfAPIToken != "" || len(cfAPITokens) > 0) {
		cfClient, cfErr := bouinecf.New(bouinecf.Config{
			ZoneID:    e.cfg.Cloudflare.ZoneID,
			APIToken:  cfAPIToken,
			APITokens: cfAPITokens,
			Timeout:   e.cfg.Cloudflare.Timeout,
		})
		if cfErr != nil {
			e.logger.Warn("cloudflare init failed — propagation disabled", "error", cfErr)
		} else {
			cfInvalidator = cfClient
			// Wire token rotation metrics when multi-token mode is active.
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
	// Purge-by-URL calls draw from a per-account Cloudflare rate limit
	// shared with admin purges; unbatched writes exhaust it fast.
	if e.cfg.Cloudflare.Propagate.Writes && e.cfg.Cloudflare.Batch.MaxBatchSize == 0 {
		e.logger.Warn("cloudflare propagate.writes enabled without batching: every origin write sends one purge-by-URL call; enable cloudflare.batch under write-heavy traffic")
	}
	return buildCFPropagator(cfInvalidator, e.cfg.Cloudflare, dpMetrics, e.logger, closeCtx)
}

// buildDataPlane assembles the data-plane handler chain.
func (e *engine) buildDataPlane(rs *runState) fasthttp.RequestHandler {
	return e.buildHandler(rs)
}

func (e *engine) startBackgroundTasks(g *supervised.Group, rs *runState) {
	g.Go("rings", func(rCtx context.Context) error {
		rs.rings.Start(rCtx, rs.snapshotPath)
		return nil
	})
	// Poll hot-store and warm-store stats every 15 s and update the
	// Prometheus gauges. This keeps bouine_hot_store_* and bouine_warm_store_*
	// current without adding per-request overhead.
	g.Go("store-metrics", func(rCtx context.Context) error {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		var lastEvictions int64
		var lastWarmSelfHeals int64
		var lastGraceHolds int64
		var lastGraceSkips int64
		for {
			select {
			case <-rCtx.Done():
				return nil
			case <-ticker.C:
				s := rs.store.Stats()
				rs.dpMetrics.HotStoreBytes.Set(float64(s.HotBytes))
				rs.dpMetrics.HotStoreEntries.Set(float64(s.HotEntries))
				// Counter: add the delta since last poll.
				delta := s.Evictions - lastEvictions
				if delta > 0 {
					rs.dpMetrics.HotStoreEvictions.Add(float64(delta))
					lastEvictions = s.Evictions
				}
				// Grace holds: delta-added like evictions above. Non-zero
				// during an origin outage on stayin_alive routes (ADR-0051).
				// Extracted to keep startBackgroundTasks' complexity flat.
				updateReaperGraceHoldMetric(rs.dpMetrics, s, &lastGraceHolds)
				updateGraceEvictSkipMetric(rs.dpMetrics, s, &lastGraceSkips)
				rs.dpMetrics.WarmStoreBytes.Set(float64(s.WarmBytes))
				rs.dpMetrics.WarmStoreEntries.Set(float64(s.WarmEntries))
				// Warm-tier disk-pressure gauge: disk_bytes reflects total
				// segment file sizes (live + tombstones + superseded).
				// max_bytes is set once at construction (never changes);
				// only disk_bytes needs polling.
				if rs.warmMetrics != nil {
					rs.warmMetrics.SetDiskBytes(s.WarmDiskBytes)
				}
				warmHealDelta := s.WarmSelfHeals - lastWarmSelfHeals
				if warmHealDelta > 0 {
					rs.dpMetrics.WarmStoreSelfHeals.Add(float64(warmHealDelta))
					lastWarmSelfHeals = s.WarmSelfHeals
				}
				updateStreamingBufferGauge(rs)
				updateWALGauges(rs)
				updateWarmTierGauges(rs)
				updateRefreshGauges(rs)
			}
		}
	})
}

// updateStreamingBufferGauge aggregates streaming buffer bytes across
// all cache handlers. Extracted from startBackgroundTasks so the poll
// loop's complexity stays flat.
func updateStreamingBufferGauge(rs *runState) {
	var streamBufBytes int64
	for _, h := range rs.handlers {
		streamBufBytes += h.StreamingBufferBytes()
	}
	rs.dpMetrics.StreamingBufferBytes.Set(float64(streamBufBytes))
}

// updateWALGauges polls WAL dropped entries, last sync time, and queue
// depth when the store exposes them. Extracted from startBackgroundTasks
// so the poll loop's complexity stays flat.
func updateWALGauges(rs *runState) {
	if walStore, ok := rs.store.(interface {
		WALStats() (int64, time.Time)
	}); ok {
		dropped, lastSync := walStore.WALStats()
		if dropped > 0 {
			rs.dpMetrics.WALDroppedEntries.Add(float64(dropped))
		}
		if !lastSync.IsZero() {
			rs.dpMetrics.WALLastSyncTimestamp.Set(float64(lastSync.UnixNano()) / 1e9)
		}
	}
	if walStore, ok := rs.store.(interface {
		WALQueueDepth() int
	}); ok {
		rs.walMetrics.SetQueueDepth(walStore.WALQueueDepth())
	}
}

// updateWarmTierGauges polls warm-tier over-budget bytes and mmap
// resident-page stats when a warm tier is configured. Extracted from
// startBackgroundTasks so the poll loop's complexity stays flat.
func updateWarmTierGauges(rs *runState) {
	if rs.warmMetrics == nil {
		return
	}
	if warmStore, ok := rs.store.(interface {
		OverBudgetBytes() int64
	}); ok {
		rs.warmMetrics.SetOverBudgetBytes(warmStore.OverBudgetBytes())
	}
	if warmStore, ok := rs.store.(interface {
		MmapStats() (int64, int64)
	}); ok {
		residentBytes, residentPageDelta := warmStore.MmapStats()
		rs.warmMetrics.SetMmapResidentBytes(residentBytes)
		if residentPageDelta > 0 {
			rs.warmMetrics.IncMmapResidentPageDelta(residentPageDelta)
		}
	}
}

// updateRefreshGauges polls the refresh scheduler heap and registry
// sizes per enabled route. Extracted from startBackgroundTasks so the
// poll loop's complexity stays flat.
func updateRefreshGauges(rs *runState) {
	for _, h := range rs.handlers {
		if !h.RefreshEnabled() {
			continue
		}
		scheduled, registry := h.RefreshStats()
		route := h.RouteName()
		if route != "" && rs.dpMetrics.RefreshScheduled != nil {
			rs.dpMetrics.RefreshScheduled.WithLabelValues(route).Set(float64(scheduled))
			rs.dpMetrics.RefreshRegistrySize.WithLabelValues(route).Set(float64(registry))
		}
	}
}

// updateReaperGraceHoldMetric delta-adds the reaper grace-hold counter
// from a Stats snapshot (ADR-0051), updating the caller's last-seen
// value. Extracted from startBackgroundTasks so the poll loop's
// complexity stays flat.
func updateReaperGraceHoldMetric(m *observability.DataPlaneMetrics, s api.Stats, last *int64) {
	if d := s.ReaperGraceHolds - *last; d > 0 {
		m.HotStoreReaperGraceHolds.Add(float64(d))
		*last = s.ReaperGraceHolds
	}
}

// updateGraceEvictSkipMetric delta-adds the grace-evict-skip counter
// from a Stats snapshot (issue #947), updating the caller's last-seen
// value. Extracted next to updateReaperGraceHoldMetric for the same
// complexity reason.
func updateGraceEvictSkipMetric(m *observability.DataPlaneMetrics, s api.Stats, last *int64) {
	if d := s.GraceEvictSkips - *last; d > 0 {
		m.HotStoreGraceEvictSkips.Add(float64(d))
		*last = s.GraceEvictSkips
	}
}

// sanitizedConfig returns a deep copy of the config with secret fields
// zeroed out so GET /v1/config never exposes credentials.
func sanitizedConfig(cfg config.Config) config.Config {
	out := cfg
	out.Admin.Token = ""
	out.Cloudflare.APIToken = ""
	out.TLS = config.TLS{} // zero out cert/key file paths
	out.Cluster.TLS = config.ClusterTLS{}
	return out
}

// policyForURL resolves the cache key policy the data plane would apply
// to a URL: the first route matching the URL's host+path, via the same
// first-match-wins router the data plane uses. Returns nil when no
// route matches (the caller then builds the default host-ful key —
// and an unmatched URL is by definition un-stored, so the mismatch is
// harmless). Admin purge/refresh/cachecheck must compute keys this
// way or routes whose key form differs from the default (include_host:
// false, strip_query_params, ...) would invalidate and inspect keys
// that were never stored.
func policyForURL(rs *runState, rawURL string) *cache.KeyPolicy {
	_, _, policy := routeForURL(rs, rawURL)
	return policy
}

// cacheCheck inspects the cache decision for a URL. It builds the
// cache key with the matching route's key policy (so host-agnostic
// routes report the key the data plane actually computes), falling
// back to the default all-off policy when no route matches.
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

// adminPurgeFn builds the admin purge closure: one local purge pass
// plus the cluster broadcast. Split from swapAdminHandler to keep
// that builder under the line budget.
func (e *engine) adminPurgeFn(rs *runState, ctx context.Context) func(key api.Key) error {
	return func(key api.Key) error {
		if err := rs.purgeKey(ctx, key); err != nil {
			return err
		}
		if rs.broadcaster != nil {
			rs.broadcaster.BroadcastPurge(ctx, key, "")
		}
		return nil
	}
}

// adminBanFn builds the admin ban closure: local ban plus the cluster
// broadcast. Split from swapAdminHandler to keep that builder under
// the line budget, mirroring adminPurgeFn.
func (e *engine) adminBanFn(rs *runState, ctx context.Context) func(expr api.BanExpr) (int, error) {
	return func(expr api.BanExpr) (int, error) {
		n, err := rs.store.Ban(ctx, expr)
		if err != nil {
			return n, err
		}
		if rs.broadcaster != nil {
			rs.broadcaster.BroadcastBan(ctx, expr)
		}
		return n, nil
	}
}

// adminRefreshFn builds the admin refresh closure: local soft purge
// plus the cluster broadcast. Split from swapAdminHandler to keep that
// builder under the line budget, mirroring adminPurgeFn.
func (e *engine) adminRefreshFn(rs *runState, ctx context.Context) func(key api.Key) error {
	return func(key api.Key) error {
		if _, err := rs.softPurgeKey(ctx, key); err != nil {
			return err
		}
		if rs.broadcaster != nil {
			rs.broadcaster.BroadcastRefresh(ctx, key)
		}
		return nil
	}
}

// adminRefreshSurrogateFn builds the admin surrogate refresh closure:
// local soft purge plus the cluster broadcast. Split from
// swapAdminHandler to keep that builder under the line budget,
// mirroring adminPurgeFn.
func (e *engine) adminRefreshSurrogateFn(rs *runState, ctx context.Context) func(sk string) (int, error) {
	return func(sk string) (int, error) {
		n, err := rs.softPurgeSurrogate(ctx, sk)
		if err != nil {
			return n, err
		}
		if rs.broadcaster != nil {
			rs.broadcaster.BroadcastRefreshSurrogate(ctx, sk)
		}
		return n, nil
	}
}

// explainFn builds the admin explain closure (issue #814): the
// decision-tree document for one URL, recomputed read-only. The
// default (node=false) routes through explainOwnerTargeted (issue
// #971), which forwards to the ring owner in strong cluster mode when
// this node is not the owner; node=true serves the local document.
// Split from swapAdminHandler to keep that builder under the line
// budget.
func explainFn(rs *runState) func(ctx context.Context, rawURL string, node bool) admin.ExplainResult {
	return func(ctx context.Context, rawURL string, node bool) admin.ExplainResult {
		if node {
			return explainURL(ctx, rawURL, rs)
		}
		return explainOwnerTargeted(ctx, rawURL, rs)
	}
}

// purgeKey purges a key and its Vary variants from the local store,
// consulting EVERY cache handler. Keys are URL-scoped and the store is
// shared across routes, but variant tracking is per-handler: a variant
// locally filled under route k's handler is tracked there, while
// peer-put registrations land on handlers[0] (the wired onStore
// callback, ADR-0068). Stopping at the first handler that reports the
// key owned — the old behaviour — let a variant tracked only by a
// later handler survive the purge: stored, servable, unkillable
// (RFC 9111 §4.4). Every handler's tracked variants are deleted from
// the shared store; the primary delete is idempotent. Cluster
// broadcast is the caller's responsibility.
func (rs *runState) purgeKey(ctx context.Context, key api.Key) error {
	for _, h := range rs.handlers {
		if _, err := h.Purge(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// dataPlanePurgeBroadcast builds the cache handler hook that fans a
// data-plane invalidation (POST/PUT/DELETE, RFC 9111 §4.4) out to
// cluster peers. Wired in every cluster mode: in strong mode the
// invalidating request lands on a non-owner with probability (N-1)/N
// behind a front load balancer while only the owner stores the key, and
// in eventual mode every node caches independently, so a local-only
// purge fixes exactly one node either way.
//
// The hook uses BroadcastPurgeAsync — enqueue-only, never a synchronous
// flush: the hook fires inside a proxied client request, and the
// batcher's idle path would block that request's response on per-peer
// HTTP fan-out (up to broadcastTimeout per peer in strong mode), taxing
// every invalidating request with the cluster's slowest peer. The
// flush loop delivers within broadcastBatchFlushInterval (10 ms,
// ADR-0044) — the same bound every coalesced event already accepts —
// against an invalidation gap that was previously unbounded (stale
// until TTL). The admin API keeps the synchronous variant: its
// returned-purge-has-fanned-out contract does not apply to a proxied
// response, which is the origin's answer, not ours. Nil when the engine
// runs single-node.
func (rs *runState) dataPlanePurgeBroadcast() func(key api.Key) {
	if rs.broadcaster == nil {
		return nil
	}
	b := rs.broadcaster
	return func(key api.Key) {
		b.BroadcastPurgeAsync(key, "")
	}
}

// softPurgeKey marks the cached object for key as stale across all
// handlers, triggering background revalidation via stale-while-revalidate
// instead of hard-deleting it. This is the correct "refresh" / "soft
// purge" semantic: the object stays servable while a conditional fetch
// refreshes it in the background. It reports whether any handler still
// held the key (SoftPurge's owned flag).
func (rs *runState) softPurgeKey(ctx context.Context, key api.Key) (bool, error) {
	owned := false
	for _, h := range rs.handlers {
		o, err := h.SoftPurge(ctx, key)
		if err != nil {
			return owned, err
		}
		owned = owned || o
	}
	return owned, nil
}

// maxSurrogateRefreshKeys caps how many keys one surrogate refresh
// resolves per call. The admin API returns count = min(matches, cap),
// which is honest about being a lower bound when the cap binds; the
// admin/peer layer still refreshes exactly the returned set. 100k keys
// covers any realistic tag while bounding the per-call work and memory.
const maxSurrogateRefreshKeys = 100 << 10

// softPurgeSurrogate resolves a surrogate key against the local store
// and soft-purges every matching key up to maxSurrogateRefreshKeys
// (plus its Vary variants via SoftPurge). It returns how many distinct
// primary keys were refreshed (the response count = refreshed, a lower
// bound when the cap binds). Admin path only: never on the hit path.
func (rs *runState) softPurgeSurrogate(ctx context.Context, surrogateKey string) (int, error) {
	keys := rs.store.KeysBySurrogate(ctx, surrogateKey, maxSurrogateRefreshKeys)
	refreshed := 0
	for _, key := range keys {
		owned, err := rs.softPurgeKey(ctx, key)
		if err != nil {
			return refreshed, err
		}
		if owned {
			refreshed++
		}
	}
	return refreshed, nil
}

// purgeKeysBatch purges every key locally, then fans the whole batch
// out to peers in one broadcast (ADR-0044). It backs the admin
// /v1/purge/batch endpoint: N keys cost one local pass and one POST
// per peer instead of N of each. ok[i] reports which keys were purged
// locally so the caller can skip Cloudflare propagation for failures.
func (rs *runState) purgeKeysBatch(ctx context.Context, keys []api.Key) (purged, failed int, ok []bool) {
	ok = make([]bool, len(keys))
	for i, key := range keys {
		if err := rs.purgeKey(ctx, key); err != nil {
			failed++
			continue
		}
		ok[i] = true
		purged++
	}
	if rs.broadcaster != nil {
		rs.broadcaster.BroadcastPurges(ctx, keys)
	}
	return purged, failed, ok
}

// buildInvalidationOps creates the shared purge/ban/refresh closures.
// The broadcaster internally detaches from the engine's root context so
// peer fan-out survives shutdown; local store operations use dCtx.
func (e *engine) buildInvalidationOps(ctx context.Context, rs *runState) invalidationOps {
	return invalidationOps{
		PurgeFn: func(dCtx context.Context, urlStr string) error {
			key := cache.BuildKeyFromURL(urlStr, policyForURL(rs, urlStr))
			if err := rs.purgeKey(dCtx, key); err != nil {
				return err
			}
			if rs.broadcaster != nil {
				rs.broadcaster.BroadcastPurge(ctx, key, "")
			}
			rs.cfProp.PropagateForPurge(dCtx, urlStr)
			return nil
		},
		BanFn: func(dCtx context.Context, hostRegex, pathRegex string) (int, error) {
			expr := api.BanExpr{HostRegex: hostRegex, PathRegex: pathRegex}
			n, err := rs.store.Ban(dCtx, expr)
			if err != nil {
				return n, err
			}
			if rs.broadcaster != nil {
				rs.broadcaster.BroadcastBan(ctx, expr)
			}
			rs.cfProp.PropagateForBan(dCtx, expr)
			return n, nil
		},
		RefreshFn: func(dCtx context.Context, urlStr string) error {
			key := cache.BuildKeyFromURL(urlStr, policyForURL(rs, urlStr))
			if _, err := rs.softPurgeKey(dCtx, key); err != nil {
				return err
			}
			if rs.broadcaster != nil {
				rs.broadcaster.BroadcastRefresh(ctx, key)
			}
			rs.cfProp.PropagateForRefresh(dCtx, urlStr)
			return nil
		},
	}
}

// swapAdminHandler builds the full admin handler (all routes, auth,
// dashboard) and atomically swaps it into the already-listening minimal
// admin server. The admin listener was started before initSubsystems so
// K8s probes could reach healthz/readyz during store loading.
func (e *engine) swapAdminHandler(ctx context.Context, rs *runState, minimalAdmin *admin.Server, conditionsFn func() []admin.Condition, drainFn func()) {
	addr := e.cfg.Listen.Admin
	if addr == "" {
		addr = ":9000"
	}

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
	_ = rs.peerFetcher // suppress unused warning when cluster is disabled
	minimalAdmin.SwapHandler(srv.Handler())
}

// peerPurgeApply returns the peer purge applier: deduped via the
// per-issuer seq tracker (ADR-0044) before reaching the store, so a
// purge delivered by both HTTP fan-out and gossip applies once.
func (e *engine) peerPurgeApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerPurgeHandler(func(evt api.PurgeEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		return rs.purgeKey(ctx, evt.Key)
	})
}

// purgeBatchFn builds the admin /v1/purge/batch applier: one local
// purge pass plus one batched cluster broadcast (ADR-0044). Cloudflare
// propagation stays per-URL for successfully purged entries; the CF
// batcher coalesces them into ≤30-item API calls.
func (e *engine) purgeBatchFn(rs *runState, ctx context.Context) func(urls []string) (int, int) {
	return func(urls []string) (int, int) {
		keys := make([]api.Key, len(urls))
		for i, u := range urls {
			keys[i] = cache.BuildKeyFromURL(u, policyForURL(rs, u))
		}
		purged, failed, ok := rs.purgeKeysBatch(ctx, keys)
		for i, u := range urls {
			if ok[i] {
				rs.cfProp.PropagateForPurge(ctx, u)
			}
		}
		return purged, failed
	}
}

// peerBanApply returns the peer ban applier (deduped; see peerPurgeApply).
func (e *engine) peerBanApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerBanHandler(func(evt api.BanEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.store.Ban(ctx, evt.Predicate)
		return err
	})
}

// peerRefreshApply returns the peer refresh applier (deduped; see
// peerPurgeApply). The batch endpoints share it: dedup makes batched
// and unbatched deliveries interchangeable.
func (e *engine) peerRefreshApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerRefreshHandler(func(evt api.RefreshEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.softPurgeKey(ctx, evt.Key)
		return err
	})
}

// peerPurgeBatchApply returns the peer batched-purge applier
// (deduped; see peerPurgeApply).
func (e *engine) peerPurgeBatchApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerPurgeBatchHandler(func(evt api.PurgeEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		return rs.purgeKey(ctx, evt.Key)
	})
}

// peerRefreshBatchApply returns the peer batched-refresh applier
// (deduped; see peerPurgeApply).
func (e *engine) peerRefreshBatchApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerRefreshBatchHandler(func(evt api.RefreshEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.softPurgeKey(ctx, evt.Key)
		return err
	})
}

// peerRefreshSurrogateApply returns the peer surrogate-key refresh
// applier (deduped; see peerPurgeApply). The peer resolves the tag
// against its own store, so it refreshes only what it holds.
func (e *engine) peerRefreshSurrogateApply(rs *runState, ctx context.Context) fasthttp.RequestHandler {
	return cluster.NewPeerRefreshSurrogateHandler(func(evt api.RefreshSurrogateEvent) error {
		if rs.clusterNode.SeenFromPeer(evt.Issuer, evt.Seq) {
			return nil
		}
		_, err := rs.softPurgeSurrogate(ctx, evt.SurrogateKey)
		return err
	})
}

// peerHotSetApply returns the POST /v1/peer/config/hot applier: a
// runtime knob set fanned out by a peer's broadcaster. Applies through
// the shared registry — same validation, normalization, and audit as
// the admin surface, with the issuing node attributed in the log —
// and never re-broadcasts, so the fan-out cannot loop. Unlike the
// invalidation events there is no gossip delivery, hence no seq
// dedup: a set is idempotent (last value wins).
func (e *engine) peerHotSetApply(rs *runState) fasthttp.RequestHandler {
	return cluster.NewPeerHotSetHandler(func(evt api.HotSetEvent) error {
		_, err := e.hotApplyLocal(func() []hotKnob { return e.hotKnobList(rs) }, rs.hotSets,
			admin.HotSetRequest{Key: evt.Key, Value: evt.Value}, evt.Issuer)
		return err
	})
}

// clusterDisabledReason explains a nil peersFn on the admin surface so
// GET /v1/cluster/peers can answer 503 with the cause instead of a
// bare 404 (issue #815 follow-up). Empty when the cluster is live.
func (e *engine) clusterDisabledReason(rs *runState) string {
	if rs.peersFn != nil {
		return ""
	}
	if e.cfg.Listen.Cluster == "" {
		return "cluster is disabled: set listen.cluster to enable the gossip cluster"
	}
	return "cluster is disabled: cluster init failed (see daemon logs)"
}

// buildPeerPutHandler creates the PeerPutHandler and wires its onStore
// callback to the first cache handler (issue #509). StoreFromPeer is
// needed regardless of refresh config: it registers Vary variants in
// the owner's variant set (ADR-0068), without which a cluster-wide URL
// purge would miss peer-put variants. The store is shared across all
// routes, so any handler can do the registration.
func (e *engine) buildPeerPutHandler(rs *runState) *cluster.PeerPutHandler {
	h := cluster.NewPeerPutHandler(rs.store, e.logger)
	if len(rs.handlers) > 0 {
		h.SetOnStore(rs.handlers[0].StoreFromPeer)
	}
	return h
}

// buildDashboard wires and returns the dashboard handler plus its
// fasthttp wrapper. The concrete *dashboard.Handler is returned so the
// admin /v1/status endpoint can reuse its insight evaluation and
// peer-metrics aggregation (issue #813).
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

// buildClusterMeta constructs the cluster metadata card for the dashboard.
func (e *engine) buildClusterMeta(rs *runState) templates.ClusterMeta {
	meta := templates.ClusterMeta{
		ProtocolVersion:  cluster.ClusterProtocolVersion,
		PeerFetchTimeout: cluster.PeerFetchTimeout.String(),
	}
	// Derived from the effective values (including defaults) so the
	// card cannot drift from what the runtime actually does.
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
	// An unset hop_limit resolves to the peer fetcher's MaxHops default,
	// so show the effective value rather than a misleading 0.
	meta.HopLimit = cluster.MaxHops
	if e.cfg.Cluster.HopLimit > 0 {
		meta.HopLimit = e.cfg.Cluster.HopLimit
	}
	return meta
}

// insightsPoolHealth returns a closure that snapshots all upstream pool
// target health for the dashboard insights diagram.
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

// insightsHeaderAudit returns a closure that snapshots the origin header
// audit ring for the dashboard insights engine.
func insightsHeaderAudit(rs *runState) func() map[string]observability.HeaderAuditSummary {
	return func() map[string]observability.HeaderAuditSummary {
		if rs.headerRing == nil {
			return nil
		}
		return rs.headerRing.HeaderAudit()
	}
}

// resolveListenerOptions resolves the tri-state listener socket-option
// knobs into the concrete booleans ListenerConfig takes. TCP Fast Open
// is opt-in: an unset listen.tcp_fast_open stays disabled, matching the
// outbound surfaces (outboundFastOpenDialControl). TCP_DEFER_ACCEPT
// defaults on. SO_REUSEPORT defaults to the platform's support.
func resolveListenerOptions(l config.Listen) (fastOpen, deferAccept, reusePort bool) {
	fastOpen = boolDefault(l.TCPFastOpen, false)
	deferAccept = boolDefault(l.TCPDeferAccept, true)
	reusePort = boolDefault(l.ReusePort, platform.ReusePortSupported)
	return fastOpen, deferAccept, reusePort
}

func (e *engine) startListeners(g *supervised.Group, handler fasthttp.RequestHandler, rs *runState) {
	tcpFastOpen, tcpDeferAccept, reusePort := resolveListenerOptions(e.cfg.Listen)

	// Retired-flag notice (ADR-0069): the keys still parse but nothing
	// reads them; say so once at startup instead of failing the config.
	if e.cfg.Experimental.H1FastPath {
		e.logger.Info("experimental.h1_fast_path is retired: the H1 fast path is always enabled; the flag is ignored")
	}
	if e.cfg.Experimental.H1FastPeerPath {
		e.logger.Info("experimental.h1_fast_peer_path is retired: the fast-path peer branch is always enabled in strong mode; the flag is ignored")
	}

	var fastPathHandler api.FastPathHandler
	// The H1 fast path is the default path (ADR-0069): built whenever
	// a store exists, regardless of the retired experimental flags.
	if rs.store != nil {
		fastPathHandler = e.buildFastPath(rs)
	}

	if e.cfg.Listen.HTTP != "" {
		srv := server.NewHTTP(server.ListenerConfig{
			Addr:           e.cfg.Listen.HTTP,
			Handler:        handler,
			Logger:         e.logger,
			MaxConnections: e.cfg.Listen.MaxConnections,
			IdleTimeout:    e.cfg.Listen.IdleTimeout,
			ReadTimeout:    e.cfg.Listen.ReadTimeout,
			MaxRequestBody: int(e.cfg.Listen.MaxRequestBody.Bytes()),
			TCPFastOpen:    tcpFastOpen,
			TCPDeferAccept: tcpDeferAccept,
			ReusePort:      reusePort,
			FastPath:       fastPathHandler,
			FastMetrics:    rs.dpMetrics,
			Scheme:         "http",
		})
		rs.listeners = append(rs.listeners, srv)
		g.Go("listener-http", srv.Serve)
	}

	if e.cfg.Listen.HTTPS != "" {
		tlsCfg, err := buildTLSConfig(e.cfg)
		if err != nil {
			e.logger.Error("TLS config failed", "error", err)
			return
		}
		srv := server.NewHTTPS(server.ListenerConfig{
			Addr:           e.cfg.Listen.HTTPS,
			Handler:        handler,
			Logger:         e.logger,
			TLSConfig:      tlsCfg,
			MaxConnections: e.cfg.Listen.MaxConnections,
			IdleTimeout:    e.cfg.Listen.IdleTimeout,
			ReadTimeout:    e.cfg.Listen.ReadTimeout,
			MaxRequestBody: int(e.cfg.Listen.MaxRequestBody.Bytes()),
			TCPFastOpen:    tcpFastOpen,
			TCPDeferAccept: tcpDeferAccept,
			ReusePort:      reusePort,
			FastPath:       fastPathHandler,
			FastMetrics:    rs.dpMetrics,
			Scheme:         "https",
		})
		rs.listeners = append(rs.listeners, srv)
		g.Go("listener-https", srv.Serve)
	}
}

// buildFastPath wires the H1 fast path for the listeners from the
// per-route handlers built in buildRouter (issue #696). Each route's
// handler carries its route's pool attribution and KeyPolicy, so
// fast-path hits land in the route's upstream_pool series and the
// peer variant gate runs under the same policy as the slow path.
// Returns nil when no fast path can be built.
func (e *engine) buildFastPath(rs *runState) api.FastPathHandler {
	// SWR: wire onStale per route through that route's own cache
	// Handler, so the background revalidation fetches from the
	// route's upstream and applies the route's TTL/rewrite config.
	// The old store-level wiring used the first refresh-enabled
	// handler for every route (wrong upstream for all others) and
	// wired nothing when no route configured refresh_before_expiry
	// (stale objects never refreshed); per-route wiring fixes both.
	// triggerBgRevalidate's revalSem bounds concurrency per handler.
	for _, fp := range rs.fastPathHandlers {
		owner := fp.Owner()
		if owner == nil {
			// Store-constructed handlers (NewFastPathHandlerFromStore)
			// have no owning route handler to revalidate through; wire
			// SWR only for handlers that carry one.
			continue
		}
		fp.WithOnStale(owner.TriggerBgRevalidateFromFastPath)
		// Peer-served STALE objects are refreshed by the serving node
		// and forwarded to the owner (issue #857).
		fp.WithOnPeerStale(owner.TriggerBgRevalidateFromPeerStale)
	}
	e.wireFastPathPeerFetch(rs)

	// The router owns route semantics; the routed wrapper selects the
	// per-route handler by the router's first-match-wins table. The
	// release target may be any per-route handler: cache.FastPathHandler
	// returns responses to global sync.Pools independent of its
	// receiver (pinned by TestRoutedFastPath_ReleaseCrossInstance), so
	// one target serves every route.
	var release api.FastPathHandler
	if len(rs.fastPathHandlers) > 0 {
		release = rs.fastPathHandlers[0]
	}
	if r := rs.router; r != nil && release != nil {
		e.logger.Info("H1 fast path enabled")
		return server.NewRoutedFastPath(r, release)
	}
	if release == nil {
		// No cache-enabled route exists: no fast path, hits were
		// impossible before this change too (nothing was stored
		// through a cache handler).
		e.logger.Info("H1 fast path disabled: no cache-enabled route")
		return nil
	}
	// Defensive: buildRouter always runs before startListeners
	// (buildDataPlane → buildHandler → buildRouter), so a missing
	// router is a wiring bug, not a config state. Log loudly instead
	// of silently dropping the feature.
	e.logger.Error("H1 fast path disabled: router not built (engine wiring bug)")
	return nil
}

// wireFastPathPeerFetch wires the cluster peer branch (issue #636): on
// a local miss the fast path asks the key's owner before falling
// through to the slow path. Same closures the slow-path handlers use
// (applyClusterClosures), so both paths hit the same ring and fetcher.
// Always attempted (ADR-0069): the slow path has always done owner-first
// peer fetch in strong mode, and the retired experimental.h1_fast_peer_path
// flag only made the fast path inconsistent with it.
// Blocking is per-connection by design: TryHit runs on the connection's
// h1parser goroutine, so a peer-fetch stall affects only that
// connection. No strong-mode cluster (single node, weak mode) means
// there is nothing to wire — Debug, not Error, because that is a normal
// deployment shape now that the branch is default-on.
func (e *engine) wireFastPathPeerFetch(rs *runState) {
	fpOwnerFn, fpPeerFetch := clusterFastPathClosures(e, rs)
	if fpOwnerFn == nil || fpPeerFetch == nil {
		e.logger.Debug("H1 fast path peer branch not wired: no cluster in strong mode")
		return
	}
	for _, fp := range rs.fastPathHandlers {
		fp.WithPeerFetch(fpOwnerFn, fpPeerFetch)
	}
	e.logger.Info("H1 fast path peer fetch enabled")
}

func boolDefault(v *bool, def bool) bool {
	if v == nil {
		return def
	}
	return *v
}

func (e *engine) startHealthChecks(g *supervised.Group, pools map[string]*origin.Pool) {
	for _, pc := range e.cfg.UpstreamPools {
		if pc.Health.Active.Path == "" {
			continue
		}
		p := pools[pc.Name]
		if p == nil {
			continue
		}
		hc := origin.NewActiveHealthChecker(p, origin.ActiveHealthConfig{
			Path:               pc.Health.Active.Path,
			Method:             pc.Health.Active.Method,
			Interval:           pc.Health.Active.Interval,
			Timeout:            pc.Health.Active.Timeout,
			HealthyThreshold:   pc.Health.Active.HealthyThreshold,
			UnhealthyThreshold: pc.Health.Active.UnhealthyThreshold,
			ExpectedCodes:      pc.Health.Active.ExpectedStatusCodes,
		}, e.logger)
		g.Go("health-"+pc.Name, hc.Run)
	}
}

// startEjectReapers runs the eject_for window reaper for every pool whose
// resolved restore window is positive: pools with an explicit eject_for,
// and pools with passive health whose unset window resolved to the
// built-in default (see origin.defaultEjectFor). Pools without passive
// health never eject, so they get no goroutine.
func (e *engine) startEjectReapers(g *supervised.Group, pools map[string]*origin.Pool) {
	for _, pc := range e.cfg.UpstreamPools {
		p := pools[pc.Name]
		if p == nil {
			continue
		}
		reaper := origin.NewEjectReaper(p)
		if reaper == nil {
			continue
		}
		g.Go("eject-reaper-"+pc.Name, reaper.Run)
	}
}

func (e *engine) startClusterJoin(g *supervised.Group, rs *runState) {
	if rs.clusterNode == nil || len(e.cfg.Cluster.Join) == 0 {
		return
	}

	joinTimeout := e.cfg.Cluster.JoinTimeout
	if joinTimeout == 0 {
		joinTimeout = defaultJoinTimeout
	}

	g.Go("cluster-join", func(joinCtx context.Context) error {
		err := e.joinWithRetry(joinCtx, rs.clusterNode, joinTimeout)

		if err == nil {
			e.logger.Info("cluster join succeeded", "members", len(rs.clusterNode.Members()))
			return nil
		}

		e.logger.Warn("cluster join: initial attempt failed, continuing background retry",
			"error", err)

		// Continue retrying in the background. Peers may come up later
		// (e.g., during a rolling update with sequential pod starts).
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-joinCtx.Done():
				return nil
			case <-ticker.C:
				if _, jErr := rs.clusterNode.Join(e.cfg.Cluster.Join); jErr == nil {
					if len(rs.clusterNode.Members()) > 1 {
						e.logger.Info("cluster join succeeded (background retry)",
							"members", len(rs.clusterNode.Members()))
						return nil
					}
				}
			}
		}
	})
}

func (e *engine) registerShutdownSteps(g *supervised.Group, rs *runState) {
	// Leave the cluster and stop the gossip layer before tearing down
	// data-plane listeners. If memberlist is still active while peers
	// close their UDP sockets, gossip/ping goroutines log a flurry of
	// "use of closed network connection" errors — noise, not bugs.
	if rs.clusterNode != nil {
		if rs.peerFetcher != nil {
			rs.seq.AddStep("drain-peer-fetcher", 5*time.Second, func(ctx context.Context) error {
				return rs.peerFetcher.Close(ctx)
			})
		}
		if rs.broadcaster != nil {
			// Flush pending invalidation batches before leaving the
			// cluster so final purges reach all peers (ADR-0044).
			rs.seq.AddStep("drain-broadcaster", 5*time.Second, func(_ context.Context) error {
				rs.broadcaster.Close()
				return nil
			})
		}
		rs.seq.AddStep("cluster-leave", 10*time.Second, func(ctx context.Context) error {
			return rs.clusterNode.Leave(context.WithoutCancel(ctx))
		})
	}
	rs.seq.AddStep("mark-not-ready", 15*time.Second, func(ctx context.Context) error {
		var wg errgroup.Group
		for _, ln := range rs.listeners {
			wg.Go(func() error { return ln.Shutdown(ctx) })
		}
		return wg.Wait()
	})
	// Close refresh-enabled handlers before the store to prevent
	// in-flight background refresh goroutines from calling store.Put
	// on a closed store.
	if len(rs.handlers) > 0 {
		rs.seq.AddStep("drain-refresh-handlers", 10*time.Second, func(ctx context.Context) error {
			var wg errgroup.Group
			for _, h := range rs.handlers {
				if !h.RefreshEnabled() {
					continue
				}
				wg.Go(func() error { return h.Close(ctx) })
			}
			// Swapped-out handlers (config reload Close-at-swap, issue
			// #951 decision 10) are already Closed; join them here so
			// shutdown waits for their in-flight refreshes too.
			for _, h := range rs.swappedOut() {
				wg.Go(func() error { return h.Close(ctx) })
			}
			return wg.Wait()
		})
	}
	rs.seq.AddStep("flush-store", 10*time.Second, func(ctx context.Context) error {
		return rs.store.Close(ctx)
	})
	if rs.cfProp != nil {
		rs.seq.AddStep("drain-cloudflare", 5*time.Second, func(ctx context.Context) error {
			rs.cfCancel()
			return rs.cfProp.Close(ctx)
		})
	}
	g.Go("shutdown-sequencer", func(sqCtx context.Context) error {
		<-sqCtx.Done()
		rs.seq.Execute(context.WithoutCancel(sqCtx))
		return nil
	})
}

// joinWithRetry attempts to join the cluster, retrying every 2 seconds
// for up to joinTimeout. Returns nil if join succeeded (Members() > 1),
// or an error identifying the failure if the deadline was reached.
func (e *engine) joinWithRetry(ctx context.Context, c *cluster.Cluster, joinTimeout time.Duration) error {
	seeds := e.cfg.Cluster.Join
	ticker := time.NewTicker(joinRetryInterval)
	defer ticker.Stop()

	deadline := time.After(joinTimeout)
	for {
		_, err := c.Join(seeds)
		if err != nil {
			e.logger.Debug("cluster join attempt failed, retrying", "error", err)
		}
		if len(c.Members()) > 1 {
			e.logger.Info("cluster join succeeded", "members", len(c.Members()))
			return nil
		}

		select {
		case <-ctx.Done():
			return nil
		case <-deadline:
			return fmt.Errorf("cluster join: gave up after %s, running with local member only", joinTimeout)
		case <-ticker.C:
		}
	}
}

// trackHandler records a route identity -> handler pair for the
// snapshot's handler reuse map (issue #951 phase 2).
func (rs *runState) trackHandler(identity string, h *cache.Handler) {
	rs.handlerMu.Lock()
	if rs.handlersByRoute == nil {
		rs.handlersByRoute = map[string]*cache.Handler{}
	}
	rs.handlersByRoute[identity] = h
	rs.handlerMu.Unlock()
}

// lastHandler returns the most recently appended rs.handlers entry
// (helper for static-route rebuild tracking).
func lastHandler(rs *runState) *cache.Handler {
	if len(rs.handlers) == 0 {
		return nil
	}
	return rs.handlers[len(rs.handlers)-1]
}

// startPoolGoroutines starts active-probe and eject-reaper goroutines
// for pools ADDED by a reload swap, under the reload supervised group
// (decision 11). Pools present at boot already have theirs on the run
// group; their health.active.* settings stay cold.
func (e *engine) startPoolGoroutines(rs *runState, newCfg *config.Config, newPools map[string]*origin.Pool, oldPools map[string]*origin.Pool) {
	if rs.reloadG == nil {
		return
	}
	for _, pc := range newCfg.UpstreamPools {
		if _, existed := oldPools[pc.Name]; existed {
			continue
		}
		p := newPools[pc.Name]
		if p == nil {
			continue
		}
		if pc.Health.Active.Path != "" {
			hc := origin.NewActiveHealthChecker(p, origin.ActiveHealthConfig{
				Path:               pc.Health.Active.Path,
				Method:             pc.Health.Active.Method,
				Interval:           pc.Health.Active.Interval,
				Timeout:            pc.Health.Active.Timeout,
				HealthyThreshold:   pc.Health.Active.HealthyThreshold,
				UnhealthyThreshold: pc.Health.Active.UnhealthyThreshold,
				ExpectedCodes:      pc.Health.Active.ExpectedStatusCodes,
			}, e.logger)
			rs.reloadG.Go("health-"+pc.Name, hc.Run)
		}
		if reaper := origin.NewEjectReaper(p); reaper != nil {
			rs.reloadG.Go("eject-reaper-"+pc.Name, reaper.Run)
		}
	}
}

// peerConfigReloadApply returns the POST /v1/peer/config/reload
// applier (issue #951 phase 2): a (gen, resolvedHash) fan-out from a
// peer. This node re-reads and resolves its own boot file and applies
// only if gen > localGen AND its resolved hash matches; a mismatch
// replies stale_config. Never re-broadcasts, so the fan-out cannot
// loop (decision 9).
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
		res, gen, _ := e.applyConfigReload(ctx, rs, newCfg, reloads)
		_ = res
		return api.ConfigReloadAck{Status: "applied", Gen: gen}, nil
	})
}

// wireRejoinCatchup registers the NotifyJoin rejoin catch-up (issue
// #951 decision 13): when a peer joins (or rejoins after a partition),
// a live member pushes the current (gen, resolvedHash) to it over the
// same /v1/peer/config/reload endpoint; the joiner applies only if its
// resolved hash matches, otherwise it reports stale_config. The
// residual convergence alarm is the generation-skew alert on
// StatusNode.ConfigGen.
func (e *engine) wireRejoinCatchup(ctx context.Context, rs *runState) {
	if rs.clusterNode == nil || rs.broadcaster == nil {
		return
	}
	rs.clusterNode.SetOnPeerJoined(func(peer api.PeerInfo) {
		snap := rs.snapshot.Load()
		if snap == nil {
			return
		}
		go func() {
			//nolint:contextcheck // detached: the push must survive the memberlist event goroutine
			ack, err := rs.broadcaster.PushConfigReloadToPeer(ctx, peer, snap.gen, resolvedConfigSHA256(snap.cfg))
			if err != nil {
				e.logger.Warn("rejoin catch-up push failed", "peer", peer.Name, "error", err)
				return
			}
			e.logger.Info("rejoin catch-up pushed", "peer", peer.Name, "gen", snap.gen, "ack", ack.Status)
		}()
	})
}

package serve

import (
	"context"
	"log/slog"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/internal/cluster"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/platform"
	"github.com/bouine-cache/bouine/internal/runtime/shutdown"
	"github.com/bouine-cache/bouine/internal/runtime/supervised"
	"github.com/bouine-cache/bouine/internal/server"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/storage/wal"
	"github.com/bouine-cache/bouine/internal/storage/warm"
	"github.com/bouine-cache/bouine/pkg/api"
)

type engine struct {
	// hotCfg is what hot-knob drift reports against (issue #817); e.cfg stays
	// boot truth and runState.snapshot.cfg (#951) the last-applied config.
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

// defaultJoinTimeout bounds the join retry budget when cluster.join_timeout is unset.
const defaultJoinTimeout = 120 * time.Second

// joinRetryInterval steps the cluster join retry loop.
const joinRetryInterval = 2 * time.Second

// runState bundles startup-created subsystem references (instead of 10+ positional args).
//
//nolint:govet // fieldalignment: admin-plane wiring struct, not on any hot path
type runState struct {
	store     storage.Store
	pools     map[string]*origin.Pool
	dpMetrics *observability.DataPlaneMetrics
	// coarseClock is the engine's shared cached wall clock (see
	// platform.CoarseClock): injected into the h1parser fast path for its
	// second-scale uses (TTL/Age evaluation, deadline refresh thresholds)
	// so hits skip the per-call clock_gettime. Request-duration metrics
	// deliberately read time.Now — the cached clock's 1ms quantization
	// would flatten their sub-millisecond values.
	coarseClock *platform.CoarseClock
	rings       *observability.Rings
	handlers    []*cache.Handler // all cache.Handler instances; per-route knobs filtered via accessor methods

	// nearCache is the experimental peer near-cache (ADR-0088): one
	// shared instance per engine, injected into the route Handlers
	// selected by nearRoutes and their fast paths, so invalidation
	// applied through any surface reaches the same near entries. Nil
	// when the feature is off (the default) — every *cache.NearCache
	// method is nil-safe.
	nearCache *cache.NearCache

	// nearRoutes is the route-name allowlist resolved from
	// experimental.near_cache.routes (ADR-0088 am #2): only a route
	// whose (post-validation) name is listed gets the near branch;
	// every other route's Handler is wired a nil near cache and keeps
	// paying peer RPCs exactly as before. Empty (or nil nearCache)
	// scopes the feature to nowhere — the fail-closed rollout shape.
	nearRoutes map[string]bool

	// one fast-path handler per cache-enabled route, built from that route's Handler (issue #696).
	fastPathHandlers []*cache.FastPathHandler

	// data-plane router, wrapped into the routed H1 fast path; nil pre-buildDataPlane.
	router *server.Router

	// maps request Host to a traffic class, shared by router and fast path; nil → "unclassified".
	trafficClassify *server.TrafficClassifier

	clusterNode    *cluster.Cluster
	peerFetcher    *cluster.PeerFetcher
	broadcaster    *cluster.Broadcaster
	peersFn        func() []api.PeerInfo
	clusterMetrics *cluster.Metrics

	// hot-swappable routes+pools snapshot (issue #951); published at boot, swapped by reload.
	snapshot atomic.Pointer[configSnapshot]
	// originMetrics is kept so reload-built pools share the same collectors.
	originMetrics *origin.Metrics
	// supervised group for reload-started pool goroutines (decision 11); boot pools live on run().
	reloadG *supervised.Group
	// route identity -> live handler, used by the reload diff (handlerMu guards).
	handlersByRoute map[string]*cache.Handler
	// handlers Closed at swap; shutdown joins them (decision 10). swappedMu guards.
	swappedHandlers []*cache.Handler

	// hot-config audit counter, registered once, shared by admin + peer fan-out.
	hotSets *prometheus.CounterVec

	// config-reload audit counter, registered once, shared by admin + peer fan-out.
	reloads *prometheus.CounterVec

	warmMetrics    *warm.Metrics
	walMetrics     *wal.Metrics
	startupMetrics *observability.StartupMetrics

	cdn       *cdn.Propagator
	seq       *shutdown.Sequencer
	listeners []*server.Listener

	swappedMu    sync.Mutex
	handlerMu    sync.Mutex
	snapshotPath string
	token        string
}

// drainSwapped records a handler Closed at swap so shutdown joins it (decision 10).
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

// applyRuntimeTuning sets GOMAXPROCS, the file limit, and GOGC once at startup.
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

	// Sequencer first: the readiness gate must exist before initSubsystems.
	seq := shutdown.NewSequencer(e.logger)
	seq.Gate().Register("store-loaded")
	seq.Gate().Register("listeners-bound")

	// /readyz?detail=1: per-condition state so operators see which step blocks.
	conditionsFn := func() []admin.Condition {
		conds := seq.Gate().Conditions()
		result := make([]admin.Condition, len(conds))
		for i, c := range conds {
			result[i] = admin.Condition{Name: c.Name, Ready: c.Ready}
		}
		return result
	}

	// /drain preStop: not-ready so kube-proxy deregisters, then sleep for endpoint propagation.
	drainDuration := e.cfg.Admin.DrainDuration
	if drainDuration <= 0 {
		drainDuration = 10 * time.Second
	}
	drainFn := func() {
		seq.Drain()
		e.logger.Info("drain: marking not-ready, sleeping", "duration", drainDuration.String())
		time.Sleep(drainDuration)
	}

	// Minimal admin first so K8s probes work during store loading; full handler swaps in after.
	g := supervised.NewGroup(ctx, e.logger)
	adminAddr := e.adminAddr()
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

	seq.Gate().MarkReady("store-loaded")
	updateStartupMetrics(seq, rs.startupMetrics)

	// Coarse clock: one cached wall clock for the h1parser fast path and
	// the data-plane metrics — hits read one atomic pointer instead of a
	// per-call vDSO clock_gettime (see platform.CoarseClock). Owned by the
	// supervised group; created before buildDataPlane, which injects it.
	rs.coarseClock = platform.NewCoarseClock(platform.DefaultCoarseClockInterval)
	g.Go("coarse-clock", rs.coarseClock.Run)

	handler := e.buildDataPlane(rs) //nolint:contextcheck // fasthttp handlers take no ctx; the middleware chain derives per-request state from RequestCtx
	e.publishBootSnapshot(rs)       // phase 2 snapshot (issue #951)
	rs.wireGossipInvalidator()      // after buildDataPlane: the callbacks iterate rs.handlers, which buildRouter appends

	e.startBackgroundTasks(g, rs)
	e.swapAdminHandler(ctx, rs, minimalAdmin, conditionsFn, drainFn)
	e.startListeners(g, handler, rs)
	e.startHealthChecks(g, rs.pools)
	e.startEjectReapers(g, rs.pools) // no-op for pools without eject_for
	e.wireRejoinCatchup(ctx, rs)     // rejoin catch-up push (issue #951 decision 13)
	e.startClusterJoin(g, rs)
	e.registerShutdownSteps(g, rs) // ordered drain: readiness, store flush, cluster leave

	// startListeners binds synchronously, so listeners are bound once it returns.
	seq.Gate().MarkReady("listeners-bound")
	updateStartupMetrics(seq, rs.startupMetrics)

	// Join never gates readiness: a StatefulSet deadlock would follow (pod-0 ↔ pod-1).
	e.logStartupCompletion(ctx, seq, rs, startupBegin)

	// Wait on reload-started goroutines (issue #951 decision 11) to not outlive the engine.
	go func() { _ = rs.reloadG.Wait() }()
	return g.Wait()
}

// logStartupCompletion records startup duration once every readiness condition is met.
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

// updateStartupMetrics syncs readiness conditions into the startup gauges.
func updateStartupMetrics(seq *shutdown.Sequencer, m *observability.StartupMetrics) {
	if m == nil {
		return
	}
	for _, c := range seq.Gate().Conditions() {
		m.SetCondition(c.Name, c.Ready)
	}
}

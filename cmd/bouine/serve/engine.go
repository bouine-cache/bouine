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
	"github.com/bouine-cache/bouine/internal/cloudflare"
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

	cfProp    *cloudflare.Propagator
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

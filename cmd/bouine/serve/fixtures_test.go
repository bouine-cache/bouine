package serve

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/dashboard"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/origin"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/pkg/api"
)

// newEngineForTest builds an engine with the common test wiring — the
// newTestLogger and a fresh metrics registry — so the ~90 call sites
// that only need cfg+logger(+metrics) stop repeating the literal. A nil
// cfg stays nil (some knob tests deliberately run cfg-less); options
// override the defaults for the sites that need a captured logger or a
// shared registry.
func newEngineForTest(cfg *config.Config, opts ...func(*engine)) *engine {
	e := &engine{
		cfg:     cfg,
		logger:  newTestLogger(),
		metrics: observability.NewMetrics(),
	}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

// withEngineLogger replaces newEngineForTest's default logger (e.g. a
// captureLogger for boot-log assertions, or a discard logger).
func withEngineLogger(l observability.Logger) func(*engine) {
	return func(e *engine) { e.logger = l }
}

// withEngineMetrics replaces newEngineForTest's fresh registry so tests
// that assert on one shared registry (engine metrics and dpMetrics)
// keep observing the same collectors.
func withEngineMetrics(m *observability.Metrics) func(*engine) {
	return func(e *engine) { e.metrics = m }
}

// routedFixtureConfig is the option state of routedFixture.
type routedFixtureConfig struct {
	pool        string
	target      string
	routes      []config.Route
	hotMaxBytes config.ByteSize
	rings       *observability.Rings
	logger      observability.Logger
}

// routedFixtureOpt configures routedFixture.
type routedFixtureOpt func(*routedFixtureConfig)

// routedPool names the single upstream pool (default "app").
func routedPool(name string) routedFixtureOpt {
	return func(c *routedFixtureConfig) { c.pool = name }
}

// routedTarget points the pool at a raw address instead of spinning up
// an origin server (tests that bring their own server, or deliberately
// dial nothing).
func routedTarget(addr string) routedFixtureOpt {
	return func(c *routedFixtureConfig) { c.target = addr }
}

// routedRoutes registers the route table.
func routedRoutes(routes ...config.Route) routedFixtureOpt {
	return func(c *routedFixtureConfig) { c.routes = routes }
}

// routedHotMaxBytes sets storage.hot_max_bytes (the bare-config zero
// budget evicts fills before they can be probed).
func routedHotMaxBytes(n config.ByteSize) routedFixtureOpt {
	return func(c *routedFixtureConfig) { c.hotMaxBytes = n }
}

// routedRings wires a rings instance into the runState (default none).
func routedRings(r *observability.Rings) routedFixtureOpt {
	return func(c *routedFixtureConfig) { c.rings = r }
}

// routedLogger replaces routedFixture's default logger (boot-log
// capture tests).
func routedLogger(l observability.Logger) routedFixtureOpt {
	return func(c *routedFixtureConfig) { c.logger = l }
}

// routedFixture assembles the standard routed test stack around one
// origin: an engine whose single upstream pool targets the origin
// handler's server (or routedTarget's address), a real store (closed
// with the test), live pools, dpMetrics on the engine's own registry,
// and a router installed as rs.router. The engine is returned so
// callers can assert against its own registry and cfg; nothing is
// validated behind the caller's back. This replaces the four
// near-duplicate builders the package used to carry (buildTestRouter,
// buildExplainRouter, keysFixture's stack, testDisabledRouteEngine) and
// their inline copies.
func routedFixture(t *testing.T, originHandler fasthttp.RequestHandler, opts ...routedFixtureOpt) (*engine, *runState) {
	t.Helper()
	c := routedFixtureConfig{pool: "app", logger: newTestLogger()}
	for _, opt := range opts {
		opt(&c)
	}
	target := c.target
	if target == "" {
		require.NotNil(t, originHandler, "routedFixture needs an origin handler or a routedTarget")
		originSrv := fasthttptest.NewServer(t, originHandler)
		t.Cleanup(originSrv.Close)
		target = originSrv.Addr
	}
	e := &engine{
		cfg: &config.Config{
			UpstreamPools: []config.UpstreamPool{{Name: c.pool, Targets: []string{target}}},
			Routes:        c.routes,
			Storage:       config.Storage{HotMaxBytes: c.hotMaxBytes},
		},
		logger:  c.logger,
		metrics: observability.NewMetrics(),
	}
	store, err := e.buildStore(nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	pools, err := e.buildPools(origin.RegisterMetrics(e.metrics.Registry))
	require.NoError(t, err)
	rs := &runState{
		store:     store,
		pools:     pools,
		rings:     c.rings,
		dpMetrics: observability.NewDataPlaneMetrics(e.metrics.Registry),
	}
	rs.router = e.buildRouter(rs)
	require.NotNil(t, rs.router)
	return e, rs
}

// dashFixture builds the dashboard.Handler wrapping rs and the given
// peer list — the shared shape of the cluster-mode keys/status tests
// (issue #971).
func dashFixture(rs *runState, peersFn func() []api.PeerInfo) *dashboard.Handler {
	_, dash := dashboard.New(dashboard.Config{
		Rings:    rs.rings,
		PeersFn:  peersFn,
		SelfAddr: "self:9000",
		Logger:   observability.NoopLogger{},
		StoreFn:  rs.store.Stats,
		Version:  "test",
	})
	return dash
}

// cacheBodyFixture builds a real hot store plus a cache.Handler with a
// no-op upstream — the handler exists only so runState.handlers is
// populated. The store is closed with the test.
func cacheBodyFixture(t *testing.T) (*storage.HotStore, *cache.Handler) {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 30, NumShards: 16})
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	handler := cache.NewHandler(cache.HandlerConfig{
		Upstream: func(ctx *fasthttp.RequestCtx) {},
		Store:    store,
		Logger:   newTestLogger(),
	})
	return store, handler
}

package serve

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
)

// This file pins the engine-side near-cache wiring (ADR-0088): the
// feature's construction (one shared instance + registered metrics),
// its disabled default, and the inert-config warning — enabling
// experimental.near_cache without a live strong-mode cluster is a
// config the operator must hear about, not one the daemon silently
// ignores.

func nearWiringEngine(t *testing.T, mode config.ClusterMode, logs *bytes.Buffer) *engine {
	t.Helper()
	e := &engine{
		cfg: &config.Config{
			Cluster: config.Cluster{Mode: mode},
			Experimental: config.ExperimentalConfig{
				NearCache: &config.NearCacheConfig{
					Enabled:  true,
					Routes:   []string{"r1"},
					MaxBytes: 32 << 20,
					MaxTTL:   45 * time.Second,
				},
			},
		},
		metrics: observability.NewMetrics(),
		logger:  slog.New(slog.NewTextHandler(logs, nil)),
	}
	return e
}

func TestBuildNearCache_DisabledIsNil(t *testing.T) {
	t.Parallel()
	logs := &bytes.Buffer{}
	e := &engine{
		cfg:     &config.Config{},
		metrics: observability.NewMetrics(),
		logger:  slog.New(slog.NewTextHandler(logs, nil)),
	}
	require.Nil(t, e.buildNearCache(true), "no near_cache block means no instance")
	require.NotContains(t, logs.String(), "near-cache", "nothing is logged for the default")
}

func TestBuildNearCache_StrongClusterIsSilent(t *testing.T) {
	t.Parallel()
	logs := &bytes.Buffer{}
	e := nearWiringEngine(t, config.ClusterModeStrong, logs)
	near := e.buildNearCache(true)
	require.NotNil(t, near)
	assert.Contains(t, logs.String(), "experimental near-cache enabled")
	assert.NotContains(t, logs.String(), "level=WARN", "a live strong cluster has nothing to warn about")
}

// TestBuildNearCache_LogsSettingsInEffect pins the startup line: a zero
// in the config means "use the built-in default", and the line must
// report that default, not the zero.
func TestBuildNearCache_LogsSettingsInEffect(t *testing.T) {
	t.Parallel()
	logs := &bytes.Buffer{}
	e := nearWiringEngine(t, config.ClusterModeStrong, logs)
	e.cfg.Experimental.NearCache.MaxBytes = 0
	e.cfg.Experimental.NearCache.MaxTTL = 0
	near := e.buildNearCache(true)
	require.NotNil(t, near)
	assert.Contains(t, logs.String(), fmt.Sprintf("max_bytes=%d max_object_size=%d max_ttl=%s",
		near.MaxBytes(), near.MaxObjectBytes(), near.MaxTTL()))
	assert.EqualValues(t, 32<<20, near.MaxBytes())
	assert.EqualValues(t, 2<<20, near.MaxObjectBytes())
	assert.NotContains(t, logs.String(), "max_bytes=0 ", "the raw zero must not be reported")
}

func TestBuildNearCache_WarnsWhenInert(t *testing.T) {
	t.Parallel()
	t.Run("eventual mode", func(t *testing.T) {
		t.Parallel()
		logs := &bytes.Buffer{}
		e := nearWiringEngine(t, config.ClusterModeEventual, logs)
		require.NotNil(t, e.buildNearCache(true))
		assert.Contains(t, logs.String(), "not in strong mode", "an inert feature must be visible")
	})
	t.Run("cluster init failed", func(t *testing.T) {
		t.Parallel()
		logs := &bytes.Buffer{}
		e := nearWiringEngine(t, config.ClusterModeStrong, logs)
		require.NotNil(t, e.buildNearCache(false))
		assert.Contains(t, logs.String(), "not in strong mode", "the warning covers a dead cluster too")
	})
	t.Run("single node", func(t *testing.T) {
		t.Parallel()
		logs := &bytes.Buffer{}
		e := nearWiringEngine(t, "", logs)
		require.NotNil(t, e.buildNearCache(false))
		assert.Contains(t, logs.String(), "not in strong mode")
	})
}

func TestBuildNearCache_MetricsRegistered(t *testing.T) {
	t.Parallel()
	logs := &bytes.Buffer{}
	e := nearWiringEngine(t, config.ClusterModeStrong, logs)
	require.NotNil(t, e.buildNearCache(true))
	count := 0
	families, err := e.metrics.Registry.Gather()
	require.NoError(t, err)
	for _, mf := range families {
		if strings.HasPrefix(mf.GetName(), "bouine_near_cache_") {
			count++
		}
	}
	assert.EqualValues(t, 3, count, "hits, admissions and invalidations counters must be registered")
}

// TestBuildNearCache_WarnsWhenNoRoutesSelected pins the fail-closed
// rollout shape (ADR-0088 am #2): enabled with an empty routes
// allowlist still builds the shared instance (config, metrics, ban
// surfaces stay live) but the near path runs nowhere — and the
// operator is told, exactly like the not-in-strong-mode warning.
func TestBuildNearCache_WarnsWhenNoRoutesSelected(t *testing.T) {
	t.Parallel()
	logs := &bytes.Buffer{}
	e := nearWiringEngine(t, config.ClusterModeStrong, logs)
	e.cfg.Experimental.NearCache.Routes = nil
	require.NotNil(t, e.buildNearCache(true), "the instance is built: surfaces stay live, scoping selects nothing")
	assert.Contains(t, logs.String(), "no routes selected", "an empty allowlist must be visible")
	assert.NotContains(t, logs.String(), "not in strong mode", "a live strong cluster has nothing else to warn about")
}

// TestNearCacheFor_Scoping pins the route scoping resolution: the
// shared instance for allowlisted route names, nil for everything
// else — other routes, unnamed routes (never selectable), a disabled
// feature, and an empty allowlist.
func TestNearCacheFor_Scoping(t *testing.T) {
	t.Parallel()
	logs := &bytes.Buffer{}
	e := nearWiringEngine(t, config.ClusterModeStrong, logs)
	near := e.buildNearCache(true)
	require.NotNil(t, near)

	rs := &runState{
		nearCache:  near,
		nearRoutes: nearRouteAllowlist(e.cfg.Experimental.NearCache),
	}
	require.NotNil(t, rs.nearRoutes, "a non-empty allowlist resolves to a set")
	assert.Same(t, near, rs.nearCacheFor("r1"), "an allowlisted route gets the shared instance")
	assert.Nil(t, rs.nearCacheFor("other"), "a route outside the allowlist is scoped out")
	assert.Nil(t, rs.nearCacheFor(""), "an unnamed route is never selectable")

	// Fail-closed shapes: disabled feature, empty allowlist.
	rsOff := &runState{nearCache: nil, nearRoutes: nearRouteAllowlist(nil)}
	assert.Nil(t, rsOff.nearCacheFor("r1"), "a disabled feature scopes every route out")
	rsEmpty := &runState{
		nearCache:  near,
		nearRoutes: nearRouteAllowlist(&config.NearCacheConfig{Enabled: true}),
	}
	assert.Nil(t, rsEmpty.nearCacheFor("r1"), "an empty allowlist scopes every route out, even with the instance live")
}

package serve

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/dashboard/templates"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/pkg/api"
)

// warnLogger keeps the warnings a test engine logs, and every line it logs at any level when a
// test asks for them.
type warnLogger struct {
	observability.NoopLogger
	mu     sync.Mutex
	warned []string
	lines  []string
}

func (l *warnLogger) Warn(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warned = append(l.warned, msg)
	l.lines = append(l.lines, msg+" "+sprintArgs(args))
}

func (l *warnLogger) Info(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, msg+" "+sprintArgs(args))
}

func (l *warnLogger) Error(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, msg+" "+sprintArgs(args))
}

func (l *warnLogger) Debug(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, msg+" "+sprintArgs(args))
}

func (l *warnLogger) warnings() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.warned)
}

// logged returns every line the engine logged, with the attributes it carried.
func (l *warnLogger) logged() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.lines)
}

func sprintArgs(args []any) string {
	out := ""
	for _, arg := range args {
		out += fmt.Sprint(arg) + " "
	}
	return out
}

// cdnEngine builds an engine with its own registry and a warning log, and closes its CDN
// propagator when the test ends.
func cdnEngine(t *testing.T, cfg *config.Config) (*engine, *warnLogger, *cdn.Propagator) {
	t.Helper()
	logger := &warnLogger{}
	e := newEngineForTest(cfg, withEngineLogger(logger))
	propagator := e.initCDN(context.Background())
	t.Cleanup(func() { require.NoError(t, propagator.Close(context.Background())) })
	return e, logger, propagator
}

func providerNames(propagator *cdn.Propagator) []string {
	return propagator.Providers()
}

// assertRegistered checks whether the purge metrics of a provider are in the registry: a
// second registration succeeds exactly when nothing was registered under that name.
func assertRegistered(t *testing.T, registry prometheus.Registerer, provider string, want bool) {
	t.Helper()
	_, err := observability.NewCDNPurgeMetrics(registry, provider)
	if want {
		assert.Error(t, err, "the %s metrics must be registered", provider)
	} else {
		assert.NoError(t, err, "the %s metrics must not be registered", provider)
	}
}

func TestInitCDN_NothingConfigured(t *testing.T) {
	t.Setenv("CF_API_TOKEN", "")
	t.Setenv("CF_API_TOKENS", "")
	t.Setenv("FASTLY_API_TOKEN", "")
	e, logger, propagator := cdnEngine(t, &config.Config{})

	assert.Empty(t, providerNames(propagator))
	assert.Empty(t, logger.warnings(), "a provider that is not configured at all is not a problem")
	assertRegistered(t, e.metrics.Registry, "cloudflare", false)
	assertRegistered(t, e.metrics.Registry, "fastly", false)
}

func TestInitCDN_CloudflareFromTheConfigFile(t *testing.T) {
	t.Setenv("CF_API_TOKEN", "")
	_, logger, propagator := cdnEngine(t, &config.Config{
		Cloudflare: config.CloudflareConfig{
			ZoneID:   "zone-1",
			APIToken: "token",
			Propagate: config.CDNPropagation{
				Purge: true, Ban: true, Refresh: true, Writes: true,
			},
			Batch: config.CDNBatchConfig{MaxBatchSize: 30},
		},
	})

	assert.Equal(t, []string{"cloudflare"}, providerNames(propagator))
	status := propagator.Status()
	require.Len(t, status, 1)
	assert.Equal(t, api.CDNStatus{
		Provider:      "cloudflare",
		ScopeID:       "zone-1",
		Enabled:       true,
		Async:         true,
		BatchEnabled:  true,
		TokenCount:    1,
		LastError:     nil,
		LastSuccessAt: nil,
	}, status[0])
	assert.Empty(t, logger.warnings())
}

func TestInitCDN_CloudflareTokenFromTheEnvironment(t *testing.T) {
	t.Setenv("CF_API_TOKEN", "env-token")
	_, _, propagator := cdnEngine(t, &config.Config{
		Cloudflare: config.CloudflareConfig{ZoneID: "zone-from-config"},
	})

	assert.Equal(t, []string{"cloudflare"}, providerNames(propagator))
	assert.Equal(t, "zone-from-config", propagator.Status()[0].ScopeID)
}

func TestInitCDN_IncompleteCloudflareBlockIsReported(t *testing.T) {
	t.Setenv("CF_API_TOKEN", "")
	t.Setenv("CF_API_TOKENS", "")
	_, logger, propagator := cdnEngine(t, &config.Config{
		Cloudflare: config.CloudflareConfig{ZoneID: "zone-without-token"},
	})

	// The provider is listed as not enabled: an operator who wrote a block that misses a
	// field sees it, rather than a provider that silently vanished.
	assert.Equal(t, []string{"cloudflare"}, providerNames(propagator))
	status := propagator.Status()
	require.Len(t, status, 1)
	assert.False(t, status[0].Enabled)
	assert.Equal(t, []string{"cloudflare propagation disabled"}, logger.warnings())
}

func TestInitCDN_FastlyFromTheConfigFile(t *testing.T) {
	t.Setenv("FASTLY_API_TOKEN", "")
	_, logger, propagator := cdnEngine(t, &config.Config{
		Fastly: config.FastlyConfig{
			ServiceID: "service-1",
			APIToken:  "token",
			Propagate: config.CDNPropagation{
				Purge: true, Ban: true, Refresh: true, Writes: true,
			},
			Batch: config.CDNBatchConfig{MaxBatchSize: 256},
		},
	})

	assert.Equal(t, []string{"fastly"}, providerNames(propagator))
	status := propagator.Status()
	require.Len(t, status, 1)
	assert.Equal(t, api.CDNStatus{
		Provider:      "fastly",
		ScopeID:       "service-1",
		Enabled:       true,
		Async:         true,
		BatchEnabled:  true,
		TokenCount:    1,
		LastError:     nil,
		LastSuccessAt: nil,
	}, status[0])
	assert.Empty(t, logger.warnings())
}

func TestInitCDN_FastlyTokenFromTheEnvironment(t *testing.T) {
	t.Setenv("FASTLY_API_TOKEN", "env-token")
	_, _, propagator := cdnEngine(t, &config.Config{
		Fastly: config.FastlyConfig{ServiceID: "service-from-config"},
	})

	assert.Equal(t, []string{"fastly"}, providerNames(propagator))
	assert.Equal(t, "service-from-config", propagator.Status()[0].ScopeID)
}

func TestInitCDN_IncompleteFastlyBlockIsReported(t *testing.T) {
	t.Setenv("FASTLY_API_TOKEN", "")
	_, logger, propagator := cdnEngine(t, &config.Config{
		Fastly: config.FastlyConfig{APIToken: "token-without-service"},
	})

	assert.Equal(t, []string{"fastly"}, providerNames(propagator))
	status := propagator.Status()
	require.Len(t, status, 1)
	assert.False(t, status[0].Enabled)
	assert.Equal(t, []string{"fastly propagation disabled"}, logger.warnings())
}

func TestInitCDN_BothProviders(t *testing.T) {
	e, _, propagator := cdnEngine(t, &config.Config{
		Cloudflare: config.CloudflareConfig{ZoneID: "zone-1", APIToken: "cf-token"},
		Fastly:     config.FastlyConfig{ServiceID: "service-1", APIToken: "fastly-token"},
	})

	assert.Equal(t, []string{"cloudflare", "fastly"}, providerNames(propagator))
	assertRegistered(t, e.metrics.Registry, "cloudflare", true)
	assertRegistered(t, e.metrics.Registry, "fastly", true)
	assertRegistered(t, e.metrics.Registry, "absent", false)
}

func TestCloudflareStatus_MapsTheProviderPipeline(t *testing.T) {
	t.Setenv("CF_API_TOKEN", "token")
	_, _, propagator := cdnEngine(t, &config.Config{
		Cloudflare: config.CloudflareConfig{
			ZoneID:    "zone-1",
			APIToken:  "token",
			Async:     boolPtr(false),
			Batch:     config.CDNBatchConfig{MaxBatchSize: 30},
			Circuit:   config.CDNCircuitConfig{Enabled: true},
			Retry:     config.CDNRetryConfig{Enabled: true},
			Propagate: config.CDNPropagation{Purge: true},
		},
	})
	block := config.CloudflareConfig{Async: boolPtr(false)}

	status := cloudflareStatus(propagator, block)

	assert.Equal(t, admin.CloudflareStatus{
		ZoneID:        "zone-1",
		CircuitState:  "closed",
		TokenCount:    1,
		Enabled:       true,
		Async:         false,
		BatchEnabled:  true,
		LastError:     nil,
		LastSuccessAt: nil,
	}, status)
}

func TestCloudflareStatus_WithoutCloudflare(t *testing.T) {
	propagator := cdn.NewPropagator()

	status := cloudflareStatus(propagator, config.CloudflareConfig{})

	assert.Equal(t, admin.CloudflareStatus{Enabled: false, Async: true, LastError: nil, LastSuccessAt: nil}, status)
}

func TestCDNStatusCards(t *testing.T) {
	t.Setenv("CF_API_TOKEN", "token")
	t.Setenv("FASTLY_API_TOKEN", "token")
	_, _, propagator := cdnEngine(t, &config.Config{
		Cloudflare: config.CloudflareConfig{ZoneID: "zone-1", APIToken: "token"},
		Fastly:     config.FastlyConfig{ServiceID: "service-1", APIToken: "token"},
	})

	cards := cdnStatusCards(propagator.Status())

	assert.Equal(t, []templates.CDNStatusCard{
		{Provider: "Cloudflare", ScopeLabel: "zone", ScopeID: "zone-1", Enabled: true, Async: true},
		{Provider: "Fastly", ScopeLabel: "service", ScopeID: "service-1", Enabled: true, Async: true},
	}, cards)
}

func TestCDNStatusCards_CarryTheOutcomeOfCalls(t *testing.T) {
	failure := "fastly: API error 403"
	success := "2026-12-21T12:00:00Z"

	cards := cdnStatusCards([]api.CDNStatus{{Provider: "fastly", Enabled: true, CircuitState: "open", DLQDepth: 4, LastLagMs: 12, LastError: &failure, LastSuccessAt: &success}})

	require.Len(t, cards, 1)
	assert.Equal(t, failure, cards[0].LastError)
	assert.Equal(t, success, cards[0].LastSuccess)
	assert.Equal(t, "open", cards[0].CircuitState)
	assert.Equal(t, 4, cards[0].DLQDepth)
	assert.Equal(t, int64(12), cards[0].LastLagMs)
}

func TestInitCDN_NeverLogsAToken(t *testing.T) {
	t.Setenv("CF_API_TOKEN", "env-secret-token")
	logger := &warnLogger{}
	e := newEngineForTest(&config.Config{
		Cloudflare: config.CloudflareConfig{ZoneID: "zone-1"},
		Fastly:     config.FastlyConfig{ServiceID: "service-1", APIToken: "file-secret-token"},
	}, withEngineLogger(logger))
	propagator := e.initCDN(context.Background())
	t.Cleanup(func() { _ = propagator.Close(context.Background()) })
	statuses := propagator.Status()

	require.Len(t, statuses, 2, "both providers are enabled by the environment and the file")
	lines := logger.logged()
	require.NotEmpty(t, lines, "the engine must have logged its providers")
	for _, line := range lines {
		assert.NotContains(t, line, "secret-token", "a token reached the log")
	}
	for _, status := range statuses {
		assert.NotContains(t, status.ScopeID, "secret-token")
	}
}

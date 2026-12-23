package cdn_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/pkg/api"
)

// fanout builds a propagator over one named fake target per provider name.
func fanout(t *testing.T, names ...string) (*cdn.Propagator, []*harness) {
	t.Helper()
	var harnesses []*harness
	var pipelines []*cdn.Pipeline
	for _, name := range names {
		h := newHarness(t, allForwarded(true), newNamedTarget(name))
		harnesses = append(harnesses, h)
		pipelines = append(pipelines, h.pipeline)
	}
	return cdn.NewPropagator(pipelines...), harnesses
}

func TestPropagator_ForwardsEveryOperationToEveryProvider(t *testing.T) {
	t.Parallel()
	propagator, harnesses := fanout(t, "one", "two")

	propagator.PropagateForPurge(context.Background(), "https://example.com/p")
	propagator.PropagateForBan(context.Background(), api.BanExpr{SurrogateKey: "k"})
	propagator.PropagateForRefresh(context.Background(), "https://example.com/r")
	propagator.PropagateForRefreshSurrogate(context.Background(), "k2")
	propagator.PropagateForWrite("https://example.com/w")

	for _, h := range harnesses {
		h.target.waitForCalls(t, 5)
		require.NoError(t, h.pipeline.Close(context.Background()))
		assert.ElementsMatch(t, []string{"https://example.com/p", "https://example.com/r", "https://example.com/w"}, h.target.recordedValues(kindURLs))
		assert.ElementsMatch(t, []string{"k", "k2"}, h.target.recordedValues(kindTags))
	}
	assert.Equal(t, []string{"one", "two"}, propagator.Providers())
}

func TestPropagator_WithoutPipelinesDoesNothing(t *testing.T) {
	t.Parallel()
	propagator := cdn.NewPropagator()

	propagator.PropagateForPurge(context.Background(), "https://example.com/a")
	propagator.PropagateForWrite("https://example.com/a")

	assert.Empty(t, propagator.Providers())
	assert.Empty(t, propagator.Status())
	assert.Equal(t, int64(0), propagator.SkippedTotal())
	require.NoError(t, propagator.Close(context.Background()))
}

func TestPropagator_SkipsPipelinesWithoutTarget(t *testing.T) {
	t.Parallel()
	metrics, err := newFakeMetrics()
	require.NoError(t, err)
	disabled := cdn.NewPipeline(nil, allForwarded(true), metrics, &recordingLogger{}, context.Background())
	h := newHarness(t, allForwarded(true), newFakeTarget())
	propagator := cdn.NewPropagator(disabled, h.pipeline)

	assert.Equal(t, []string{"fake"}, propagator.Providers())
}

// TestPropagator_ProvidersFailIndependently pins that the circuit breaker of a failing
// provider stops nothing on another one.
func TestPropagator_ProvidersFailIndependently(t *testing.T) {
	t.Parallel()
	failing := newFakeTarget()
	failing.setFail(failAll)
	down := newHarness(t, cdn.PipelineConfig{
		Purge:   true,
		Circuit: &cdn.CircuitConfig{FailureThreshold: 1, OpenTimeout: time.Hour},
	}, failing)
	up := newHarness(t, allForwarded(false), newFakeTarget())
	propagator := cdn.NewPropagator(down.pipeline, up.pipeline)

	// The pipelines send synchronously, so the circuit of the failing provider opens after
	// its first call and refuses the second one.
	propagator.PropagateForPurge(context.Background(), "https://example.com/a")
	propagator.PropagateForPurge(context.Background(), "https://example.com/b")

	require.NoError(t, propagator.Close(context.Background()))
	assert.Len(t, down.target.recorded(), 1, "the failing provider is asked once, then its circuit opens")
	assert.Len(t, up.target.recorded(), 2, "the healthy provider is asked for every purge")
	statuses := propagator.Status()
	require.Len(t, statuses, 2)
	assert.Equal(t, "open", statuses[0].CircuitState)
	assert.Equal(t, "", statuses[1].CircuitState, "no circuit breaker is configured on the healthy provider")
}

func TestPropagator_StatusListsEveryProviderInOrder(t *testing.T) {
	t.Parallel()
	propagator, harnesses := fanout(t, "one", "two")

	statuses := propagator.Status()

	require.Len(t, statuses, 2)
	assert.Equal(t, "one", statuses[0].Provider)
	assert.Equal(t, "two", statuses[1].Provider)
	for _, h := range harnesses {
		require.NoError(t, h.pipeline.Close(context.Background()))
	}
}

// TestPropagator_ReportsAProviderWhoseBlockIsIncomplete pins the status of a configured but
// incomplete block: the provider is listed with enabled false, and nothing is forwarded to it.
func TestPropagator_ReportsAProviderWhoseBlockIsIncomplete(t *testing.T) {
	t.Parallel()
	propagator := cdn.NewPropagator(cdn.NewDisabled("fastly"))

	assert.Equal(t, []string{"fastly"}, propagator.Providers())
	statuses := propagator.Status()
	require.Len(t, statuses, 1)
	assert.Equal(t, "fastly", statuses[0].Provider)
	assert.False(t, statuses[0].Enabled)
	assert.Empty(t, statuses[0].CircuitState)

	propagator.PropagateForPurge(context.Background(), "https://example.com/p")
	require.ErrorIs(t, propagator.PropagateExternal(context.Background(), api.CDNPropagateRequest{
		Kind: "urls", Items: []string{"https://example.com/q"},
	}), cdn.ErrNotEnabled)
	require.NoError(t, propagator.Close(context.Background()))
	assert.Zero(t, propagator.SkippedTotal())
}

func TestPropagator_SkippedTotalSumsEveryProvider(t *testing.T) {
	t.Parallel()
	propagator, harnesses := fanout(t, "one", "two")
	for _, h := range harnesses {
		h.target.plan = func(cdn.Event) cdn.Plan {
			return cdn.None(cdn.Skip{Reason: "unsupported_ban"})
		}
	}
	propagator.PropagateForBan(context.Background(), api.BanExpr{PathRegex: "/a"})
	propagator.PropagateForBan(context.Background(), api.BanExpr{PathRegex: "/b"})

	assert.Equal(t, int64(4), propagator.SkippedTotal())
}

func TestPropagator_ExternalRequestGoesToEveryProvider(t *testing.T) {
	t.Parallel()
	propagator, harnesses := fanout(t, "one", "two")

	require.NoError(t, propagator.PropagateExternal(context.Background(), api.CDNPropagateRequest{Kind: "urls", Items: []string{"u"}}))

	for _, h := range harnesses {
		h.target.waitForCalls(t, 1)
	}
}

func TestPropagator_ExternalRequestFailsWhenNoProviderTakesIt(t *testing.T) {
	t.Parallel()
	propagator, harnesses := fanout(t, "one")

	require.ErrorIs(t, propagator.PropagateExternal(context.Background(), api.CDNPropagateRequest{Kind: "hosts", Items: []string{"example.com"}}), cdn.ErrUnsupportedKind)
	assert.Equal(t, 1.0, counterValue(t, harnesses[0].metrics.PurgeSkipped.WithLabelValues("unsupported_kind")))
}

func TestPropagator_ExternalRequestWithoutProviders(t *testing.T) {
	t.Parallel()
	propagator := cdn.NewPropagator()

	require.ErrorIs(t, propagator.PropagateExternal(context.Background(), api.CDNPropagateRequest{Kind: "urls", Items: []string{"u"}}), cdn.ErrNotEnabled)
}

func TestPropagator_ExternalRequestToOneProvider(t *testing.T) {
	t.Parallel()
	propagator, harnesses := fanout(t, "one", "two")
	req := api.CDNPropagateRequest{Kind: "urls", Items: []string{"u"}}

	require.NoError(t, propagator.PropagateExternalTo(context.Background(), "one", req))

	harnesses[0].target.waitForCalls(t, 1)
	assert.Empty(t, harnesses[1].target.recorded())
	require.ErrorIs(t, propagator.PropagateExternalTo(context.Background(), "absent", req), cdn.ErrNotEnabled)
}

func TestPropagator_CloseReportsADrainItCouldNotFinish(t *testing.T) {
	t.Parallel()
	healthy := newHarness(t, allForwarded(true), newFakeTarget())
	blocking := newFakeTarget()
	blocking.block = make(chan struct{})
	defer close(blocking.block)
	slow := newHarness(t, cdn.PipelineConfig{Async: true, Purge: true}, blocking)
	propagator := cdn.NewPropagator(healthy.pipeline, slow.pipeline)
	propagator.PropagateForPurge(context.Background(), "https://example.com/a")
	blocking.waitForCalls(t, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := propagator.Close(ctx)

	require.ErrorIs(t, err, context.DeadlineExceeded)
}

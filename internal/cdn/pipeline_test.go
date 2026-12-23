package cdn_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/pkg/api"
)

var fakeKinds = []cdn.KindSpec{
	{Name: "urls", MaxPerCall: 2, FlushOp: cdn.OpPurge, ExternalName: "urls"},
	{Name: "tags", FlushOp: cdn.OpBan, ExternalName: "tags"},
	{Name: "hosts", FlushOp: cdn.OpBan},
}

var errRejected = errors.New("fake: rejected")

type fakeCall struct {
	kind    cdn.Kind
	items   []string
	ctxLive bool
}

// fakeTarget records every call it receives. fail decides which items a call fails, block,
// when set, holds every call until it is closed, and silent leaves a call unrecorded and
// unsignalled: a benchmark has nobody to receive the signal and must not pay for the record.
type fakeTarget struct {
	name   string
	mu     sync.Mutex
	calls  []fakeCall
	fail   func(items []string) ([]string, error)
	block  chan struct{}
	silent bool
	kinds  []cdn.KindSpec // replaces fakeKinds when set
	plan   func(ev cdn.Event) cdn.Plan
	called chan struct{}
}

func newFakeTarget() *fakeTarget {
	return newNamedTarget("fake")
}

// newNamedTarget is a fake target that reports name as its provider.
func newNamedTarget(name string) *fakeTarget {
	return &fakeTarget{name: name, called: make(chan struct{}, 256)}
}

func (f *fakeTarget) Name() string    { return f.name }
func (f *fakeTarget) Scope() string   { return "scope-1" }
func (f *fakeTarget) TokenCount() int { return 1 }
func (f *fakeTarget) Kinds() []cdn.KindSpec {
	if f.kinds != nil {
		return f.kinds
	}
	return fakeKinds
}

func (f *fakeTarget) Classify(err error) string {
	if errors.Is(err, errRejected) {
		return "client_error"
	}
	return "network_error"
}

// planDefault maps every URL event to one URL and every surrogate key to one tag. A ban
// without a surrogate key is an operation the fake cannot express.
func planDefault(ev cdn.Event) cdn.Plan {
	switch ev.Op {
	case cdn.OpPurge, cdn.OpRefresh, cdn.OpWrite:
		return cdn.One(cdn.Item{Kind: kindURLs, Value: ev.URL})
	case cdn.OpRefreshSurrogate:
		return cdn.One(cdn.Item{Kind: kindTags, Value: ev.Ban.SurrogateKey})
	case cdn.OpBan:
		if ev.Ban.SurrogateKey == "" {
			return cdn.None(cdn.Skip{Reason: "unsupported_ban", Detail: "no purge by path or host", Recurring: true})
		}
		return cdn.One(cdn.Item{Kind: kindTags, Value: ev.Ban.SurrogateKey})
	default:
		return cdn.None(cdn.Skip{})
	}
}

func (f *fakeTarget) Plan(ev cdn.Event) cdn.Plan {
	if f.plan != nil {
		return f.plan(ev)
	}
	return planDefault(ev)
}

func (f *fakeTarget) Flush(ctx context.Context, kind cdn.Kind, items []string) ([]string, error) {
	if f.silent {
		return nil, nil
	}
	f.mu.Lock()
	f.calls = append(f.calls, fakeCall{kind: kind, items: slices.Clone(items), ctxLive: ctx.Err() == nil})
	fail, block := f.fail, f.block
	f.mu.Unlock()

	f.called <- struct{}{}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return items, ctx.Err()
		}
	}
	if fail != nil {
		return fail(items)
	}
	return nil, nil
}

func failAll([]string) ([]string, error) { return nil, errRejected }

func failTail(items []string) ([]string, error) { return slices.Clone(items[1:]), errRejected }

func (f *fakeTarget) setFail(fail func([]string) ([]string, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = fail
}

// waitForCalls blocks until the target was called n times or five seconds pass.
func (f *fakeTarget) waitForCalls(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for range n {
		select {
		case <-f.called:
		case <-deadline:
			t.Fatalf("the target was not called %d times", n)
		}
	}
}

func (f *fakeTarget) recorded() []fakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeTarget) recordedValues(kind cdn.Kind) []string {
	var values []string
	for _, call := range f.recorded() {
		if call.kind == kind {
			values = append(values, call.items...)
		}
	}
	return values
}

// warning is one log record of level warn.
type warning struct {
	msg    string
	fields map[string]any
}

// recordingLogger keeps the warnings a pipeline logs.
type recordingLogger struct {
	observability.NoopLogger
	mu     sync.Mutex
	logged []warning
}

func (l *recordingLogger) Warn(msg string, args ...any) {
	record := warning{msg: msg, fields: make(map[string]any, len(args)/2)}
	for i := 0; i+1 < len(args); i += 2 {
		if key, ok := args[i].(string); ok {
			record.fields[key] = args[i+1]
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.logged = append(l.logged, record)
}

func (l *recordingLogger) warnings() []warning {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.logged)
}

// harness is a pipeline with the objects a test inspects.
type harness struct {
	pipeline *cdn.Pipeline
	target   *fakeTarget
	metrics  *observability.CDNPurgeMetrics
	logger   *recordingLogger
}

func allForwarded(async bool) cdn.PipelineConfig {
	return cdn.PipelineConfig{Async: async, Purge: true, Ban: true, Refresh: true, Writes: true}
}

// newHarness builds a pipeline over target and closes it when the test ends.
func newHarness(t testing.TB, cfg cdn.PipelineConfig, target *fakeTarget) *harness {
	t.Helper()
	metrics, err := newFakeMetrics()
	require.NoError(t, err)
	logger := &recordingLogger{}
	pipeline := cdn.NewPipeline(target, cfg, metrics, logger, context.Background())
	t.Cleanup(func() { _ = pipeline.Close(context.Background()) })
	return &harness{pipeline: pipeline, target: target, metrics: metrics, logger: logger}
}

func TestPipeline_ForwardsPurgeAsyncAndSync(t *testing.T) {
	t.Parallel()
	for _, async := range []bool{true, false} {
		t.Run(asyncName(async), func(t *testing.T) {
			h := newHarness(t, allForwarded(async), newFakeTarget())

			h.pipeline.PropagateForPurge(context.Background(), "https://example.com/page")

			h.target.waitForCalls(t, 1)
			require.NoError(t, h.pipeline.Close(context.Background()))
			calls := h.target.recorded()
			require.Len(t, calls, 1)
			assert.Equal(t, kindURLs, calls[0].kind)
			assert.Equal(t, []string{"https://example.com/page"}, calls[0].items)
			assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "ok")))
		})
	}
}

func asyncName(async bool) string {
	if async {
		return "async"
	}
	return "sync"
}

func TestPipeline_OperationIsNotForwardedWhenItsFlagIsOff(t *testing.T) {
	t.Parallel()
	sends := map[string]func(p *cdn.Pipeline){
		"purge":             func(p *cdn.Pipeline) { p.PropagateForPurge(context.Background(), "https://example.com/a") },
		"ban":               func(p *cdn.Pipeline) { p.PropagateForBan(context.Background(), api.BanExpr{SurrogateKey: "k"}) },
		"refresh":           func(p *cdn.Pipeline) { p.PropagateForRefresh(context.Background(), "https://example.com/a") },
		"refresh surrogate": func(p *cdn.Pipeline) { p.PropagateForRefreshSurrogate(context.Background(), "k") },
		"write":             func(p *cdn.Pipeline) { p.PropagateForWrite("https://example.com/a") },
	}
	for name, send := range sends {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, cdn.PipelineConfig{Async: true}, newFakeTarget())

			send(h.pipeline)

			assert.Empty(t, h.target.recorded())
			assert.Equal(t, 0.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "ok")))
		})
	}
}

func TestPipeline_WithoutTargetForwardsNothing(t *testing.T) {
	t.Parallel()
	metrics, err := observability.NewCDNPurgeMetrics(prometheus.NewRegistry(), "fake")
	require.NoError(t, err)
	pipeline := cdn.NewPipeline(nil, allForwarded(true), metrics, &recordingLogger{}, context.Background())

	pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	pipeline.PropagateForWrite("https://example.com/a")

	assert.False(t, pipeline.Enabled())
	assert.Equal(t, api.CDNStatus{Provider: "", Enabled: false, Async: true, LastError: nil, LastSuccessAt: nil}, pipeline.Status())
	require.NoError(t, pipeline.Close(context.Background()))
}

func TestPipeline_WriteNeverWaitsForTheProvider(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.block = make(chan struct{})
	h := newHarness(t, allForwarded(false), target)

	returned := make(chan struct{})
	go func() {
		h.pipeline.PropagateForWrite("https://example.com/a")
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("a write waited for the provider")
	}
	close(target.block)
	require.NoError(t, h.pipeline.Close(context.Background()))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("write", "ok")))
}

func TestPipeline_RewritesTheSchemeOfWritesOnly(t *testing.T) {
	t.Parallel()
	h := newHarness(t, cdn.PipelineConfig{
		Async: true, Purge: true, Refresh: true, Writes: true, URLScheme: "https",
	}, newFakeTarget())

	h.pipeline.PropagateForWrite("http://example.com/a?b=1")
	h.pipeline.PropagateForPurge(context.Background(), "http://example.com/admin")
	h.pipeline.PropagateForRefresh(context.Background(), "http://example.com/admin-refresh")

	h.target.waitForCalls(t, 3)
	assert.ElementsMatch(t, []string{
		"https://example.com/a?b=1",
		"http://example.com/admin",
		"http://example.com/admin-refresh",
	}, h.target.recordedValues(kindURLs))
}

func TestPipeline_KeepsTheSchemeWhenNoneIsPinned(t *testing.T) {
	t.Parallel()
	for _, scheme := range []string{"", "auto"} {
		h := newHarness(t, cdn.PipelineConfig{Writes: true, URLScheme: scheme}, newFakeTarget())

		h.pipeline.PropagateForWrite("http://example.com/a")

		h.target.waitForCalls(t, 1)
		assert.Equal(t, []string{"http://example.com/a"}, h.target.recordedValues(kindURLs))
	}
}

func TestPipeline_BanAndRefreshSurrogateUseThePlannedKind(t *testing.T) {
	t.Parallel()
	h := newHarness(t, allForwarded(false), newFakeTarget())

	h.pipeline.PropagateForBan(context.Background(), api.BanExpr{SurrogateKey: "product-1"})
	h.pipeline.PropagateForRefreshSurrogate(context.Background(), "product-2")

	calls := h.target.recorded()
	require.Len(t, calls, 2)
	assert.Equal(t, kindTags, calls[0].kind)
	assert.Equal(t, []string{"product-1"}, calls[0].items)
	assert.Equal(t, kindTags, calls[1].kind)
	assert.Equal(t, []string{"product-2"}, calls[1].items)
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("ban", "ok")))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("refresh_surrogate", "ok")))
}

func TestPipeline_SendsOneCallPerKind(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.plan = func(cdn.Event) cdn.Plan {
		return cdn.Many([]cdn.Item{
			{Kind: kindURLs, Value: "a"},
			{Kind: kindTags, Value: "t1"},
			{Kind: kindURLs, Value: "b"},
			{Kind: kindTags, Value: "t2"},
		}, cdn.Skip{})
	}
	h := newHarness(t, allForwarded(false), target)

	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")

	calls := target.recorded()
	require.Len(t, calls, 2, "the items of one kind share a call")
	assert.Equal(t, kindURLs, calls[0].kind)
	assert.Equal(t, []string{"a", "b"}, calls[0].items)
	assert.Equal(t, kindTags, calls[1].kind)
	assert.Equal(t, []string{"t1", "t2"}, calls[1].items)
}

func TestPipeline_PartialSkipStillForwardsTheMappablePart(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.plan = func(ev cdn.Event) cdn.Plan {
		return cdn.Many([]cdn.Item{{Kind: kindURLs, Value: ev.Ban.PathRegex}},
			cdn.Skip{Reason: "compound_ban", Detail: "host regex has anchors"})
	}
	h := newHarness(t, allForwarded(false), target)

	h.pipeline.PropagateForBan(context.Background(), api.BanExpr{PathRegex: "/a", HostRegex: "example.com"})

	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeSkipped.WithLabelValues("compound_ban")))
	assert.Len(t, target.recorded(), 1)
	warnings := h.logger.warnings()
	require.Len(t, warnings, 1)
	assert.Equal(t, "fake propagation skipped", warnings[0].msg)
	assert.Equal(t, "host regex has anchors", warnings[0].fields["reason"])
	assert.Equal(t, true, warnings[0].fields["partial"])
}

func TestPipeline_RecurringSkipIsLoggedOnceAndAlwaysCounted(t *testing.T) {
	t.Parallel()
	h := newHarness(t, allForwarded(false), newFakeTarget())

	for range 3 {
		h.pipeline.PropagateForBan(context.Background(), api.BanExpr{PathRegex: "^/api/"})
	}

	assert.Equal(t, 3.0, counterValue(t, h.metrics.PurgeSkipped.WithLabelValues("unsupported_ban")))
	warnings := h.logger.warnings()
	require.Len(t, warnings, 1, "a skip repeated by every event of its kind is logged once")
	assert.Empty(t, h.target.recorded())
}

func TestPipeline_UnmappableInputIsLoggedEveryTime(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.plan = func(ev cdn.Event) cdn.Plan {
		return cdn.None(cdn.Skip{Reason: "path_regex_metacharacters", Detail: ev.Ban.PathRegex})
	}
	h := newHarness(t, allForwarded(false), target)

	for _, pattern := range []string{"/a.*", "/b.*"} {
		h.pipeline.PropagateForBan(context.Background(), api.BanExpr{PathRegex: pattern})
	}

	warnings := h.logger.warnings()
	require.Len(t, warnings, 2, "each input that cannot be mapped is logged, with the input")
	assert.Equal(t, "/a.*", warnings[0].fields["reason"])
	assert.Equal(t, "/b.*", warnings[1].fields["reason"])
}

func TestPipeline_FailureIsCountedQueuedAndReported(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.setFail(failAll)
	h := newHarness(t, cdn.PipelineConfig{
		Async: false, Purge: true,
		Retry: &cdn.RetryQueueConfig{BaseDelay: time.Hour},
	}, target)

	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")

	status := h.pipeline.Status()
	require.NotNil(t, status.LastError)
	assert.Equal(t, "fake: rejected", *status.LastError)
	assert.Nil(t, status.LastSuccessAt)
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "client_error")))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.DLQEnqueued.WithLabelValues("urls")))
	assert.Equal(t, 1, status.DLQDepth)
	warnings := h.logger.warnings()
	require.Len(t, warnings, 1)
	assert.Equal(t, "fake propagation failed", warnings[0].msg)
	assert.Equal(t, "client_error", warnings[0].fields["error_type"])
}

func counterValue(t *testing.T, metric prometheus.Metric) float64 {
	t.Helper()
	var value dto.Metric
	require.NoError(t, metric.Write(&value))
	return value.GetCounter().GetValue()
}

func gaugeValue(t *testing.T, metric prometheus.Metric) float64 {
	t.Helper()
	var value dto.Metric
	require.NoError(t, metric.Write(&value))
	return value.GetGauge().GetValue()
}

// TestPipeline_QueuesOnlyTheItemsTheProviderDidNotTake pins the contract of Flush: a
// provider that fails part of a batch says which items, and only those are queued.
func TestPipeline_QueuesOnlyTheItemsTheProviderDidNotTake(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.setFail(failTail)
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour},
		Retry: &cdn.RetryQueueConfig{BaseDelay: time.Hour},
	}, target)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/b")

	require.NoError(t, h.pipeline.Close(context.Background()))

	assert.Equal(t, 1.0, counterValue(t, h.metrics.DLQDropped.WithLabelValues("urls")))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.DLQEnqueued.WithLabelValues("urls")), "the item the provider named, not the one it took")
	assert.Equal(t, 2.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "client_error")), "the flush and the last attempt of the queue")
}

// TestPipeline_QueuesEveryItemWhenTheProviderNamesNone pins the other half: an error that
// comes without a list of failed items means the whole batch failed.
func TestPipeline_QueuesEveryItemWhenTheProviderNamesNone(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.setFail(failAll)
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour},
		Retry: &cdn.RetryQueueConfig{BaseDelay: time.Hour},
	}, target)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/b")

	require.NoError(t, h.pipeline.Close(context.Background()))

	assert.Equal(t, 2.0, counterValue(t, h.metrics.DLQDropped.WithLabelValues("urls")))
}

func newFakeMetrics() (*observability.CDNPurgeMetrics, error) {
	return observability.NewCDNPurgeMetrics(prometheus.NewRegistry(), "fake")
}

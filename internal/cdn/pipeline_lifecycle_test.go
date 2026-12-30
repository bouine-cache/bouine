package cdn_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/pkg/api"
)

func contextWithTimeout(t *testing.T, d time.Duration) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), d)
}

// TestPipeline_CloseDrainsThePendingBatchWithALiveContext is the regression test for the
// shutdown that lost its pending batch: the last flush runs with the context given to Close,
// whatever became of the context the pipeline was built from.
func TestPipeline_CloseDrainsThePendingBatchWithALiveContext(t *testing.T) {
	t.Parallel()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	target := newFakeTarget()
	metrics, err := newFakeMetrics()
	require.NoError(t, err)
	h := &harness{pipeline: cdn.NewPipeline(target, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 100, MaxWait: time.Hour},
	}, metrics, &recordingLogger{}, cancelled), target: target, metrics: metrics}
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/b")

	drainCtx, drainCancel := contextWithTimeout(t, 5*time.Second)
	defer drainCancel()
	require.NoError(t, h.pipeline.Close(drainCtx))

	calls := target.recorded()
	require.Len(t, calls, 1)
	assert.ElementsMatch(t, []string{"https://example.com/a", "https://example.com/b"}, calls[0].items)
	assert.True(t, calls[0].ctxLive, "the last flush must not run with a cancelled context")
	assert.Equal(t, 2.0, counterValue(t, h.metrics.BatchFlushed.WithLabelValues("urls")))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "ok")))
}

// TestPipeline_CloseKeepsTheItemsOfAFlushItCut pins the drain of a pipeline without a retry
// queue: a flush a batch had started is cut, hands its items back to the bucket, and the last
// flush of the same goroutine sends them again. Without that, the items of a cut flush were
// lost while most of the budget was left.
func TestPipeline_CloseKeepsTheItemsOfAFlushItCut(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.block = make(chan struct{})
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: 20 * time.Millisecond},
	}, target)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	target.waitForCalls(t, 1)

	closed := make(chan error, 1)
	go func() { closed <- h.pipeline.Close(context.Background()) }()
	require.Eventually(t, func() bool { return len(target.recorded()) == 2 },
		5*time.Second, time.Millisecond, "the drain sends the item the cut flush returned")
	close(target.block)

	require.NoError(t, <-closed)
	assert.Equal(t, []string{"https://example.com/a", "https://example.com/a"}, target.recordedValues(kindURLs),
		"the cut flush and the last flush of the drain")
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "shut_down")))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "ok")))
	assert.Equal(t, 0.0, gaugeValue(t, h.metrics.DLQDepth))
}

// TestPipeline_CloseWaitsForASynchronousCallInFlight pins that the drain joins a call the
// caller waits for: the queue it may reach must still be open.
func TestPipeline_CloseWaitsForASynchronousCallInFlight(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.block = make(chan struct{})
	h := newHarness(t, cdn.PipelineConfig{
		Async: false, Purge: true,
		Retry: &cdn.RetryQueueConfig{BaseDelay: time.Hour},
	}, target)
	go h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	target.waitForCalls(t, 1)

	closed := make(chan error, 1)
	go func() { closed <- h.pipeline.Close(context.Background()) }()
	select {
	case <-closed:
		t.Fatal("Close returned while a synchronous call was in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(target.block)

	require.NoError(t, <-closed)
	assert.Len(t, target.recorded(), 1)
}

// TestPipeline_FailedBatchWithoutQueueIsNotRetried pins the other side of the drain rescue:
// outside the drain a batch the CDN refuses is dropped after one attempt, and counted by its
// error type, so a permanent failure cannot turn into one call per batch window.
func TestPipeline_FailedBatchWithoutQueueIsNotRetried(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.setFail(failAll)
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: 5 * time.Millisecond},
	}, target)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	target.waitForCalls(t, 1)

	require.Never(t, func() bool { return len(target.recorded()) > 1 },
		100*time.Millisecond, time.Millisecond, "several batch windows pass without another call")

	require.NoError(t, h.pipeline.Close(context.Background()))
	assert.Len(t, target.recorded(), 1)
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "client_error")))
}

// TestPipeline_ExternalRequestAfterCloseBeganIsCounted pins the admission gate of the batched
// path: an external request that arrives while the drain runs is refused and counted, not
// accepted into a batch that no longer flushes.
func TestPipeline_ExternalRequestAfterCloseBeganIsCounted(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.block = make(chan struct{})
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour},
	}, target)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/first")
	closed := make(chan error, 1)
	go func() { closed <- h.pipeline.Close(context.Background()) }()
	require.Eventually(t, func() bool { return len(target.recorded()) == 1 },
		5*time.Second, time.Millisecond, "the last flush of the drain is in its call")

	require.NoError(t, h.pipeline.PropagateExternal(context.Background(), "urls", []string{"https://example.com/late"}))
	close(target.block)

	require.NoError(t, <-closed)
	assert.Len(t, target.recorded(), 1, "the late item never reaches the provider")
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "shut_down")))
}

// TestPipeline_CloseIsBoundedByItsDeadline pins that a call the provider has not answered when
// the deadline passes is reported, not waited for.
func TestPipeline_CloseIsBoundedByItsDeadline(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.block = make(chan struct{})
	h := newHarness(t, cdn.PipelineConfig{Async: true, Purge: true}, target)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	target.waitForCalls(t, 1)

	ctx, cancel := contextWithTimeout(t, 50*time.Millisecond)
	defer cancel()
	err := h.pipeline.Close(ctx)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	close(target.block)
}

func TestPipeline_CloseWaitsForACallInFlight(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	h := newHarness(t, cdn.PipelineConfig{Purge: true}, target)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	target.waitForCalls(t, 1)

	ctx, cancel := contextWithTimeout(t, 5*time.Second)
	defer cancel()
	require.NoError(t, h.pipeline.Close(ctx))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "ok")))
}

// TestPipeline_CloseGivesQueuedItemsOneLastAttempt pins the last pass over the retry queue: one
// attempt per item, then the item is dropped and counted, and Close may be called again.
func TestPipeline_CloseGivesQueuedItemsOneLastAttempt(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.setFail(failAll)
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Retry: &cdn.RetryQueueConfig{BaseDelay: time.Hour},
	}, target)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	assert.Equal(t, 1, h.pipeline.Status().DLQDepth)

	ctx, cancel := contextWithTimeout(t, 5*time.Second)
	defer cancel()
	require.NoError(t, h.pipeline.Close(ctx))
	require.NoError(t, h.pipeline.Close(ctx))

	assert.Len(t, target.recorded(), 2, "the first call and one last attempt")
	assert.Equal(t, 1.0, counterValue(t, h.metrics.DLQDropped.WithLabelValues("urls")))
	assert.Equal(t, 0.0, gaugeValue(t, h.metrics.DLQDepth))
	assert.Equal(t, 0, h.pipeline.Status().DLQDepth)
}

func TestPipeline_CloseFlushesTheQueuedItemsWithThePendingBatch(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.setFail(failAll)
	h := newHarness(t, cdn.PipelineConfig{
		Ban: true, Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: 20 * time.Millisecond},
		Retry: &cdn.RetryQueueConfig{BaseDelay: time.Hour},
	}, target)
	h.pipeline.PropagateForBan(context.Background(), api.BanExpr{SurrogateKey: "queued"})
	target.waitForCalls(t, 1)
	require.Eventually(t, func() bool { return h.pipeline.Status().DLQDepth == 1 }, 5*time.Second, 10*time.Millisecond)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/pending")

	require.NoError(t, h.pipeline.Close(context.Background()))

	// The drain sends the pending batch, then gives the queue one last attempt: the queued
	// item is attempted again, and the pending one joins the queue when its batch fails.
	assert.Equal(t, []string{"queued", "queued"}, target.recordedValues(kindTags))
	assert.Equal(t, []string{"https://example.com/pending", "https://example.com/pending"}, target.recordedValues(kindURLs))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.DLQDropped.WithLabelValues("tags")))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.DLQDropped.WithLabelValues("urls")))
}

// TestPipeline_EventAfterCloseIsCountedNotForwarded pins the admission gate: once the drain
// started, an event is refused and counted instead of reaching the provider or the queue.
func TestPipeline_EventAfterCloseIsCountedNotForwarded(t *testing.T) {
	t.Parallel()
	for _, batched := range []bool{false, true} {
		cfg := cdn.PipelineConfig{Purge: true, Retry: &cdn.RetryQueueConfig{}}
		if batched {
			cfg.Batch = cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour}
		}
		h := newHarness(t, cfg, newFakeTarget())
		require.NoError(t, h.pipeline.Close(context.Background()))

		h.pipeline.PropagateForPurge(context.Background(), "https://example.com/late")

		assert.Empty(t, h.target.recorded())
		assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "shut_down")))
		assert.Equal(t, 0, h.pipeline.Status().DLQDepth)
	}
}

func TestPipeline_CircuitBreakerRejectsCallsAndQueuesTheItems(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.setFail(failAll)
	h := newHarness(t, cdn.PipelineConfig{
		Async: false, Purge: true,
		Retry:   &cdn.RetryQueueConfig{BaseDelay: time.Hour},
		Circuit: &cdn.CircuitConfig{FailureThreshold: 1, OpenTimeout: time.Hour},
	}, target)

	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/b")

	assert.Len(t, target.recorded(), 1, "the second call is refused while the circuit is open")
	assert.Equal(t, 1.0, counterValue(t, h.metrics.CircuitRejected))
	assert.Equal(t, "open", h.pipeline.Status().CircuitState)
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "client_error")))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "circuit_open")))
	assert.Equal(t, 2, h.pipeline.Status().DLQDepth)
}

func TestPipeline_BatchedFlushesCoalesceAndDedup(t *testing.T) {
	t.Parallel()
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour},
	}, newFakeTarget())
	for _, url := range []string{"a", "b", "a", "c", "b"} {
		h.pipeline.PropagateForPurge(context.Background(), url)
	}

	require.NoError(t, h.pipeline.Close(context.Background()))

	// The fake takes two URLs per call, so the batch leaves in two calls.
	assert.ElementsMatch(t, []string{"a", "b", "c"}, h.target.recordedValues(kindURLs))
	assert.Equal(t, 3.0, counterValue(t, h.metrics.BatchFlushed.WithLabelValues("urls")))
	assert.Equal(t, 2.0, counterValue(t, h.metrics.BatchDeduped.WithLabelValues("urls")))
	assert.True(t, h.pipeline.Status().BatchEnabled)
}

// TestPipeline_BatchRefusesItemsPastItsBound pins the size bound of a batch: a provider that
// answers slower than invalidations arrive cannot make what piles up behind it unbounded.
func TestPipeline_BatchRefusesItemsPastItsBound(t *testing.T) {
	t.Parallel()
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour, MaxPending: 2},
	}, newFakeTarget())
	for _, url := range []string{"a", "b", "c"} {
		h.pipeline.PropagateForPurge(context.Background(), url)
	}

	require.NoError(t, h.pipeline.Close(context.Background()))

	assert.ElementsMatch(t, []string{"a", "b"}, h.target.recordedValues(kindURLs))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "batch_full")))
}

func TestPipeline_BatchedFlushIsLabelledByTheKindOfCall(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.plan = func(cdn.Event) cdn.Plan {
		return cdn.Many([]cdn.Item{{Kind: kindURLs, Value: "u"}, {Kind: kindTags, Value: "t"}}, cdn.Skip{})
	}
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour},
	}, target)

	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	require.NoError(t, h.pipeline.Close(context.Background()))

	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "ok")))
	assert.Equal(t, 1.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("ban", "ok")))
}

func TestPipeline_ExternalRequestUsesTheKindOfTheAPI(t *testing.T) {
	t.Parallel()
	h := newHarness(t, cdn.PipelineConfig{Purge: true, Writes: true}, newFakeTarget())

	require.NoError(t, h.pipeline.PropagateExternal(context.Background(), "tags", []string{"t1", "t2"}))
	require.NoError(t, h.pipeline.PropagateExternal(context.Background(), "urls", []string{"u1", "u2", "u3", "u4", "u5"}))

	calls := h.target.recorded()
	require.Len(t, calls, 4, "one call for the tags, then one per chunk of two URLs")
	assert.Equal(t, []string{"t1", "t2"}, calls[0].items)
	assert.Equal(t, []int{2, 2, 1}, []int{len(calls[1].items), len(calls[2].items), len(calls[3].items)})
}

func TestPipeline_ExternalRequestForAKindTheProviderLacks(t *testing.T) {
	t.Parallel()
	h := newHarness(t, allForwarded(true), newFakeTarget())

	err := h.pipeline.PropagateExternal(context.Background(), "prefixes", []string{"p"})

	require.ErrorIs(t, err, cdn.ErrUnsupportedKind)
	assert.Empty(t, h.target.recorded())
}

func TestPipeline_ExternalRequestCountsUnsupportedKindsOnce(t *testing.T) {
	t.Parallel()
	h := newHarness(t, allForwarded(true), newFakeTarget())

	for range 2 {
		_ = h.pipeline.PropagateExternal(context.Background(), "prefixes", []string{"p"})
	}

	assert.Equal(t, 2.0, counterValue(t, h.metrics.PurgeSkipped.WithLabelValues("unsupported_kind")))
}

func TestPipeline_ExternalRequestWithoutTarget(t *testing.T) {
	t.Parallel()
	metrics, err := newFakeMetrics()
	require.NoError(t, err)
	pipeline := cdn.NewPipeline(nil, allForwarded(true), metrics, &recordingLogger{}, context.Background())

	err = pipeline.PropagateExternal(context.Background(), "urls", []string{"u"})

	require.Error(t, err)
}

// TestPipeline_FailedBatchIsCounted pins that a batched call the provider refuses is counted
// as a batch error: the flush of a batch reports it to the batcher.
func TestPipeline_FailedBatchIsCounted(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.setFail(failAll)
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: 20 * time.Millisecond},
	}, target)

	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")

	require.Eventually(t, func() bool {
		return counterValue(t, h.metrics.BatchFlushErr.WithLabelValues("urls", "client_error")) == 1
	}, 5*time.Second, 5*time.Millisecond)
}

// TestPipeline_BatchedRetriesStayBounded is the regression test for the retry that never
// ended: with batching on, an item the provider kept refusing was handed back to a batch
// after each retry and returned to the queue with its attempts forgotten, so it was retried
// and counted against the circuit breaker until the process stopped. Observed on a live
// Fastly service holding a wrong token. Past MaxRetries the item must be dropped.
func TestPipeline_BatchedRetriesStayBounded(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.setFail(failAll)
	const maxRetries = 2
	h := newHarness(t, cdn.PipelineConfig{
		Purge: true,
		Batch: cdn.BatchConfig{MaxBatchSize: 10, MaxWait: 20 * time.Millisecond},
		Retry: &cdn.RetryQueueConfig{MaxRetries: maxRetries, BaseDelay: 10 * time.Millisecond, MaxDelay: 10 * time.Millisecond},
	}, target)

	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")

	require.Eventually(t, func() bool {
		return counterValue(t, h.metrics.DLQExpired.WithLabelValues("urls")) == 1
	}, 5*time.Second, 5*time.Millisecond)
	callsAtExpiry := len(target.recorded())
	assert.Equal(t, 1+maxRetries, callsAtExpiry, "one flush and one call per retry")
	assert.Never(t, func() bool { return len(target.recorded()) != callsAtExpiry },
		300*time.Millisecond, 10*time.Millisecond, "nothing is sent once the item is dropped")
	assert.Equal(t, float64(maxRetries), counterValue(t, h.metrics.DLQRetried.WithLabelValues("urls")))
	assert.Equal(t, 0, h.pipeline.Status().DLQDepth)
}

// TestPipeline_RetriesWaitForAnOpenCircuit pins that a retry the circuit breaker refuses is not
// an attempt: nothing is sent and nothing is counted while the breaker is open, and the item
// is still there when the breaker lets a call through again. Otherwise an item queued during
// an outage spent its attempts on refusals and was dropped before the provider could answer.
func TestPipeline_RetriesWaitForAnOpenCircuit(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	target := newFakeTarget()
	target.setFail(func([]string) ([]string, error) {
		if calls.Add(1) == 1 {
			return nil, errRejected
		}
		return nil, nil
	})
	h := newHarness(t, cdn.PipelineConfig{
		Async: false, Purge: true,
		Retry:   &cdn.RetryQueueConfig{MaxRetries: 1, BaseDelay: 5 * time.Millisecond, MaxDelay: 5 * time.Millisecond},
		Circuit: &cdn.CircuitConfig{FailureThreshold: 1, OpenTimeout: 40 * time.Millisecond},
	}, target)

	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	require.Equal(t, "open", h.pipeline.Status().CircuitState)
	require.Len(t, target.recorded(), 1)

	require.Eventually(t, func() bool { return len(target.recorded()) == 2 },
		5*time.Second, 5*time.Millisecond, "the retry is sent once the breaker lets a call through")

	assert.Equal(t, 1.0, counterValue(t, h.metrics.DLQRetried.WithLabelValues("urls")))
	assert.Equal(t, 0.0, counterValue(t, h.metrics.DLQExpired.WithLabelValues("urls")))
	assert.Equal(t, 0.0, counterValue(t, h.metrics.CircuitRejected), "a retry never asks an open breaker")
	// The DLQ item is dequeued when the retry COMPLETES, which races the
	// recorded()==2 observation above (that only means the call was sent) —
	// poll instead of asserting instantly, or the test flakes under load.
	require.Eventually(t, func() bool { return h.pipeline.Status().DLQDepth == 0 },
		5*time.Second, 5*time.Millisecond, "the retried item leaves the DLQ once it succeeds")
	assert.Equal(t, "closed", h.pipeline.Status().CircuitState)
}

// TestPipeline_CallCutByTheDrainDeadlineIsNotAFailure pins what a call still running when the
// drain deadline passes becomes: a call bouine gave up on, not a provider failure.
func TestPipeline_CallCutByTheDrainDeadlineIsNotAFailure(t *testing.T) {
	t.Parallel()
	target := newFakeTarget()
	target.block = make(chan struct{})
	h := newHarness(t, cdn.PipelineConfig{Async: true, Purge: true}, target)
	h.pipeline.PropagateForPurge(context.Background(), "https://example.com/a")
	target.waitForCalls(t, 1)

	ctx, cancel := contextWithTimeout(t, 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, h.pipeline.Close(ctx), context.DeadlineExceeded)

	require.Eventually(t, func() bool {
		return counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "shut_down")) == 1
	}, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, 0.0, counterValue(t, h.metrics.PurgeTotal.WithLabelValues("purge", "network_error")))
	assert.Empty(t, h.logger.warnings())
}

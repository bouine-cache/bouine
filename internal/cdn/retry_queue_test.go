package cdn_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cdn"
)

func TestRetryQueue_EnqueueAndRetry(t *testing.T) {
	t.Parallel()
	var retried atomic.Int64
	retryFn := func(ctx context.Context, kind cdn.Kind, value string) error {
		retried.Add(1)
		return nil
	}
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 100,
		MaxRetries:   3,
		BaseDelay:    50 * time.Millisecond,
		MaxDelay:     1 * time.Second,
	}, retryFn, cdn.RetryQueueMetrics{})
	defer rq.Close(context.Background())

	rq.Enqueue(kindURLs, "https://example.com/a")
	require.Equal(t, 1, rq.Len())

	require.Eventually(t, func() bool { return retried.Load() >= 1 && rq.Len() == 0 },
		5*time.Second, time.Millisecond, "the item is retried and leaves the queue once delivered")
}

func TestRetryQueue_DedupOnEnqueue(t *testing.T) {
	t.Parallel()
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 100,
		MaxRetries:   3,
		BaseDelay:    10 * time.Second,
	}, func(ctx context.Context, kind cdn.Kind, value string) error { return nil }, cdn.RetryQueueMetrics{})
	defer rq.Close(context.Background())

	rq.Enqueue(kindURLs, "https://example.com/a")
	rq.Enqueue(kindURLs, "https://example.com/a")
	rq.Enqueue(kindURLs, "https://example.com/a")

	require.Equal(t, 1, rq.Len(), "duplicates should not increase queue depth")
}

func TestRetryQueue_DropWhenFull(t *testing.T) {
	t.Parallel()
	var drops atomic.Int64
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 2,
		MaxRetries:   3,
		BaseDelay:    10 * time.Second,
	}, func(ctx context.Context, kind cdn.Kind, value string) error { return nil }, cdn.RetryQueueMetrics{
		OnDrop: func(kind cdn.Kind) { drops.Add(1) },
	})
	defer rq.Close(context.Background())

	rq.Enqueue(kindURLs, "https://example.com/a")
	rq.Enqueue(kindURLs, "https://example.com/b")
	rq.Enqueue(kindURLs, "https://example.com/c")

	require.Equal(t, 2, rq.Len())
	require.Equal(t, int64(1), drops.Load())
}

// TestRetryQueue_DropAfterClose pins that items enqueued after Close
// are dropped and counted, not parked as depth the dead worker would
// never drain. In-flight async propagations can fail during shutdown
// after the propagator already closed the queue.
func TestRetryQueue_DropAfterClose(t *testing.T) {
	t.Parallel()
	var drops atomic.Int64
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 100,
		MaxRetries:   3,
		BaseDelay:    10 * time.Second,
	}, func(ctx context.Context, kind cdn.Kind, value string) error { return nil }, cdn.RetryQueueMetrics{
		OnDrop: func(kind cdn.Kind) { drops.Add(1) },
	})
	rq.Close(context.Background())

	rq.Enqueue(kindURLs, "https://example.com/late")

	require.Equal(t, 0, rq.Len(), "a late item must not park as pending depth")
	require.Equal(t, int64(1), drops.Load(), "the late item must be counted as dropped")
}

func TestRetryQueue_ExpireAfterMaxRetries(t *testing.T) {
	t.Parallel()
	var expired atomic.Int64
	var retries atomic.Int64
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 100,
		MaxRetries:   2,
		BaseDelay:    50 * time.Millisecond,
		MaxDelay:     200 * time.Millisecond,
	}, func(ctx context.Context, kind cdn.Kind, value string) error {
		retries.Add(1)
		return errors.New("still failing")
	}, cdn.RetryQueueMetrics{
		OnExpire: func(kind cdn.Kind) { expired.Add(1) },
	})
	defer rq.Close(context.Background())

	rq.Enqueue(kindURLs, "https://example.com/a")

	require.Eventually(t, func() bool { return expired.Load() == 1 },
		5*time.Second, time.Millisecond, "the item expires after its retries")
	require.GreaterOrEqual(t, int(retries.Load()), 1)
}

func TestRetryQueue_OnEnqueueMetric(t *testing.T) {
	t.Parallel()
	var enqueues atomic.Int64
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 100,
		MaxRetries:   3,
		BaseDelay:    10 * time.Second,
	}, func(ctx context.Context, kind cdn.Kind, value string) error { return nil }, cdn.RetryQueueMetrics{
		OnEnqueue: func(kind cdn.Kind) { enqueues.Add(1) },
	})
	defer rq.Close(context.Background())

	rq.Enqueue(kindURLs, "https://example.com/a")
	require.Equal(t, int64(1), enqueues.Load())
}

func TestRetryQueue_OnRetryMetric(t *testing.T) {
	t.Parallel()
	var retries atomic.Int64
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 100,
		MaxRetries:   1,
		BaseDelay:    50 * time.Millisecond,
	}, func(ctx context.Context, kind cdn.Kind, value string) error { return nil }, cdn.RetryQueueMetrics{
		OnRetry: func(kind cdn.Kind) { retries.Add(1) },
	})
	defer rq.Close(context.Background())

	rq.Enqueue(kindURLs, "https://example.com/a")

	require.Eventually(t, func() bool { return retries.Load() >= 1 },
		5*time.Second, time.Millisecond, "the retry is attempted")
}

func TestRetryQueue_CloseStopsGoroutine(t *testing.T) {
	t.Parallel()
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 100,
		MaxRetries:   3,
		BaseDelay:    10 * time.Second,
	}, func(ctx context.Context, kind cdn.Kind, value string) error { return nil }, cdn.RetryQueueMetrics{})

	rq.Close(context.Background())
	require.Equal(t, 0, rq.Len())
}

func TestRetryQueue_ConcurrentEnqueue(t *testing.T) {
	t.Parallel()
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 1000,
		MaxRetries:   3,
		BaseDelay:    10 * time.Second,
	}, func(ctx context.Context, kind cdn.Kind, value string) error { return nil }, cdn.RetryQueueMetrics{})
	defer rq.Close(context.Background())

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			rq.Enqueue(kindURLs, "https://example.com/"+strconv.Itoa(n))
		}(i)
	}
	wg.Wait()

	require.Equal(t, 100, rq.Len())
}

func TestRetryQueue_Defaults(t *testing.T) {
	t.Parallel()
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{}, func(ctx context.Context, kind cdn.Kind, value string) error { return nil }, cdn.RetryQueueMetrics{})
	defer rq.Close(context.Background())

	rq.Enqueue(kindURLs, "https://example.com/a")
	require.Equal(t, 1, rq.Len())
}

func TestRetryQueue_RetryFailureStaysInQueue(t *testing.T) {
	t.Parallel()
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 100,
		MaxRetries:   3,
		BaseDelay:    50 * time.Millisecond,
		MaxDelay:     200 * time.Millisecond,
	}, func(ctx context.Context, kind cdn.Kind, value string) error {
		return errors.New("still failing")
	}, cdn.RetryQueueMetrics{})
	defer rq.Close(context.Background())

	rq.Enqueue(kindURLs, "https://example.com/a")

	require.Never(t, func() bool { return rq.Len() == 0 },
		200*time.Millisecond, time.Millisecond, "a failed attempt keeps the item in the queue")
}

// TestRetryQueue_CloseAttemptsEachQueuedItemOnce pins the last pass of a shutdown: an item
// still waiting for its backoff gets exactly one attempt, and one that fails again is
// counted as dropped instead of staying in the queue.
func TestRetryQueue_CloseAttemptsEachQueuedItemOnce(t *testing.T) {
	t.Parallel()
	var attempts atomic.Int32
	var drops atomic.Int32
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{
		MaxQueueSize: 100,
		BaseDelay:    time.Hour, // the background worker never retries within the test
	}, func(context.Context, cdn.Kind, string) error {
		attempts.Add(1)
		return errors.New("still failing")
	}, cdn.RetryQueueMetrics{OnDrop: func(cdn.Kind) { drops.Add(1) }})
	for _, value := range []string{"a", "b", "c"} {
		rq.Enqueue(kindURLs, value)
	}

	rq.Close(context.Background())

	assert.Equal(t, int32(3), attempts.Load())
	assert.Equal(t, int32(3), drops.Load())
	assert.Equal(t, 0, rq.Len())
}

// TestRetryQueue_CloseUsesALiveContext pins that the last pass runs with the context given to
// Close even when the context the queue was built from is cancelled.
func TestRetryQueue_CloseUsesALiveContext(t *testing.T) {
	t.Parallel()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	var delivered atomic.Int32
	rq := cdn.NewRetryQueue(cancelled, cdn.RetryQueueConfig{BaseDelay: time.Hour},
		func(ctx context.Context, _ cdn.Kind, _ string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			delivered.Add(1)
			return nil
		}, cdn.RetryQueueMetrics{})
	rq.Enqueue(kindURLs, "a")

	rq.Close(context.Background())

	assert.Equal(t, int32(1), delivered.Load())
}

func TestRetryQueue_CloseDropsWhatTheDeadlineDoesNotReach(t *testing.T) {
	t.Parallel()
	var attempts, drops atomic.Int32
	rq := cdn.NewRetryQueue(context.Background(), cdn.RetryQueueConfig{BaseDelay: time.Hour},
		func(ctx context.Context, _ cdn.Kind, value string) error {
			attempts.Add(1)
			if value == "slow" {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}, cdn.RetryQueueMetrics{OnDrop: func(cdn.Kind) { drops.Add(1) }})
	rq.Enqueue(kindURLs, "slow")
	rq.Enqueue(kindURLs, "never-reached")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	rq.Close(ctx)

	assert.Equal(t, int32(1), attempts.Load())
	assert.Equal(t, int32(2), drops.Load())
	assert.Equal(t, 0, rq.Len())
}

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

const (
	kindURLs cdn.Kind = iota
	kindTags
)

// recordingFlush records every chunk it receives, the deadline of the context of the last
// call, and signals each call. err fails every item.
type recordingFlush struct {
	mu       sync.Mutex
	chunks   [][]string
	deadline time.Time
	err      error
	calls    chan struct{}
}

func newRecordingFlush() *recordingFlush {
	return &recordingFlush{calls: make(chan struct{}, 64)}
}

func (r *recordingFlush) flush(ctx context.Context, items []string) ([]string, error) {
	r.mu.Lock()
	r.chunks = append(r.chunks, append([]string(nil), items...))
	r.deadline, _ = ctx.Deadline()
	r.mu.Unlock()
	r.calls <- struct{}{}
	if r.err != nil {
		return items, r.err
	}
	return nil, nil
}

// waitForCalls blocks until the flush has signalled n calls or five seconds pass.
func (r *recordingFlush) waitForFlush(t *testing.T) {
	t.Helper()
	select {
	case <-r.calls:
	case <-time.After(5 * time.Second):
		t.Fatal("the flush was not called")
	}
}

func (r *recordingFlush) chunkSizes() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	sizes := make([]int, len(r.chunks))
	for i, chunk := range r.chunks {
		sizes[i] = len(chunk)
	}
	return sizes
}

func (r *recordingFlush) lastDeadline() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deadline
}

func newTestBatcher(parent context.Context, rf *recordingFlush, cfg cdn.BatchConfig) *cdn.Batcher {
	specs := []cdn.BatchKindSpec{{Kind: kindURLs, Flush: rf.flush}}
	return cdn.NewBatcher(parent, cfg, specs, cdn.BatchMetrics{})
}

func TestBatcher_Dedup(t *testing.T) {
	t.Parallel()
	var deduped atomic.Int32
	rf := newRecordingFlush()
	b := cdn.NewBatcher(context.Background(), cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour},
		[]cdn.BatchKindSpec{{Kind: kindURLs, Flush: rf.flush}},
		cdn.BatchMetrics{OnDedup: func(cdn.Kind) { deduped.Add(1) }})
	for _, value := range []string{"a", "b", "a", "c", "b"} {
		b.Add(kindURLs, value)
	}

	b.Close(context.Background())

	require.Len(t, rf.chunks, 1)
	assert.ElementsMatch(t, []string{"a", "b", "c"}, rf.chunks[0])
	assert.Equal(t, int32(2), deduped.Load())
}

func TestBatcher_FlushOnFull(t *testing.T) {
	t.Parallel()
	rf := newRecordingFlush()
	b := newTestBatcher(context.Background(), rf, cdn.BatchConfig{MaxBatchSize: 3, MaxWait: time.Hour})
	for _, value := range []string{"a", "b", "c"} {
		b.Add(kindURLs, value)
	}
	rf.waitForFlush(t)
	for _, value := range []string{"d", "e", "f"} {
		b.Add(kindURLs, value)
	}

	rf.waitForFlush(t)
	b.Close(context.Background())
	assert.Equal(t, []int{3, 3}, rf.chunkSizes())
}

func TestBatcher_FlushOnTimer(t *testing.T) {
	t.Parallel()
	rf := newRecordingFlush()
	b := newTestBatcher(context.Background(), rf, cdn.BatchConfig{MaxBatchSize: 100, MaxWait: 20 * time.Millisecond})
	b.Add(kindURLs, "a")
	b.Add(kindURLs, "b")

	rf.waitForFlush(t)
	b.Close(context.Background())
	require.Len(t, rf.chunks, 1)
	assert.ElementsMatch(t, []string{"a", "b"}, rf.chunks[0])
}

func TestBatcher_FlushesAgainAfterAFullBatch(t *testing.T) {
	t.Parallel()
	rf := newRecordingFlush()
	b := newTestBatcher(context.Background(), rf, cdn.BatchConfig{MaxBatchSize: 2, MaxWait: 20 * time.Millisecond})
	b.Add(kindURLs, "a")
	b.Add(kindURLs, "b")
	rf.waitForFlush(t)
	b.Add(kindURLs, "c")
	b.Add(kindURLs, "d")

	rf.waitForFlush(t)
	b.Close(context.Background())
	assert.Equal(t, []int{2, 2}, rf.chunkSizes())
}

func TestBatcher_KindIsolation(t *testing.T) {
	t.Parallel()
	urls := newRecordingFlush()
	tags := newRecordingFlush()
	b := cdn.NewBatcher(context.Background(), cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour},
		[]cdn.BatchKindSpec{
			{Kind: kindURLs, Flush: urls.flush},
			{Kind: kindTags, Flush: tags.flush},
		}, cdn.BatchMetrics{})
	b.Add(kindURLs, "https://example.com/a")
	b.Add(kindTags, "product-123")

	b.Close(context.Background())

	assert.Equal(t, [][]string{{"https://example.com/a"}}, urls.chunks)
	assert.Equal(t, [][]string{{"product-123"}}, tags.chunks)
}

func TestBatcher_ChunkingHonoursThePerCallLimit(t *testing.T) {
	t.Parallel()
	rf := newRecordingFlush()
	b := cdn.NewBatcher(context.Background(), cdn.BatchConfig{MaxBatchSize: 10, MaxWait: time.Hour},
		[]cdn.BatchKindSpec{{Kind: kindURLs, MaxPerCall: 3, Flush: rf.flush}}, cdn.BatchMetrics{})
	for i := range 7 {
		b.Add(kindURLs, strconv.Itoa(i))
	}

	b.Close(context.Background())

	assert.Equal(t, []int{3, 3, 1}, rf.chunkSizes())
}

func TestBatcher_ChunkIsTheBatchSizeWhenTheLimitIsLarger(t *testing.T) {
	t.Parallel()
	rf := newRecordingFlush()
	b := cdn.NewBatcher(context.Background(), cdn.BatchConfig{MaxBatchSize: 4, MaxWait: time.Hour},
		[]cdn.BatchKindSpec{{Kind: kindURLs, MaxPerCall: 100, Flush: rf.flush}}, cdn.BatchMetrics{})
	for i := range 5 {
		b.Add(kindURLs, strconv.Itoa(i))
	}

	b.Close(context.Background())

	assert.Equal(t, []int{4, 1}, rf.chunkSizes())
}

func TestBatcher_KindWithoutFlushFunctionIsDropped(t *testing.T) {
	t.Parallel()
	b := cdn.NewBatcher(context.Background(), cdn.BatchConfig{MaxBatchSize: 4, MaxWait: time.Hour},
		[]cdn.BatchKindSpec{{Kind: kindURLs}}, cdn.BatchMetrics{})

	b.Add(kindURLs, "a")
	b.Add(kindTags, "b")

	b.Close(context.Background())
}

func TestBatcher_ReportsFlushErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	rf := &recordingFlush{err: boom, calls: make(chan struct{}, 1)}
	var reported atomic.Int32
	b := cdn.NewBatcher(context.Background(), cdn.BatchConfig{MaxBatchSize: 4, MaxWait: time.Hour},
		[]cdn.BatchKindSpec{{Kind: kindURLs, Flush: rf.flush}},
		cdn.BatchMetrics{OnFlushErr: func(_ cdn.Kind, err error) {
			require.ErrorIs(t, err, boom)
			reported.Add(1)
		}})
	b.Add(kindURLs, "a")

	b.Close(context.Background())

	assert.Equal(t, int32(1), reported.Load())
}

func TestBatcher_ReportsFlushSizes(t *testing.T) {
	t.Parallel()
	var flushed atomic.Int32
	rf := newRecordingFlush()
	b := cdn.NewBatcher(context.Background(), cdn.BatchConfig{MaxBatchSize: 4, MaxWait: time.Hour},
		[]cdn.BatchKindSpec{{Kind: kindURLs, Flush: rf.flush}},
		cdn.BatchMetrics{OnFlush: func(_ cdn.Kind, count int) { flushed.Add(int32(count)) }})
	b.Add(kindURLs, "a")
	b.Add(kindURLs, "b")

	b.Close(context.Background())

	assert.Equal(t, int32(2), flushed.Load())
}

// TestBatcher_CloseFlushesWithTheCloseContext is the regression test for the shutdown that
// lost its pending batch: the final flush runs with the context given to Close, which is live
// even when the context the Batcher was built with was cancelled.
func TestBatcher_CloseFlushesWithTheCloseContext(t *testing.T) {
	t.Parallel()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	rf := newRecordingFlush()
	b := newTestBatcher(cancelled, rf, cdn.BatchConfig{MaxBatchSize: 100, MaxWait: time.Hour})
	b.Add(kindURLs, "a")
	b.Add(kindURLs, "b")

	drainCtx, drainCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer drainCancel()
	b.Close(drainCtx)

	require.Len(t, rf.chunks, 1)
	assert.ElementsMatch(t, []string{"a", "b"}, rf.chunks[0])
	deadline, _ := drainCtx.Deadline()
	assert.WithinDuration(t, deadline, rf.lastDeadline(), time.Second)
}

func TestBatcher_FlushKeepsRunningWhenTheParentIsCancelled(t *testing.T) {
	t.Parallel()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	rf := newRecordingFlush()
	b := newTestBatcher(cancelled, rf, cdn.BatchConfig{MaxBatchSize: 1, MaxWait: time.Hour})
	b.Add(kindURLs, "a")

	rf.waitForFlush(t)
	b.Close(context.Background())
	assert.Equal(t, [][]string{{"a"}}, rf.chunks)
}

func TestBatcher_ConcurrentAdd(t *testing.T) {
	t.Parallel()
	rf := newRecordingFlush()
	b := newTestBatcher(context.Background(), rf, cdn.BatchConfig{MaxBatchSize: 50, MaxWait: time.Hour})
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.Add(kindURLs, strconv.Itoa(i))
		}()
	}
	wg.Wait()

	b.Close(context.Background())
	assert.Equal(t, []int{50}, rf.chunkSizes())
}

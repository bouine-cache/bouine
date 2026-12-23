package cdn

import (
	"context"
	"sync"
	"time"
)

// BatchConfig configures the coalescing of invalidation items into batched API calls.
//
// Unstable.
type BatchConfig struct {
	// MaxBatchSize is the largest number of items a bucket accumulates before it flushes. A
	// call never receives more items than the per-call limit of its kind allows. 0 selects
	// passthrough: the pipeline sends every item as it comes and builds no Batcher.
	MaxBatchSize int
	// MaxWait is the time between two flushes of a bucket that did not fill, so an item
	// waits less when it arrives just before the next flush and longer while a flush is in
	// progress. Default 500ms when 0.
	MaxWait time.Duration
	// MaxPending is the largest number of items a bucket holds. An item past it is refused,
	// so a provider that answers slowly bounds what piles up behind it; an item already
	// pending is kept whatever the size. Default 10000 when 0.
	MaxPending int
}

// Defaults of a batch configuration.
const (
	defaultBatchMaxWait    = 500 * time.Millisecond
	defaultBatchMaxPending = 10000
)

// Kind indexes the batch classes of a pipeline's target: it selects the entry of the table
// Target.Kinds() returns.
//
// Unstable.
type Kind uint8

// FlushFn hands a chunk of items of one kind to a provider. It returns the items that were
// not delivered and the error that explains why; a nil error means every item was delivered.
type FlushFn func(ctx context.Context, items []string) (failed []string, err error)

// BatchKindSpec binds a kind to its flush function and the largest number of items the
// provider's API accepts in one call. 0 means the provider splits the calls itself.
//
// Unstable.
type BatchKindSpec struct {
	Flush      FlushFn
	MaxPerCall int
	Kind       Kind
}

// BatchMetrics holds the optional observability callbacks of a Batcher; all may be nil.
type BatchMetrics struct {
	// OnFlush reports the size of every chunk handed to a flush function.
	OnFlush func(kind Kind, count int)
	// OnDedup reports an item dropped because an identical item was already pending.
	OnDedup func(kind Kind)
	// OnFlushErr reports an error returned by a flush function.
	OnFlushErr func(kind Kind, err error)
	// OnRefused reports how many items a closed or full bucket could not take back after a
	// flush failed, so that a caller counts them as lost.
	OnRefused func(kind Kind, count int)
}

// batchBucket collects the pending items of one kind, at most full of them. closed is set
// under mu by Close: from then on an item is refused, so the last flush cannot miss one that
// was accepted.
type batchBucket struct {
	items   map[string]struct{}
	flushCh chan struct{}
	mu      sync.Mutex
	closed  bool
	full    int
}

func newBatchBucket(full int) *batchBucket {
	return &batchBucket{
		items:   make(map[string]struct{}),
		flushCh: make(chan struct{}, 1),
		full:    full,
	}
}

// add stores value and returns the number of pending items afterwards. The value is not
// stored when it was already pending; refused reports that the bucket is closed or full.
func (b *batchBucket) add(value string) (pending int, stored, refused bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return len(b.items), false, true
	}
	if _, exists := b.items[value]; exists {
		return len(b.items), false, false
	}
	if len(b.items) >= b.full {
		return len(b.items), false, true
	}
	b.items[value] = struct{}{}
	return len(b.items), true, false
}

// close refuses the items that come afterwards. What the bucket holds stays, for the last
// flush.
func (b *batchBucket) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
}

// requeue puts values the provider did not take back into the bucket and returns how many it
// could not keep, because the bucket is closed or full.
func (b *batchBucket) requeue(values []string) (refused int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, value := range values {
		if b.closed || len(b.items) >= b.full {
			refused++
			continue
		}
		b.items[value] = struct{}{}
	}
	return refused
}

// empty drops what the bucket holds and returns how many items it held.
func (b *batchBucket) empty() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	left := len(b.items)
	b.items = make(map[string]struct{})
	return left
}

// drain returns the pending items in chunks of at most max and empties the bucket.
func (b *batchBucket) drain(max int) [][]string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.items) == 0 {
		return nil
	}
	if max <= 0 {
		max = len(b.items)
	}
	values := make([]string, 0, len(b.items))
	for value := range b.items {
		values = append(values, value)
	}
	b.items = make(map[string]struct{})
	chunks := make([][]string, 0, (len(values)+max-1)/max)
	for start := 0; start < len(values); start += max {
		end := min(start+max, len(values))
		chunks = append(chunks, values[start:end])
	}
	return chunks
}

// batchKind is one kind of a Batcher: its flush function, its chunk size and its bucket.
type batchKind struct {
	bucket   *batchBucket
	spec     BatchKindSpec
	maxChunk int
}

// Batcher coalesces items of several kinds into batched API calls. Each kind has one bucket
// and one flush goroutine; a bucket flushes when it reaches BatchConfig.MaxBatchSize or when
// BatchConfig.MaxWait elapses since its previous flush, whichever comes first. Items of
// different kinds are never sent in one call.
//
// Unstable.
type Batcher struct {
	// ctx is the context of every flush but the last one, which takes the one Close is given.
	ctx context.Context
	// stop carries the context of the last flush, one value per goroutine.
	stop    chan context.Context
	onFlush func(kind Kind, count int)
	onDedup func(kind Kind)
	// onFlushErr reports an error returned by a flush function.
	onFlushErr func(kind Kind, err error)
	// onRefused counts the items a closed or full bucket could not take back.
	onRefused func(kind Kind, count int)
	kinds     []*batchKind // indexed by Kind; nil for a kind without a flush function
	cfg       BatchConfig
	wg        sync.WaitGroup
	workers   int
}

// NewBatcher starts one flush goroutine for every spec that has a flush function. Flushes run
// with parent, which the owner cancels when it begins to stop, so that a flush already sent
// cannot hold the shutdown past its deadline; the owner then flushes what is left once more
// with the context of the shutdown.
func NewBatcher(parent context.Context, cfg BatchConfig, specs []BatchKindSpec, metrics BatchMetrics) *Batcher {
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = defaultBatchMaxWait
	}
	if cfg.MaxPending <= 0 {
		cfg.MaxPending = defaultBatchMaxPending
	}
	b := &Batcher{
		ctx:        parent,
		stop:       make(chan context.Context, len(specs)),
		onFlush:    metrics.OnFlush,
		onDedup:    metrics.OnDedup,
		onFlushErr: metrics.OnFlushErr,
		onRefused:  metrics.OnRefused,
		cfg:        cfg,
	}
	for _, spec := range specs {
		if spec.Flush == nil {
			continue
		}
		for len(b.kinds) <= int(spec.Kind) {
			b.kinds = append(b.kinds, nil)
		}
		maxChunk := cfg.MaxBatchSize
		if spec.MaxPerCall > 0 && spec.MaxPerCall < maxChunk {
			maxChunk = spec.MaxPerCall
		}
		k := &batchKind{spec: spec, maxChunk: maxChunk, bucket: newBatchBucket(cfg.MaxPending)}
		b.kinds[spec.Kind] = k
		b.workers++
		b.wg.Add(1)
		go b.flushLoop(k) //nolint:contextcheck // the flush goroutines belong to the Batcher and outlive the caller
	}
	return b
}

// Add enqueues an item of a kind and reports false when the Batcher is closed. An item
// already pending for the same kind is kept and reported to OnDedup. A kind whose spec has no
// flush function keeps no bucket: its items are dropped.
func (b *Batcher) Add(kind Kind, value string) bool {
	if int(kind) >= len(b.kinds) || b.kinds[kind] == nil {
		return true
	}
	k := b.kinds[kind]
	pending, stored, refused := k.bucket.add(value)
	if refused {
		return false
	}
	if stored && pending >= b.cfg.MaxBatchSize {
		select {
		case k.bucket.flushCh <- struct{}{}:
		default:
		}
		return true
	}
	if !stored && b.onDedup != nil {
		b.onDedup(kind)
	}
	return true
}

// Close flushes every pending item with ctx and stops the flush goroutines. A flush cut short
// by the end of the pipelines returns its items to the bucket first, and the last flush of the
// same goroutine sends them again, so nothing a batch accepted is lost when there is no queue
// to hold it. The buckets refuse items once the flush goroutines have exited: an item that
// arrives later is counted by the pipeline, not silently kept. Close is called once.
func (b *Batcher) Close(ctx context.Context) {
	for range b.workers {
		b.stop <- ctx
	}
	// Each loop flushes what is left with the context of the drain, so the join is bounded by
	// the same deadline: a flush the transport cannot cut short cannot hold the shutdown past
	// it.
	_ = waitFor(&b.wg, ctx)
	for _, k := range b.kinds {
		if k == nil {
			continue
		}
		k.bucket.close()
		// An item that reached the bucket after the last flush, or one the flush goroutine
		// could not start, is counted: nothing is dropped without a trace.
		if left := k.bucket.empty(); left > 0 && b.onRefused != nil {
			b.onRefused(k.spec.Kind, left)
		}
	}
}

func (b *Batcher) flushLoop(k *batchKind) {
	defer b.wg.Done()

	timer := time.NewTimer(b.cfg.MaxWait)
	defer timer.Stop()
	for {
		select {
		case drainCtx := <-b.stop:
			b.flush(k, drainCtx)
			return
		case <-k.bucket.flushCh:
			b.flush(k, b.ctx)
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(b.cfg.MaxWait)
		case <-timer.C:
			b.flush(k, b.ctx)
			timer.Reset(b.cfg.MaxWait)
		}
	}
}

func (b *Batcher) flush(k *batchKind, ctx context.Context) {
	for _, chunk := range k.bucket.drain(k.maxChunk) {
		failed, err := k.spec.Flush(ctx, chunk)
		if b.onFlush != nil {
			b.onFlush(k.spec.Kind, len(chunk))
		}
		if err != nil && b.onFlushErr != nil {
			b.onFlushErr(k.spec.Kind, err)
		}
		// The items a flush did not take go back to the bucket: a flush cut by the drain
		// leaves them for the last flush, and a provider that took none of them is asked
		// again at the next flush instead of losing them.
		if refused := k.bucket.requeue(failed); refused > 0 && b.onRefused != nil {
			b.onRefused(k.spec.Kind, refused)
		}
	}
}

package cluster

import (
	"sync"
	"time"

	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/pkg/api"
)

// broadcastBatchSize is the event count triggering an immediate flush of
// the invalidation batcher (ADR-0044). 256 events × ~50 B ≈ 13 KiB, well
// inside one HTTP request body (the 4 MiB admin cap); gossip cannot carry
// that, so flushBatch splits the encoded events into budget-sized frames at
// flush time instead of shrinking the batch (issue #754).
const broadcastBatchSize = 256

// broadcastBatchFlushInterval bounds how long an event may wait in
// the batcher before a flush is forced, so low-traffic purge latency
// stays within 10 ms.
const broadcastBatchFlushInterval = 10 * time.Millisecond

// broadcastQueueCap bounds the batcher's pending queue. On overflow,
// events bypass the batcher and are sent unbatched immediately —
// delivery is preserved at the cost of the batching win. Sized so a
// fast purge wave stays batched: bypass events each take one gossip
// frame slot (instead of ~20 events per batched frame), which would
// collapse the gossip queue's transient absorption envelope to its
// frame count; 32768 events covers ~50k events per 10 ms flush window
// (~2 MB of queued events worst case, ADR-0044).
const broadcastQueueCap = 32768

// invalidationBatcher buffers purge and refresh events, flushing at
// broadcastBatchSize or every broadcastBatchFlushInterval (ADR-0044): the
// per-event per-peer goroutine + POST fan-out becomes one flush with one
// POST per peer per batch.
type invalidationBatcher struct {
	logger       observability.Logger
	flushPurge   func([]api.PurgeEvent)
	flushRefresh func([]api.RefreshEvent)
	onOverflow   func()
	metrics      *Metrics
	wakeup       chan struct{}
	done         chan struct{}
	refreshQueue []api.RefreshEvent
	purgeQueue   []api.PurgeEvent
	wg           sync.WaitGroup
	refreshMu    sync.Mutex
	purgeMu      sync.Mutex
	// purgeFlushing is true while a synchronous (idle-path) flush is
	// delivering purges; events arriving in that window queue for the next
	// batch instead of each triggering its own synchronous flush.
	// refreshFlushing mirrors it for refresh events.
	purgeFlushing   bool
	refreshFlushing bool
}

// newInvalidationBatcher starts the flush loop goroutine. Close stops
// it and flushes any remaining events.
func newInvalidationBatcher(
	logger observability.Logger,
	metrics *Metrics,
	flushPurge func([]api.PurgeEvent),
	flushRefresh func([]api.RefreshEvent),
	onOverflow func(),
) *invalidationBatcher {
	b := &invalidationBatcher{
		logger:       logger,
		metrics:      metrics,
		flushPurge:   flushPurge,
		flushRefresh: flushRefresh,
		onOverflow:   onOverflow,
		wakeup:       make(chan struct{}, 1),
		done:         make(chan struct{}),
	}
	b.wg.Add(1)
	go b.loop()
	return b
}

// enqueuePurge absorbs a purge event. It returns (batch, true) when the
// caller must flush synchronously — the queue is idle (the common
// single-purge case, preserving the fan-out-before-return latency the
// admin API relies on) or full (overflow). The batch contains evt plus,
// on the idle path, anything the flush loop had not picked up; (nil,
// false) means the batcher keeps the event for coalesced delivery.
func (b *invalidationBatcher) enqueuePurge(evt api.PurgeEvent) ([]api.PurgeEvent, bool) {
	b.purgeMu.Lock()
	if len(b.purgeQueue) >= broadcastQueueCap {
		b.purgeMu.Unlock()
		b.onOverflow()
		return []api.PurgeEvent{evt}, true
	}
	if len(b.purgeQueue) > 0 || b.purgeFlushing {
		b.purgeQueue = append(b.purgeQueue, evt)
		b.purgeMu.Unlock()
		b.signal()
		return nil, false
	}
	// Idle: nothing queued and nothing in flight — hand evt to the caller
	// for synchronous delivery and mark the window so concurrent enqueues
	// queue behind it instead of each flushing.
	b.purgeFlushing = true
	b.purgeMu.Unlock()
	return []api.PurgeEvent{evt}, true
}

// enqueuePurgeAsync absorbs a purge event for coalesced delivery only: it
// never returns the idle-queue synchronous flush, so the caller (the
// data-plane invalidation hook inside a proxied request, RFC 9111 §4.4)
// never blocks its response on per-peer fan-out. Overflow keeps the
// documented fallback contract (unbatched immediate send, delivery
// preserved) by returning (batch, true).
func (b *invalidationBatcher) enqueuePurgeAsync(evt api.PurgeEvent) ([]api.PurgeEvent, bool) {
	b.purgeMu.Lock()
	if len(b.purgeQueue) >= broadcastQueueCap {
		b.purgeMu.Unlock()
		b.onOverflow()
		return []api.PurgeEvent{evt}, true
	}
	b.purgeQueue = append(b.purgeQueue, evt)
	b.purgeMu.Unlock()
	b.signal()
	return nil, false
}

// donePurgeFlush clears the synchronous-flush window; called after the
// caller's synchronous flushPurge returns.
func (b *invalidationBatcher) donePurgeFlush() {
	b.purgeMu.Lock()
	b.purgeFlushing = false
	b.purgeMu.Unlock()
}

// takePurgeBatch drains the entire purge queue; the queue is left empty.
func (b *invalidationBatcher) takePurgeBatch() []api.PurgeEvent {
	b.purgeMu.Lock()
	batch := b.purgeQueue
	b.purgeQueue = nil
	b.purgeMu.Unlock()
	return batch
}

// enqueueRefresh absorbs a refresh event; same contract as enqueuePurge.
func (b *invalidationBatcher) enqueueRefresh(evt api.RefreshEvent) ([]api.RefreshEvent, bool) {
	b.refreshMu.Lock()
	if len(b.refreshQueue) >= broadcastQueueCap {
		b.refreshMu.Unlock()
		b.onOverflow()
		return []api.RefreshEvent{evt}, true
	}
	if len(b.refreshQueue) > 0 || b.refreshFlushing {
		b.refreshQueue = append(b.refreshQueue, evt)
		b.refreshMu.Unlock()
		b.signal()
		return nil, false
	}
	b.refreshFlushing = true
	b.refreshMu.Unlock()
	return []api.RefreshEvent{evt}, true
}

// doneRefreshFlush clears the synchronous-flush window for refresh events.
func (b *invalidationBatcher) doneRefreshFlush() {
	b.refreshMu.Lock()
	b.refreshFlushing = false
	b.refreshMu.Unlock()
}

// takeRefreshBatch drains the entire refresh queue.
func (b *invalidationBatcher) takeRefreshBatch() []api.RefreshEvent {
	b.refreshMu.Lock()
	batch := b.refreshQueue
	b.refreshQueue = nil
	b.refreshMu.Unlock()
	return batch
}

// signal wakes the flush loop; non-blocking — at most one wakeup is
// pending, the loop drains everything on wake.
func (b *invalidationBatcher) signal() {
	select {
	case b.wakeup <- struct{}{}:
	default:
	}
}

// loop flushes queued events on batch-size or interval triggers.
func (b *invalidationBatcher) loop() {
	defer b.wg.Done()
	ticker := time.NewTicker(broadcastBatchFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-b.done:
			b.drainFlush()
			return
		case <-b.wakeup:
			b.flushDue()
		case <-ticker.C:
			b.drainFlush()
		}
	}
}

// flushDue flushes any queue that has reached broadcastBatchSize.
func (b *invalidationBatcher) flushDue() {
	if batch := b.takePurgeBatch(); len(batch) >= broadcastBatchSize {
		b.flushPurge(batch)
	} else if len(batch) > 0 {
		// Under threshold: re-queue; the interval timer will flush.
		b.purgeMu.Lock()
		b.purgeQueue = append(batch, b.purgeQueue...)
		b.purgeMu.Unlock()
	}
	if batch := b.takeRefreshBatch(); len(batch) >= broadcastBatchSize {
		b.flushRefresh(batch)
	} else if len(batch) > 0 {
		b.refreshMu.Lock()
		b.refreshQueue = append(batch, b.refreshQueue...)
		b.refreshMu.Unlock()
	}
}

// drainFlush flushes all remaining events regardless of size (interval
// tick and Close), bounding sub-threshold batch latency to
// broadcastBatchFlushInterval.
func (b *invalidationBatcher) drainFlush() {
	if batch := b.takePurgeBatch(); len(batch) > 0 {
		b.flushPurge(batch)
	}
	if batch := b.takeRefreshBatch(); len(batch) > 0 {
		b.flushRefresh(batch)
	}
}

// close stops the loop and flushes pending events, joining the loop
// goroutine so Close semantics match the engine's supervised shutdown.
func (b *invalidationBatcher) close() {
	close(b.done)
	b.wg.Wait()
}

package cdn

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"time"
)

// RetryQueueConfig configures the retry queue of failed purge items.
//
// Unstable.
type RetryQueueConfig struct {
	// MaxQueueSize is the largest number of items the queue holds; an item arriving when it
	// is full is dropped. Default 1000 when 0.
	MaxQueueSize int
	// MaxRetries is the largest number of retry attempts per item; past it the item is
	// dropped. Default 3 when 0.
	MaxRetries int
	// BaseDelay is the delay before the first retry; it doubles with every failed attempt.
	// Default 1s when 0.
	BaseDelay time.Duration
	// MaxDelay caps the delay before an attempt. Default 30s when 0.
	MaxDelay time.Duration
}

const (
	defaultMaxQueueSize = 1000
	defaultMaxRetries   = 3
	defaultBaseDelay    = 1 * time.Second
	defaultMaxDelay     = 30 * time.Second
)

// queueItem holds a purge item a provider failed to deliver, with its retry state.
type queueItem struct {
	nextRetry time.Time
	value     string
	kind      Kind
	attempts  int
}

// RetryQueue holds the purge items a provider failed to deliver and retries them with
// exponential backoff. It is bounded and deduplicates on enqueue.
//
// Unstable.
type RetryQueue struct {
	items     map[string]*queueItem // keyed by itemKey
	nowFunc   func() time.Time
	retryFn   func(ctx context.Context, kind Kind, value string) error
	onEnqueue func(kind Kind)
	onDrop    func(kind Kind)
	onRetry   func(kind Kind)
	onExpire  func(kind Kind)
	onDepth   func(depth int)
	// ready reports whether an attempt may be sent; nil always allows one.
	ready func() bool
	ctx   context.Context
	stop  chan struct{}
	order []string // the keys of the queued items, in arrival order
	wg    sync.WaitGroup
	mu    sync.Mutex
	cfg   RetryQueueConfig
	// closed is set under mu by Close: the items already queued get their last attempt
	// there, and an item arriving afterwards is dropped, since nothing is left to retry it.
	closed bool
	// draining is set under mu while Close attempts the queued items: the items stay in the
	// queue until the end of the drain, so the failure of an attempt reports its item once.
	draining bool
}

// NewRetryQueue starts the retry worker. A nil error from retryFn delivers the item and
// removes it from the queue; an error keeps it for a later attempt. Attempts run with parent,
// which the owner cancels when it begins to stop, so that an attempt already sent cannot hold
// the shutdown past its deadline. Only Close ends the retries.
func NewRetryQueue(parent context.Context, cfg RetryQueueConfig, retryFn func(ctx context.Context, kind Kind, value string) error, metrics RetryQueueMetrics) *RetryQueue {
	if cfg.MaxQueueSize <= 0 {
		cfg.MaxQueueSize = defaultMaxQueueSize
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = defaultMaxRetries
	}
	if cfg.BaseDelay <= 0 {
		cfg.BaseDelay = defaultBaseDelay
	}
	if cfg.MaxDelay <= 0 {
		cfg.MaxDelay = defaultMaxDelay
	}
	rq := &RetryQueue{
		cfg:       cfg,
		items:     make(map[string]*queueItem),
		nowFunc:   time.Now,
		retryFn:   retryFn,
		onEnqueue: metrics.OnEnqueue,
		onDrop:    metrics.OnDrop,
		onRetry:   metrics.OnRetry,
		onExpire:  metrics.OnExpire,
		onDepth:   metrics.OnDepth,
		ctx:       parent,
		ready:     metrics.Ready,
		stop:      make(chan struct{}),
	}
	rq.wg.Add(1)
	go rq.retryLoop()
	return rq
}

// RetryQueueMetrics holds the optional observability callbacks of a RetryQueue; all may be
// nil.
type RetryQueueMetrics struct {
	OnEnqueue func(kind Kind)
	OnDrop    func(kind Kind)
	OnRetry   func(kind Kind)
	OnExpire  func(kind Kind)
	// OnDepth reports the number of queued items after a change.
	OnDepth func(depth int)
	// Ready reports whether an attempt can be sent now. The attempt of an item that cannot be
	// sent is not counted: the item waits for BaseDelay and is looked at again. A pipeline
	// sets it from its circuit breaker, so that the items of an outage are still there when
	// the provider answers again. nil lets every attempt through.
	Ready func() bool
}

func itemKey(kind Kind, value string) string {
	return strconv.Itoa(int(kind)) + ":" + value
}

// Enqueue adds an item a provider failed to deliver. An item already queued keeps its attempt
// count, which also keeps an attempt of the drain from reporting its own item twice. The item
// is dropped when the queue is full, closed, or draining the items it already holds.
func (rq *RetryQueue) Enqueue(kind Kind, value string) {
	key := itemKey(kind, value)

	rq.mu.Lock()
	if _, ok := rq.items[key]; ok {
		rq.mu.Unlock()
		return
	}
	if rq.closed || rq.draining || len(rq.items) >= rq.cfg.MaxQueueSize {
		rq.mu.Unlock()
		if rq.onDrop != nil {
			rq.onDrop(kind)
		}
		return
	}
	rq.items[key] = &queueItem{kind: kind, value: value, nextRetry: rq.nowFunc().Add(rq.cfg.BaseDelay)}
	rq.order = append(rq.order, key)
	depth := len(rq.items)
	rq.mu.Unlock()

	if rq.onEnqueue != nil {
		rq.onEnqueue(kind)
	}
	if rq.onDepth != nil {
		rq.onDepth(depth)
	}
}

// Len returns the number of queued items.
func (rq *RetryQueue) Len() int {
	rq.mu.Lock()
	defer rq.mu.Unlock()
	return len(rq.items)
}

// Close stops the background worker, then gives every item still queued one last attempt with
// ctx. An item that fails again, and one that the deadline of ctx reaches first, is dropped
// and reported to OnDrop.
func (rq *RetryQueue) Close(ctx context.Context) {
	rq.mu.Lock()
	rq.closed = true
	rq.draining = true
	pending := make([]*queueItem, len(rq.order))
	for i, key := range rq.order {
		pending[i] = rq.items[key]
	}
	rq.mu.Unlock()

	close(rq.stop)
	// An attempt already sent cannot be cut short by the transport, so the join is bounded by
	// the deadline of the drain; the loop reports a failure of that attempt as it would any
	// other.
	_ = waitFor(&rq.wg, ctx)

	for _, item := range pending {
		err := ctx.Err()
		if err == nil {
			err = rq.retryFn(ctx, item.kind, item.value)
		}
		if err == nil {
			rq.mu.Lock()
			rq.remove(item)
			rq.mu.Unlock()
			continue
		}
		if rq.onDrop != nil {
			rq.onDrop(item.kind)
		}
	}
	rq.mu.Lock()
	rq.items = make(map[string]*queueItem)
	rq.order = nil
	rq.draining = false
	rq.mu.Unlock()
	if rq.onDepth != nil {
		rq.onDepth(0)
	}
}

func (rq *RetryQueue) retryLoop() {
	defer rq.wg.Done()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-rq.stop:
			return
		case <-ticker.C:
			rq.processReady()
		}
	}
}

// processReady retries the items whose delay has elapsed and drops those out of attempts.
func (rq *RetryQueue) processReady() {
	ready, expired := rq.takeReady()

	for _, item := range expired {
		if rq.onExpire != nil {
			rq.onExpire(item.kind)
		}
	}
	if len(expired) > 0 && rq.onDepth != nil {
		rq.onDepth(rq.Len())
	}
	for _, item := range ready {
		if rq.onRetry != nil {
			rq.onRetry(item.kind)
		}
		err := rq.retryFn(rq.ctx, item.kind, item.value)
		rq.mu.Lock()
		if err != nil {
			item.nextRetry = rq.nowFunc().Add(rq.delay(item.attempts))
		} else {
			rq.remove(item)
		}
		depth := len(rq.items)
		rq.mu.Unlock()
		if err == nil && rq.onDepth != nil {
			rq.onDepth(depth)
		}
	}
}

// takeReady takes out of the queue the items out of attempts, and counts one attempt for
// every item whose delay has elapsed and that may be sent now. An item that may not keeps its
// attempt and is looked at again after BaseDelay.
func (rq *RetryQueue) takeReady() (ready, expired []*queueItem) {
	rq.mu.Lock()
	defer rq.mu.Unlock()

	now := rq.nowFunc()
	for _, key := range rq.order {
		item := rq.items[key]
		if now.Before(item.nextRetry) {
			continue
		}
		if item.attempts >= rq.cfg.MaxRetries {
			expired = append(expired, item)
			rq.remove(item)
			continue
		}
		if rq.ready != nil && !rq.ready() {
			item.nextRetry = now.Add(rq.cfg.BaseDelay)
			continue
		}
		item.attempts++
		ready = append(ready, item)
	}
	return ready, expired
}

// remove takes an item out of the queue. The caller holds mu.
func (rq *RetryQueue) remove(item *queueItem) {
	key := itemKey(item.kind, item.value)
	delete(rq.items, key)
	if i := slices.Index(rq.order, key); i >= 0 {
		rq.order = slices.Delete(rq.order, i, i+1)
	}
}

// delay returns the wait before the next attempt after attempts failed ones. The caller
// holds mu.
func (rq *RetryQueue) delay(attempts int) time.Duration {
	return min(rq.cfg.BaseDelay*time.Duration(1<<uint(attempts-1)), rq.cfg.MaxDelay)
}

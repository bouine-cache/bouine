package cdn

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/pkg/api"
)

// ErrUnsupportedKind is returned for a kind of the external propagate API a provider cannot
// purge by.
var ErrUnsupportedKind = errors.New("cdn: unsupported kind")

// PipelineConfig is what a pipeline needs to know besides its target.
//
// Unstable.
type PipelineConfig struct {
	// Circuit configures the circuit breaker; nil has none.
	Circuit *CircuitConfig
	// Retry configures the queue of items the provider failed to take; nil leaves failures
	// unreported to the provider.
	Retry *RetryQueueConfig
	// URLScheme replaces the scheme of the URL of a data-plane write when it is "http" or
	// "https"; any other value keeps the scheme bouine received. Only a write has a URL bouine
	// derived itself, so nothing else is rewritten.
	URLScheme string
	// Batch configures the coalescing of items into batched calls. A zero MaxBatchSize sends
	// every item as it comes.
	Batch BatchConfig
	// Async sends an event to the provider from a background goroutine, so the caller is not
	// held by the provider's API. Data-plane writes are always sent that way.
	Async bool
	// Purge, Ban, Refresh and Writes select the operations that are forwarded.
	Purge   bool
	Ban     bool
	Refresh bool
	Writes  bool
}

func (c PipelineConfig) forwards(op Op) bool {
	switch op {
	case OpPurge:
		return c.Purge
	case OpBan:
		return c.Ban
	case OpRefresh, OpRefreshSurrogate:
		return c.Refresh
	case OpWrite:
		return c.Writes
	default:
		return false
	}
}

// maxKinds bounds the batch classes a target may declare.
const maxKinds = 16

// Pipeline forwards bouine invalidations to one CDN provider.
//
// Unstable.
type Pipeline struct {
	target  Target
	metrics *observability.CDNPurgeMetrics
	logger  observability.Logger
	kinds   []KindSpec
	batcher *Batcher
	circuit *CircuitBreaker
	dlq     *RetryQueue
	ctx     context.Context
	cancel  context.CancelFunc
	// bg carries the flushes a batch starts on its own and the attempts of the retry queue.
	// Close cancels it first, so that a call already sent on its own cannot hold the drain
	// past its deadline.
	bg          context.Context
	bgCancel    context.CancelFunc
	lastErr     atomic.Pointer[string]
	lastSuccess atomic.Pointer[time.Time]
	closeErr    error
	skipWarned  map[string]bool
	// disabled is the provider name of a pipeline built for a block that is incomplete: it
	// forwards nothing but answers the status, so an operator sees what was configured.
	disabled string
	cfg      PipelineConfig
	wg       sync.WaitGroup
	// swg carries the sends the caller waits for: the drain joins them before it closes the
	// queue they would otherwise reach after it was closed.
	swg       sync.WaitGroup
	lastLagMs atomic.Int64
	closing   atomic.Bool
	closeOnce sync.Once
	// mu admits an asynchronous send until Close closes the pipeline, so nothing is
	// counted in wg after the drain has started. The batcher guards its own admission.
	mu sync.Mutex
	// skipMu guards skipWarned.
	skipMu sync.Mutex
}

// splitDeadline returns a context that expires after half of what ctx has left, for two phases
// of one drain to share the budget. Without a deadline it returns ctx and a cancel that does
// nothing.
func splitDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, max(time.Until(deadline)/2, 0))
}

// NewDisabled creates the pipeline of a provider whose configuration block is incomplete. It
// forwards nothing, and the status lists it with enabled false: an operator who wrote a block
// that misses a field sees it, rather than a provider that silently vanished.
func NewDisabled(provider string) *Pipeline {
	return &Pipeline{disabled: provider}
}

// NewPipeline creates the pipeline of a provider. A nil target gives a pipeline that forwards
// nothing and reports itself as disabled. Calls already sent to the provider outlive the
// cancellation of parent: only Close ends them.
func NewPipeline(target Target, cfg PipelineConfig, metrics *observability.CDNPurgeMetrics, logger observability.Logger, parent context.Context) *Pipeline {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	bg, bgCancel := context.WithCancel(context.WithoutCancel(parent))
	p := &Pipeline{
		target:   target,
		cfg:      cfg,
		metrics:  metrics,
		logger:   logger,
		ctx:      ctx,
		cancel:   cancel,
		bg:       bg,
		bgCancel: bgCancel,
	}
	if target == nil {
		bgCancel()
		return p
	}
	name := target.Name()
	p.kinds = target.Kinds()
	if len(p.kinds) > maxKinds {
		logger.Warn(name+" declares more purge kinds than a pipeline forwards",
			"declared", len(p.kinds), "forwarded", maxKinds)
		p.kinds = p.kinds[:maxKinds]
	}

	if cfg.Circuit != nil {
		p.circuit = NewCircuitBreaker(*cfg.Circuit)
		p.circuit.OnStateChange(func(from, to CircuitState) {
			logger.Warn(name+" circuit breaker state changed", "from", from.String(), "to", to.String())
			metrics.CircuitState.Set(float64(to))
		})
		p.circuit.OnReject(func() { metrics.CircuitRejected.Inc() })
		metrics.CircuitState.Set(float64(CircuitClosed))
	}

	if cfg.Retry != nil {
		//nolint:contextcheck // the queue runs on bg, a child of parent that outlives its cancellation
		p.dlq = NewRetryQueue(p.bg, *cfg.Retry, p.retryOne, RetryQueueMetrics{
			OnEnqueue: func(kind Kind) { metrics.DLQEnqueued.WithLabelValues(p.kindName(kind)).Inc() },
			OnDrop:    func(kind Kind) { metrics.DLQDropped.WithLabelValues(p.kindName(kind)).Inc() },
			OnRetry:   func(kind Kind) { metrics.DLQRetried.WithLabelValues(p.kindName(kind)).Inc() },
			OnExpire:  func(kind Kind) { metrics.DLQExpired.WithLabelValues(p.kindName(kind)).Inc() },
			OnDepth:   func(depth int) { metrics.DLQDepth.Set(float64(depth)) },
			Ready:     func() bool { return p.circuit == nil || !p.circuit.Blocks() },
		})
	}

	if cfg.Batch.MaxBatchSize > 0 {
		specs := make([]BatchKindSpec, len(p.kinds))
		for i, spec := range p.kinds {
			kind := Kind(i)
			specs[i] = BatchKindSpec{
				Kind:       kind,
				MaxPerCall: spec.MaxPerCall,
				Flush: func(ctx context.Context, items []string) ([]string, error) {
					return p.flushBatch(ctx, kind, items)
				},
			}
		}
		//nolint:contextcheck // the flushes run on bg, a child of parent that outlives its cancellation
		p.batcher = NewBatcher(p.bg, cfg.Batch, specs, BatchMetrics{
			OnFlush: func(kind Kind, count int) { metrics.BatchFlushed.WithLabelValues(p.kindName(kind)).Add(float64(count)) },
			OnDedup: func(kind Kind) { metrics.BatchDeduped.WithLabelValues(p.kindName(kind)).Inc() },
			OnFlushErr: func(kind Kind, err error) {
				metrics.BatchFlushErr.WithLabelValues(p.kindName(kind), p.statusOf(err)).Inc()
			},
			OnRefused: func(kind Kind, count int) {
				for range count {
					p.countShutDown(p.flushOp(kind))
				}
			},
		})
	}
	return p
}

// retryOne sends an item the provider failed to take, on its own and outside the batcher,
// and records the attempt like any other call. An item handed back to a batch leaves the
// queue, and returns to it with its attempts forgotten when the batch fails, so a provider
// that keeps refusing it would be asked without end and would keep the circuit breaker open.
func (p *Pipeline) retryOne(ctx context.Context, kind Kind, value string) error {
	_, err := p.deliver(ctx, p.flushOp(kind), kind, []string{value}, time.Now())
	return err
}

// flushOp is the operation a flush of a kind is counted under.
func (p *Pipeline) flushOp(kind Kind) Op {
	if int(kind) < len(p.kinds) {
		return p.kinds[kind].FlushOp
	}
	return OpBan
}

// flushBatch is the flush function of the batcher: one chunk of one kind. The items a failed
// chunk did not deliver are already queued for another attempt, so only the error is passed
// on, for the batcher to count it.
func (p *Pipeline) flushBatch(ctx context.Context, kind Kind, items []string) ([]string, error) {
	pending, err := p.deliver(ctx, p.flushOp(kind), kind, items, time.Now())
	if err != nil && p.closing.Load() && ctx.Err() != nil {
		// The drain cut this flush: hand its items back, so that the last flush of the drain
		// sends them. Outside the drain a batch that failed is not asked again: the items are
		// dropped and counted, since nothing bounds a retry loop without a retry queue.
		return pending, err
	}
	return nil, err
}

// Enabled reports whether the pipeline forwards invalidations to a provider.
func (p *Pipeline) Enabled() bool { return p.target != nil }

// Name returns the provider the pipeline forwards to, or the provider of a block that is
// incomplete.
func (p *Pipeline) Name() string {
	if p.target == nil {
		return p.disabled
	}
	return p.target.Name()
}

// PropagateForPurge forwards the purge of one URL.
func (p *Pipeline) PropagateForPurge(ctx context.Context, url string) {
	p.handle(ctx, Event{Op: OpPurge, URL: url})
}

// PropagateForBan forwards a ban. What a provider cannot express of it is skipped and counted;
// the rest is still forwarded.
func (p *Pipeline) PropagateForBan(ctx context.Context, expr api.BanExpr) {
	p.handle(ctx, Event{Op: OpBan, Ban: &expr})
}

// PropagateForRefresh forwards the soft purge of one URL.
func (p *Pipeline) PropagateForRefresh(ctx context.Context, url string) {
	p.handle(ctx, Event{Op: OpRefresh, URL: url})
}

// PropagateForRefreshSurrogate forwards the soft purge of every object carrying a surrogate key.
func (p *Pipeline) PropagateForRefreshSurrogate(ctx context.Context, surrogateKey string) {
	ban := api.BanExpr{SurrogateKey: surrogateKey}
	p.handle(ctx, Event{Op: OpRefreshSurrogate, Ban: &ban})
}

// PropagateForWrite forwards the invalidation that follows a data-plane write. It never waits
// for the provider: the client of the write is already being answered.
func (p *Pipeline) PropagateForWrite(url string) {
	p.handle(context.Background(), Event{Op: OpWrite, URL: url})
}

func (p *Pipeline) handle(ctx context.Context, ev Event) {
	if p.target == nil || !p.cfg.forwards(ev.Op) {
		return
	}
	if ev.Op == OpWrite {
		ev.URL = overrideScheme(ev.URL, p.cfg.URLScheme)
	}
	plan := p.target.Plan(ev)
	if plan.Skip != nil {
		p.countSkip(ev.Op, *plan.Skip, plan.Count > 0)
	}
	if plan.Count == 0 {
		return
	}
	if p.batcher != nil {
		if p.closing.Load() || !p.batcher.Add(plan.First.Kind, plan.First.Value) {
			p.countRefused(ev.Op, 1+len(plan.More))
			return
		}
		for i, item := range plan.More {
			if !p.batcher.Add(item.Kind, item.Value) {
				p.countRefused(ev.Op, len(plan.More)-i)
				return
			}
		}
		return
	}
	p.sendPlan(ctx, ev.Op, plan)
}

// sendPlan hands a plan to the provider without batching: one call per kind. It sits apart
// from handle so that the group table it builds never widens the stack frame every event
// passes through.
func (p *Pipeline) sendPlan(ctx context.Context, op Op, plan Plan) {
	for kind, values := range groupByKind(plan.First, plan.More) {
		if len(values) > 0 {
			p.send(ctx, op, Kind(kind), values)
		}
	}
}

// send hands one call to the provider: from a goroutine when the pipeline is asynchronous,
// and always for a write, whose client is already being answered. A call sent from a
// goroutine is counted in wg under mu, so the drain of Close never races with it.
func (p *Pipeline) send(ctx context.Context, op Op, kind Kind, values []string) {
	requestStart := time.Now()
	if !p.cfg.Async && op != OpWrite {
		p.mu.Lock()
		if p.closing.Load() {
			p.mu.Unlock()
			p.countShutDown(op)
			return
		}
		p.swg.Add(1)
		p.mu.Unlock()
		defer p.swg.Done()
		_, _ = p.deliver(ctx, op, kind, values, requestStart)
		return
	}
	p.mu.Lock()
	if p.closing.Load() {
		p.mu.Unlock()
		p.countShutDown(op)
		return
	}
	p.wg.Go(func() {
		_, _ = p.deliver(p.ctx, op, kind, values, requestStart)
	})
	p.mu.Unlock()
}

// PropagateExternal forwards items addressed through a kind of the external propagate API. It
// returns ErrUnsupportedKind when the provider cannot purge by that kind.
func (p *Pipeline) PropagateExternal(ctx context.Context, kindName string, items []string) error {
	if p.target == nil {
		return fmt.Errorf("%s propagation is not enabled", p.Name())
	}
	kind, ok := p.kindByExternalName(kindName)
	if !ok {
		p.countSkip(OpPurge, Skip{Reason: skipUnsupportedKind, Detail: kindName, Recurring: true}, false)
		return fmt.Errorf("%w: %s has no purge by %s", ErrUnsupportedKind, p.Name(), kindName)
	}
	chunk := p.kinds[kind].MaxPerCall
	if chunk <= 0 {
		chunk = len(items)
	}
	for start := 0; start < len(items); start += chunk {
		values := items[start:min(start+chunk, len(items))]
		if p.batcher == nil {
			p.send(ctx, p.kinds[kind].FlushOp, kind, values)
			continue
		}
		for i, value := range values {
			if p.closing.Load() || !p.batcher.Add(kind, value) {
				p.countRefused(p.kinds[kind].FlushOp, len(items)-start-i)
				return nil
			}
		}
	}
	return nil
}

// Status is the state of the pipeline.
func (p *Pipeline) Status() api.CDNStatus {
	status := api.CDNStatus{
		Provider:     p.Name(),
		Enabled:      p.target != nil,
		Async:        p.cfg.Async,
		BatchEnabled: p.batcher != nil,
		DLQDepth:     p.dlqDepth(),
	}
	if p.target != nil {
		status.ScopeID = p.target.Scope()
		status.TokenCount = p.target.TokenCount()
	}
	if p.circuit != nil {
		status.CircuitState = p.circuit.State().String()
	}
	if last := p.lastErr.Load(); last != nil {
		status.LastError = last
	}
	if at := p.lastSuccess.Load(); at != nil {
		formatted := at.UTC().Format(time.RFC3339)
		status.LastSuccessAt = &formatted
	}
	status.LastLagMs = p.lastLagMs.Load()
	return status
}

// Close stops admitting events, waits for the calls already sent, gives the pending batches
// and then the queued items one last attempt each, and stops. ctx bounds the whole drain; an
// item that is still not delivered when its deadline passes is counted as dropped. An event
// that arrives after Close began is counted and not forwarded.
//
// A flush a batch had started on its own is cut short first: it returns its items to the
// queue, and the last flush of Close sends them again.
func (p *Pipeline) Close(ctx context.Context) error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closing.Store(true)
		p.mu.Unlock()
		if p.bgCancel != nil {
			p.bgCancel()
		}

		if p.target != nil {
			p.closeErr = waitFor(&p.swg, ctx)
			if err := waitFor(&p.wg, ctx); p.closeErr == nil {
				p.closeErr = err
			}
			if p.batcher != nil {
				// The batches and the queue share what the deadline leaves, so a flush that
				// takes its whole share cannot leave the queue without an attempt.
				batchCtx, cancelBatch := splitDeadline(ctx)
				p.batcher.Close(batchCtx)
				cancelBatch()
			}
			if p.dlq != nil {
				p.dlq.Close(ctx)
			}
		}
		if p.cancel != nil {
			p.cancel()
		}
	})
	return p.closeErr
}

// take sends one call to the provider: the circuit breaker gates it and the retry queue
// receives what the provider did not take. Without a queue it hands those items back, so that
// a caller that can still try them, such as the last flush of a batch, does so.
func (p *Pipeline) take(ctx context.Context, kind Kind, items []string) ([]string, error) {
	if p.circuit != nil && !p.circuit.Allow() {
		if p.dlq == nil {
			return items, errCircuitOpen
		}
		p.queue(kind, items)
		return nil, errCircuitOpen
	}
	failed, err := p.target.Flush(ctx, kind, items)
	if p.circuit != nil {
		if err != nil {
			p.circuit.RecordFailure()
		} else {
			p.circuit.RecordSuccess()
		}
	}
	if err == nil && len(failed) == 0 {
		return nil, nil
	}
	if len(failed) == 0 {
		failed = items
	}
	if p.dlq == nil {
		return failed, err
	}
	p.queue(kind, failed)
	return nil, err
}

// deliver calls the provider and records the outcome. It returns the items it could not hand
// over and did not queue, for a caller that can still try them.
func (p *Pipeline) deliver(ctx context.Context, op Op, kind Kind, items []string, requestStart time.Time) ([]string, error) {
	start := time.Now()
	pending, err := p.take(ctx, kind, items)
	p.metrics.PurgeDuration.WithLabelValues(op.String()).Observe(time.Since(start).Seconds())
	if err != nil && p.closing.Load() && ctx.Err() != nil {
		// The drain is over: this call was cut by the deadline of Close, which counts
		// what it could not deliver.
		p.metrics.PurgeTotal.WithLabelValues(op.String(), statusShutDown).Inc()
		return pending, err
	}
	if err != nil && errors.Is(err, errCircuitOpen) {
		// Refused before any request: the error that opened the breaker stays the last
		// error, and the breaker already logged its change of state.
		p.metrics.PurgeTotal.WithLabelValues(op.String(), statusCircuitOpen).Inc()
		return pending, err
	}
	if err != nil {
		message := err.Error()
		p.lastErr.Store(&message)
		p.metrics.PurgeTotal.WithLabelValues(op.String(), p.statusOf(err)).Inc()
		p.logger.Warn(p.Name()+" propagation failed",
			"provider", p.Name(),
			"op", op.String(),
			"kind", p.kindName(kind),
			"error", err,
			"error_type", p.statusOf(err),
			"duration_ms", time.Since(start).Milliseconds())
		return pending, err
	}
	now := time.Now()
	p.lastSuccess.Store(&now)
	p.lastLagMs.Store(now.Sub(requestStart).Milliseconds())
	p.metrics.PurgeTotal.WithLabelValues(op.String(), statusOK).Inc()
	return nil, nil
}

// statusOf names why a call did not succeed.
func (p *Pipeline) statusOf(err error) string {
	if errors.Is(err, errCircuitOpen) {
		return statusCircuitOpen
	}
	return p.target.Classify(err)
}

func (p *Pipeline) queue(kind Kind, items []string) {
	for _, item := range items {
		p.dlq.Enqueue(kind, item)
	}
}

func (p *Pipeline) dlqDepth() int {
	if p.dlq == nil {
		return 0
	}
	return p.dlq.Len()
}

// kindName labels a kind; a kind outside the target's table reads "unknown".
func (p *Pipeline) kindName(kind Kind) string {
	if int(kind) >= len(p.kinds) {
		return "unknown"
	}
	return p.kinds[kind].Name
}

func (p *Pipeline) kindByExternalName(name string) (Kind, bool) {
	for i, kind := range p.kinds {
		if kind.ExternalName != "" && kind.ExternalName == name {
			return Kind(i), true
		}
	}
	return 0, false
}

func (p *Pipeline) countSkip(op Op, skip Skip, partial bool) {
	p.metrics.PurgeSkipped.WithLabelValues(skip.Reason).Inc()
	if skip.Recurring && !p.firstSkip(op, skip.Reason) {
		return
	}
	p.logger.Warn(p.Name()+" propagation skipped",
		"provider", p.Name(),
		"op", op.String(),
		"partial", partial,
		"reason", skip.Detail)
}

// firstSkip reports whether a recurring skip is seen for the first time for its operation.
func (p *Pipeline) firstSkip(op Op, reason string) bool {
	key := op.String() + "/" + reason
	p.skipMu.Lock()
	defer p.skipMu.Unlock()
	if p.skipWarned == nil {
		p.skipWarned = make(map[string]bool)
	}
	if p.skipWarned[key] {
		return false
	}
	p.skipWarned[key] = true
	return true
}

func (p *Pipeline) countShutDown(op Op) {
	p.metrics.PurgeTotal.WithLabelValues(op.String(), statusShutDown).Inc()
}

// countRefused counts the items a batcher did not take: the pipeline is closing, or the batch
// of that kind holds as many items as it may.
func (p *Pipeline) countRefused(op Op, count int) {
	if p.closing.Load() {
		for range count {
			p.countShutDown(op)
		}
		return
	}
	for range count {
		p.metrics.PurgeTotal.WithLabelValues(op.String(), statusBatchFull).Inc()
	}
}

// groupByKind collects the values of a plan per kind: a provider takes the items of one
// kind in one call. The first item and the others are passed apart so that the common
// plan of a single item allocates only its group.
func groupByKind(first Item, more []Item) [maxKinds][]string {
	var groups [maxKinds][]string
	if int(first.Kind) < len(groups) {
		groups[first.Kind] = append(groups[first.Kind], first.Value)
	}
	for _, item := range more {
		if int(item.Kind) < len(groups) {
			groups[item.Kind] = append(groups[item.Kind], item.Value)
		}
	}
	return groups
}

// waitFor blocks until the group is done or ctx expires.
func waitFor(wg *sync.WaitGroup, ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// overrideScheme rewrites the scheme of an absolute URL when the operator pinned one. A CDN
// keys its cache on the URL it served, so when a TLS-terminating proxy stands between the CDN
// and bouine the scheme bouine sees differs from it and a purge would address a cache entry
// that does not exist. The rewrite replaces the scheme prefix only; path and query are kept
// as received.
func overrideScheme(rawURL, scheme string) string {
	if scheme != "http" && scheme != "https" {
		return rawURL
	}
	if i := strings.Index(rawURL, "://"); i > 0 {
		return scheme + rawURL[i:]
	}
	return rawURL
}

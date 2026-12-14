package cloudflare

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/pkg/api"
)

// errCircuitOpen is returned when the circuit breaker rejects a call.
var errCircuitOpen = errors.New("cloudflare: circuit breaker open")

// Propagator bridges bouine invalidation operations (purge/ban/refresh)
// to the Cloudflare Cache API. When async (the default), CF calls fire in
// background goroutines so admin API responses return immediately.
// When batching is enabled (cfg.Batch.MaxBatchSize > 0), individual
// purge requests are coalesced and deduplicated before reaching the CF API,
// significantly reducing API call volume under burst traffic.
type Propagator struct {
	inv         Invalidator
	logger      observability.Logger
	closeCtx    context.Context
	metrics     *observability.DataPlaneMetrics
	lastErr     atomic.Pointer[string]
	lastSuccess atomic.Pointer[time.Time]
	// batcher is non-nil when batching is enabled. In batched mode,
	// propagate methods add items to the batcher instead of calling the
	// invalidator directly. The batcher's flush goroutines handle the
	// actual CF API calls.
	batcher *Batcher
	// circuit is non-nil when the circuit breaker is enabled. It wraps
	// all CF API calls, failing fast when the circuit is open.
	circuit *CircuitBreaker
	// retryQueue is non-nil when the DLQ is enabled. Failed purge items
	// are enqueued and retried with exponential backoff.
	retryQueue *RetryQueue
	cfg        config.CloudflareConfig
	wg         sync.WaitGroup
	lastLagMs  atomic.Int64
}

// NewPropagator constructs a Propagator. inv may be nil when CF is
// disabled; all propagate methods become no-ops. closeCtx is the lifecycle
// context whose cancellation stops in-flight async propagations.
//
//nolint:funlen // 90 lines: CF propagator setup is sequential
func NewPropagator(
	inv Invalidator,
	cfg config.CloudflareConfig,
	metrics *observability.DataPlaneMetrics,
	logger observability.Logger,
	closeCtx context.Context,
) *Propagator {
	p := &Propagator{
		inv:      inv,
		cfg:      cfg,
		metrics:  metrics,
		logger:   logger,
		closeCtx: closeCtx,
	}

	if inv != nil && cfg.Circuit.Enabled {
		p.circuit = NewCircuitBreaker(CircuitConfig{
			FailureThreshold: cfg.Circuit.FailureThreshold,
			OpenTimeout:      cfg.Circuit.OpenTimeout,
			HalfOpenMaxCalls: cfg.Circuit.HalfOpenMaxCalls,
		})
		p.circuit.OnStateChange(func(from, to CircuitState) {
			p.logger.Warn("cloudflare circuit breaker state changed",
				"from", from.String(), "to", to.String())
			metrics.CFCircuitState.Set(float64(to))
		})
		p.circuit.OnReject(func() {
			metrics.CFCircuitRejected.Inc()
		})
		metrics.CFCircuitState.Set(float64(CircuitClosed))
	}

	if inv != nil && cfg.Retry.Enabled {
		p.retryQueue = NewRetryQueue(
			closeCtx,
			RetryQueueConfig{
				MaxQueueSize: cfg.Retry.MaxQueueSize,
				MaxRetries:   cfg.Retry.MaxRetries,
				BaseDelay:    cfg.Retry.BaseDelay,
				MaxDelay:     cfg.Retry.MaxDelay,
			},
			func(ctx context.Context, kind BatchKind, value string) error {
				// In batched mode, add to the batcher. The batcher's flush
				// will call the CF API. If it fails again, the flush callback
				// will re-enqueue. We return nil here because the batcher
				// is async — we can't know the result synchronously.
				// The item is removed from the DLQ on success (nil return).
				// If the batcher flush fails, it will re-enqueue the item
				// via the flush callback's error handling.
				if p.batcher != nil {
					p.batcher.Add(ctx, kind, value)
					return nil
				}
				// In passthrough mode, attempt the CF API call directly.
				return p.retryCallDirect(ctx, kind, value)
			},
			RetryQueueMetrics{
				OnEnqueue: func(kind BatchKind) {
					metrics.CFDLQEnqueued.WithLabelValues(kindLabel(kind)).Inc()
				},
				OnDrop: func(kind BatchKind) {
					metrics.CFDLQDropped.WithLabelValues(kindLabel(kind)).Inc()
				},
				OnRetry: func(kind BatchKind) {
					metrics.CFDLQRetried.WithLabelValues(kindLabel(kind)).Inc()
				},
				OnExpire: func(kind BatchKind) {
					metrics.CFDLQExpired.WithLabelValues(kindLabel(kind)).Inc()
				},
				OnDepth: func(depth int) {
					metrics.CFDLQDepth.Set(float64(depth))
				},
			},
		)
	}

	if inv != nil && cfg.Batch.MaxBatchSize > 0 {
		p.batcher = NewBatcher(
			closeCtx,
			BatchConfig{
				MaxBatchSize: cfg.Batch.MaxBatchSize,
				MaxWait:      cfg.Batch.MaxWait,
			},
			p.buildFlushFns(),
			BatchMetrics{
				OnFlush: func(kind BatchKind, count int) {
					metrics.CFBatchFlushed.WithLabelValues(kindLabel(kind)).Add(float64(count))
				},
				OnDedup: func(kind BatchKind) {
					metrics.CFBatchDeduped.WithLabelValues(kindLabel(kind)).Inc()
				},
				OnFlushErr: func(kind BatchKind, err error) {
					metrics.CFBatchFlushErr.WithLabelValues(kindLabel(kind), ErrorType(err)).Inc()
				},
			},
		)
	}

	return p
}

// buildFlushFns returns the flush callbacks for each batch kind. Each
// callback performs the actual CF API call and records success/failure
// metrics. The circuit breaker (if enabled) gates each call. On failure,
// items are enqueued to the retry queue (if enabled).
func (p *Propagator) buildFlushFns() map[BatchKind]FlushFn {
	return map[BatchKind]FlushFn{
		KindURLs: func(ctx context.Context, items []string) error {
			return p.recordFlush(ctx, "purge", KindURLs, items, func(ctx context.Context) error {
				return p.inv.PurgeURLs(ctx, items)
			})
		},
		KindTags: func(ctx context.Context, items []string) error {
			return p.recordFlush(ctx, "ban", KindTags, items, func(ctx context.Context) error {
				return p.inv.PurgeTags(ctx, items)
			})
		},
		KindPrefixes: func(ctx context.Context, items []string) error {
			return p.recordFlush(ctx, "ban", KindPrefixes, items, func(ctx context.Context) error {
				return p.inv.PurgePrefixes(ctx, items)
			})
		},
		KindHosts: func(ctx context.Context, items []string) error {
			return p.recordFlush(ctx, "ban", KindHosts, items, func(ctx context.Context) error {
				return p.inv.PurgeHosts(ctx, items)
			})
		},
	}
}

// recordFlush wraps a batched CF API call with circuit breaker gating,
// metrics/last-success/error tracking, and DLQ enqueue on failure.
// Delegates to runAndRecord for the actual metrics recording so the logic
// is shared between batched and passthrough modes. Returns the error so
// the batcher can report it via OnFlushErr.
// Note: lastLagMs in batched mode measures only the CF API call duration,
// not the total time from the original request to CF completion, because
// the batcher does not track per-item enqueue time.
func (p *Propagator) recordFlush(ctx context.Context, op string, kind BatchKind, items []string, fn func(context.Context) error) error {
	if p.circuit != nil && !p.circuit.Allow() {
		p.enqueueFailedItems(kind, items)
		return errCircuitOpen
	}
	err := p.runAndRecord(ctx, op, kindLabel(kind), fn, time.Now())
	if p.circuit != nil {
		if err != nil {
			p.circuit.RecordFailure()
		} else {
			p.circuit.RecordSuccess()
		}
	}
	if err != nil && p.retryQueue != nil {
		p.enqueueFailedItems(kind, items)
	}
	return err
}

// enqueueFailedItems adds all failed items to the retry queue (if enabled).
func (p *Propagator) enqueueFailedItems(kind BatchKind, items []string) {
	if p.retryQueue == nil {
		return
	}
	for _, item := range items {
		p.retryQueue.Enqueue(kind, item)
	}
}

// retryCallDirect attempts a single CF API call for a retried item in
// passthrough mode. Returns the error so the retry queue can decide
// whether to keep or expire the item.
func (p *Propagator) retryCallDirect(ctx context.Context, kind BatchKind, value string) error {
	if p.circuit != nil && !p.circuit.Allow() {
		return errCircuitOpen
	}
	var err error
	switch kind {
	case KindURLs:
		err = p.inv.PurgeURLs(ctx, []string{value})
	case KindTags:
		err = p.inv.PurgeTags(ctx, []string{value})
	case KindPrefixes:
		err = p.inv.PurgePrefixes(ctx, []string{value})
	case KindHosts:
		err = p.inv.PurgeHosts(ctx, []string{value})
	}
	if p.circuit != nil {
		if err != nil {
			p.circuit.RecordFailure()
		} else {
			p.circuit.RecordSuccess()
		}
	}
	return err
}

// kindLabel converts a BatchKind to a stable string for metric labels.
func kindLabel(kind BatchKind) string {
	switch kind {
	case KindURLs:
		return "urls"
	case KindTags:
		return "tags"
	case KindPrefixes:
		return "prefixes"
	case KindHosts:
		return "hosts"
	default:
		return "unknown"
	}
}

// Status returns a snapshot suitable for GET /v1/cloudflare/status.
func (p *Propagator) Status() admin.CloudflareStatus {
	enabled := p.inv != nil
	zoneID := ""
	if c, ok := p.inv.(*Client); ok && c != nil {
		zoneID = c.ZoneID()
	}
	var lastErr *string
	if ptr := p.lastErr.Load(); ptr != nil {
		lastErr = ptr
	}
	var lastSuccessAt *string
	if t := p.lastSuccess.Load(); t != nil {
		s := t.UTC().Format(time.RFC3339)
		lastSuccessAt = &s
	}
	return admin.CloudflareStatus{
		Enabled:       enabled,
		ZoneID:        zoneID,
		Async:         p.cfg.IsAsync(),
		LastError:     lastErr,
		LastSuccessAt: lastSuccessAt,
		LastLagMs:     p.lastLagMs.Load(),
		BatchEnabled:  p.batcher != nil,
		CircuitState:  p.circuitStateString(),
		DLQDepth:      p.dlqDepth(),
		TokenCount:    p.tokenCount(),
	}
}

// PropagateExternal handles a purge request from an external service
// (e.g. an external invalidation service) via POST /v1/cloudflare/propagate. It routes
// the request through the same batching/circuit-breaker/DLQ pipeline as
// internal propagation requests.
func (p *Propagator) PropagateExternal(ctx context.Context, req admin.CFPropagateRequest) error {
	if p.inv == nil {
		return errors.New("cloudflare propagation is not enabled")
	}
	var kind BatchKind
	switch req.Kind {
	case "urls":
		kind = KindURLs
	case "tags":
		kind = KindTags
	case "prefixes":
		kind = KindPrefixes
	case "hosts":
		kind = KindHosts
	default:
		return errors.New("invalid kind: must be one of urls, tags, prefixes, hosts")
	}
	for _, item := range req.Items {
		if p.batcher != nil {
			p.batcher.Add(ctx, kind, item)
		} else {
			p.dispatch(ctx, kindToOp(kind), kind, []string{item}, func(ctx context.Context) error {
				return p.purgeByKind(ctx, kind, []string{item})
			})
		}
	}
	return nil
}

func (p *Propagator) purgeByKind(ctx context.Context, kind BatchKind, items []string) error {
	switch kind {
	case KindURLs:
		return p.inv.PurgeURLs(ctx, items)
	case KindTags:
		return p.inv.PurgeTags(ctx, items)
	case KindPrefixes:
		return p.inv.PurgePrefixes(ctx, items)
	case KindHosts:
		return p.inv.PurgeHosts(ctx, items)
	default:
		return errors.New("unknown kind")
	}
}

func kindToOp(kind BatchKind) string {
	switch kind {
	case KindURLs:
		return "purge"
	default:
		return "ban"
	}
}

func (p *Propagator) circuitStateString() string {
	if p.circuit == nil {
		return ""
	}
	return p.circuit.State().String()
}

func (p *Propagator) dlqDepth() int {
	if p.retryQueue == nil {
		return 0
	}
	return p.retryQueue.Len()
}

func (p *Propagator) tokenCount() int {
	if c, ok := p.inv.(*Client); ok && c != nil {
		if pool := c.TokenPool(); pool != nil {
			return pool.Len()
		}
		return 1
	}
	return 0
}

// PropagateForPurge forwards a URL purge to Cloudflare when propagation is
// enabled. In batched mode, the URL is added to the URL batch. In
// passthrough mode, the CF API call fires in a background goroutine (async)
// or inline (sync).
func (p *Propagator) PropagateForPurge(ctx context.Context, url string) {
	if p.inv == nil || !p.cfg.Propagate.Purge {
		return
	}
	result := MapURL(url)
	if result.Skipped {
		p.metrics.CFPurgeSkipped.WithLabelValues(SkipCategory(result.SkipReason)).Inc()
		p.logger.Warn("cloudflare propagation skipped",
			"op", "purge",
			"reason", result.SkipReason)
		return
	}
	if p.batcher != nil {
		for _, u := range result.URLs {
			p.batcher.Add(ctx, KindURLs, u)
		}
		return
	}
	p.dispatch(ctx, "purge", KindURLs, result.URLs, func(ctx context.Context) error {
		return p.inv.PurgeURLs(ctx, result.URLs)
	})
}

// PropagateForBan forwards a ban expression to Cloudflare when propagation is
// enabled. Surrogate keys map to PurgeByTags; literal path/host regexes map
// to PurgeByPrefixes/PurgeByHostnames. Compound bans (host AND path) are
// over-purged: both host and path are purged independently (OR semantics) to
// ensure the CF cache is invalidated. When only one side of a compound ban
// is mappable, the mappable side still propagates and the unmappable side is
// counted as skipped.
//
//nolint:gocyclo // 18: ban propagation is inherently branchy
func (p *Propagator) PropagateForBan(ctx context.Context, expr api.BanExpr) {
	if p.inv == nil || !p.cfg.Propagate.Ban {
		return
	}
	var result MapResult
	switch {
	case expr.SurrogateKey != "":
		result = MapSurrogateKey(expr.SurrogateKey)
	case expr.PathRegex != "" && expr.HostRegex != "":
		// CF has no compound predicate (host AND path). Over-purge by
		// issuing both PurgeByPrefixes AND PurgeByHostnames (OR
		// semantics). This is safer for consistency than skipping.
		pathResult := MapPathRegex(expr.PathRegex)
		hostResult := MapHostRegex(expr.HostRegex)
		result = MergeResults(pathResult, hostResult)
		if result.Skipped {
			result.SkipReason = "compound ban (host AND path) — " + result.SkipReason
		}
	case expr.PathRegex != "":
		result = MapPathRegex(expr.PathRegex)
	case expr.HostRegex != "":
		result = MapHostRegex(expr.HostRegex)
	default:
		return
	}
	if result.Skipped {
		p.metrics.CFPurgeSkipped.WithLabelValues(SkipCategory(result.SkipReason)).Inc()
		p.logger.Warn("cloudflare propagation skipped",
			"op", "ban",
			"partial", !result.Empty(),
			"reason", result.SkipReason)
		if result.Empty() {
			return
		}
	}
	if p.batcher != nil {
		for _, tag := range result.Tags {
			p.batcher.Add(ctx, KindTags, tag)
		}
		for _, prefix := range result.Prefixes {
			p.batcher.Add(ctx, KindPrefixes, prefix)
		}
		for _, host := range result.Hosts {
			p.batcher.Add(ctx, KindHosts, host)
		}
		return
	}
	if len(result.Tags) > 0 {
		p.dispatch(ctx, "ban", KindTags, result.Tags, func(ctx context.Context) error {
			return p.inv.PurgeTags(ctx, result.Tags)
		})
	}
	if len(result.Prefixes) > 0 {
		p.dispatch(ctx, "ban", KindPrefixes, result.Prefixes, func(ctx context.Context) error {
			return p.inv.PurgePrefixes(ctx, result.Prefixes)
		})
	}
	if len(result.Hosts) > 0 {
		p.dispatch(ctx, "ban", KindHosts, result.Hosts, func(ctx context.Context) error {
			return p.inv.PurgeHosts(ctx, result.Hosts)
		})
	}
}

// PropagateForRefresh forwards a soft-purge (refresh) URL to Cloudflare.
func (p *Propagator) PropagateForRefresh(ctx context.Context, url string) {
	if p.inv == nil || !p.cfg.Propagate.Refresh {
		return
	}
	result := MapURL(url)
	if result.Skipped {
		p.metrics.CFPurgeSkipped.WithLabelValues(SkipCategory(result.SkipReason)).Inc()
		p.logger.Warn("cloudflare propagation skipped",
			"op", "refresh",
			"reason", result.SkipReason)
		return
	}
	if p.batcher != nil {
		for _, u := range result.URLs {
			p.batcher.Add(ctx, KindURLs, u)
		}
		return
	}
	p.dispatch(ctx, "refresh", KindURLs, result.URLs, func(ctx context.Context) error {
		return p.inv.PurgeURLs(ctx, result.URLs)
	})
}

// PropagateForRefreshSurrogate forwards a surrogate-key refresh to
// Cloudflare as a PurgeByTags call, gated by the same propagate.refresh
// toggle as URL refreshes. The tag maps through MapSurrogateKey so the
// skip/metrics accounting matches ban propagation.
func (p *Propagator) PropagateForRefreshSurrogate(ctx context.Context, surrogateKey string) {
	if p.inv == nil || !p.cfg.Propagate.Refresh {
		return
	}
	result := MapSurrogateKey(surrogateKey)
	if result.Skipped {
		p.metrics.CFPurgeSkipped.WithLabelValues(SkipCategory(result.SkipReason)).Inc()
		p.logger.Warn("cloudflare propagation skipped",
			"op", "refresh_surrogate",
			"reason", result.SkipReason)
		return
	}
	if p.batcher != nil {
		for _, tag := range result.Tags {
			p.batcher.Add(ctx, KindTags, tag)
		}
		return
	}
	p.dispatch(ctx, "refresh_surrogate", KindTags, result.Tags, func(ctx context.Context) error {
		return p.inv.PurgeTags(ctx, result.Tags)
	})
}

// overrideScheme rewrites the scheme of an absolute URL when the
// operator pinned one via cloudflare.propagate.url_scheme. Cloudflare's
// default cache key uses the scheme of its own connection to the
// origin; when a TLS-terminating proxy sits between Cloudflare and
// bouine, the scheme bouine sees no longer matches it and every purge
// would silently address a cache entry that does not exist. The
// rewrite is prefix surgery on the scheme delimiter, no re-parsing or
// re-encoding: path and query are preserved byte-for-byte.
func overrideScheme(rawURL, scheme string) string {
	if scheme != "http" && scheme != "https" {
		// "" and "auto" keep the scheme as bouine received it.
		return rawURL
	}
	if i := strings.Index(rawURL, "://"); i > 0 {
		return scheme + rawURL[i:]
	}
	return rawURL
}

// PropagateForWrite forwards a data-plane invalidation (POST/PUT/DELETE,
// RFC 9111 §4.4) to Cloudflare. Gated by propagate.writes, separate from
// propagate.purge: data-plane writes fire on every authenticated origin
// write and are opt-in. Always asynchronous: the triggering client
// response is already streaming and must never block on a CF API call,
// even when async: false (which only governs admin API responses).
func (p *Propagator) PropagateForWrite(url string) {
	if p.inv == nil || !p.cfg.Propagate.Writes {
		return
	}
	result := MapURL(overrideScheme(url, p.cfg.Propagate.URLScheme))
	if result.Skipped {
		p.metrics.CFPurgeSkipped.WithLabelValues(SkipCategory(result.SkipReason)).Inc()
		p.logger.Warn("cloudflare propagation skipped",
			"op", "write",
			"reason", result.SkipReason)
		return
	}
	if p.batcher != nil {
		for _, u := range result.URLs {
			p.batcher.Add(context.Background(), KindURLs, u)
		}
		return
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.run(p.closeCtx, "write", p.wrapCircuitDLQ(KindURLs, result.URLs, func(ctx context.Context) error {
			return p.inv.PurgeURLs(ctx, result.URLs)
		}), time.Now())
	}()
}

// Close waits for in-flight async propagations to finish or ctx to expire.
// In batched mode, also flushes pending items and stops the batcher.
// Must be called during shutdown to prevent goroutine leaks.
func (p *Propagator) Close(ctx context.Context) error {
	if p.batcher != nil {
		p.batcher.Flush(ctx)
		p.batcher.Close()
	}
	if p.retryQueue != nil {
		p.retryQueue.Close()
	}
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// dispatch executes fn either in a background goroutine (async=true, the
// default) or inline (async=false). Either way it records metrics.
// Only used in passthrough (non-batched) mode. The circuit breaker (if
// enabled) gates the call. On failure, items are enqueued to the DLQ (if
// enabled). The items parameter is used only for DLQ enqueue on failure.
func (p *Propagator) dispatch(ctx context.Context, op string, kind BatchKind, items []string, fn func(context.Context) error) {
	requestStart := time.Now()
	wrapped := p.wrapCircuitDLQ(kind, items, fn)
	if p.cfg.IsAsync() {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.run(p.closeCtx, op, wrapped, requestStart)
		}()
	} else {
		p.run(ctx, op, wrapped, requestStart)
	}
}

// wrapCircuitDLQ gates fn behind the circuit breaker (recording the
// outcome) and enqueues items to the retry queue on failure.
func (p *Propagator) wrapCircuitDLQ(kind BatchKind, items []string, fn func(context.Context) error) func(context.Context) error {
	return func(ctx context.Context) error {
		if p.circuit != nil && !p.circuit.Allow() {
			p.metrics.CFCircuitRejected.Inc()
			p.enqueueFailedItems(kind, items)
			return errCircuitOpen
		}
		err := fn(ctx)
		if p.circuit != nil {
			if err != nil {
				p.circuit.RecordFailure()
			} else {
				p.circuit.RecordSuccess()
			}
		}
		if err != nil && p.retryQueue != nil {
			p.enqueueFailedItems(kind, items)
		}
		return err
	}
}

func (p *Propagator) run(ctx context.Context, op string, fn func(context.Context) error, requestStart time.Time) {
	_ = p.runAndRecord(ctx, op, "", fn, requestStart)
}

func (p *Propagator) runAndRecord(ctx context.Context, op, kind string, fn func(context.Context) error, requestStart time.Time) error {
	start := time.Now()
	err := fn(ctx)
	dur := time.Since(start)
	p.metrics.CFPurgeDuration.WithLabelValues(op).Observe(dur.Seconds())
	if err != nil {
		errStr := err.Error()
		p.lastErr.Store(&errStr)
		p.metrics.CFPurgeTotal.WithLabelValues(op, ErrorType(err)).Inc()
		logFields := []any{
			"op", op,
			"error", err,
			"error_type", ErrorType(err),
			"duration_ms", dur.Milliseconds(),
		}
		if kind != "" {
			logFields = append([]any{"kind", kind}, logFields...)
		}
		p.logger.Warn("cloudflare propagation failed", logFields...)
		return err
	}
	now := time.Now()
	p.lastSuccess.Store(&now)
	p.lastLagMs.Store(now.Sub(requestStart).Milliseconds())
	p.metrics.CFPurgeTotal.WithLabelValues(op, "ok").Inc()
	return nil
}

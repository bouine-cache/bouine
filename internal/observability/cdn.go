package observability

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// CDNPurgeMetrics are the metrics of one CDN provider's invalidation propagation. Every
// collector is named bouine_<provider>_purge, _batch, _circuit or _dlq, and is registered when
// a propagation pipeline for the provider is configured.
type CDNPurgeMetrics struct {
	// PurgeTotal counts API calls and refused calls by operation and status. The status is ok,
	// an error type, circuit_open for a call the breaker refused, batch_full for an item a full
	// batch refused, or shut_down for an item refused during the shutdown drain.
	PurgeTotal *prometheus.CounterVec
	// PurgeDuration measures the time an API call takes, by operation.
	PurgeDuration *prometheus.HistogramVec
	// PurgeSkipped counts the invalidations, or the parts of them, that were not forwarded,
	// by reason.
	PurgeSkipped *prometheus.CounterVec
	// BatchFlushed counts the items sent in batched calls, by kind.
	BatchFlushed *prometheus.CounterVec
	// BatchDeduped counts the items dropped because an identical item was already pending,
	// by kind.
	BatchDeduped *prometheus.CounterVec
	// BatchFlushErr counts the failed batched calls, by kind and error type.
	BatchFlushErr *prometheus.CounterVec
	// CircuitRejected counts the calls refused while the circuit breaker was open.
	CircuitRejected prometheus.Counter
	// CircuitState is the state of the circuit breaker: 0 closed, 1 open, 2 half-open.
	CircuitState prometheus.Gauge
	// DLQEnqueued counts the items queued for retry, by kind.
	DLQEnqueued *prometheus.CounterVec
	// DLQDropped counts the items dropped because the retry queue was full or closed, by kind.
	DLQDropped *prometheus.CounterVec
	// DLQRetried counts the retry attempts, by kind.
	DLQRetried *prometheus.CounterVec
	// DLQExpired counts the items dropped after exhausting their retries, by kind.
	DLQExpired *prometheus.CounterVec
	// DLQDepth is the number of items waiting to be retried.
	DLQDepth prometheus.Gauge
}

// NewCDNPurgeMetrics creates the purge metrics of a CDN provider and registers them in
// registry. provider names the collectors: "cloudflare" gives bouine_cloudflare_purge_total,
// for example. An error means a collector of the same name is already registered.
func NewCDNPurgeMetrics(registry prometheus.Registerer, provider string) (*CDNPurgeMetrics, error) {
	byKind := []string{"kind"}
	m := &CDNPurgeMetrics{
		PurgeTotal: counterVec(provider, "purge_total", []string{"operation", "status"},
			"cache invalidation API calls by operation and status."),
		PurgeDuration: histogramVec(provider),
		PurgeSkipped: counterVec(provider, "purge_skipped_total", []string{"reason"},
			"invalidations, or parts of them, not forwarded: an operation the purge API cannot express, or an input that maps to nothing there."),
		BatchFlushed: counterVec(provider, "batch_flushed_total", byKind,
			"purge items sent in batched calls."),
		BatchDeduped: counterVec(provider, "batch_deduped_total", byKind,
			"duplicate purge items dropped before reaching the API."),
		BatchFlushErr: counterVec(provider, "batch_flush_error_total", []string{"kind", "error_type"},
			"batch flush errors."),
		CircuitRejected: counter(provider, "circuit_rejected_total",
			"purge calls rejected because the circuit breaker was open."),
		CircuitState: gauge(provider, "circuit_state",
			"circuit breaker state of the propagation pipeline: 0=closed, 1=open, 2=half_open."),
		DLQEnqueued: counterVec(provider, "dlq_enqueued_total", byKind,
			"purge items queued for another attempt."),
		DLQDropped: counterVec(provider, "dlq_dropped_total", byKind,
			"purge items dropped: the retry queue was full or closed."),
		DLQRetried: counterVec(provider, "dlq_retried_total", byKind,
			"purge items sent again after a failure."),
		DLQExpired: counterVec(provider, "dlq_expired_total", byKind,
			"purge items dropped after exhausting their retries."),
		DLQDepth: gauge(provider, "dlq_depth",
			"purge items waiting to be sent again."),
	}
	for _, collector := range []prometheus.Collector{
		m.PurgeTotal, m.PurgeDuration, m.PurgeSkipped, m.BatchFlushed, m.BatchDeduped,
		m.BatchFlushErr, m.CircuitRejected, m.CircuitState, m.DLQEnqueued, m.DLQDropped,
		m.DLQRetried, m.DLQExpired, m.DLQDepth,
	} {
		if err := registry.Register(collector); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func counterOpts(provider, name, help string) prometheus.CounterOpts {
	return prometheus.CounterOpts{
		Namespace: "bouine",
		Name:      provider + "_" + name,
		Help:      provider + " " + help,
	}
}

func counter(provider, name, help string) prometheus.Counter {
	return prometheus.NewCounter(counterOpts(provider, name, help))
}

func counterVec(provider, name string, labels []string, help string) *prometheus.CounterVec {
	return prometheus.NewCounterVec(counterOpts(provider, name, help), labels)
}

func gauge(provider, name, help string) prometheus.Gauge {
	return prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "bouine",
		Name:      provider + "_" + name,
		Help:      provider + " " + help,
	})
}

// histogramVec is the duration of a provider's API calls. It is also a native histogram: the
// classic buckets stay on the wire until a metric_relabel_configs rule drops them (see
// docs/runbook/native-histogram.md).
func histogramVec(provider string) *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace:                       "bouine",
		Name:                            provider + "_purge_duration_seconds",
		Help:                            provider + " cache invalidation API call latency.",
		Buckets:                         []float64{.01, .05, .1, .25, .5, 1, 2.5, 5},
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  80,
		NativeHistogramMinResetDuration: time.Hour,
	}, []string{"operation"})
}

// SkippedTotal is the number of invalidations the provider was not told about, over every
// reason.
func (m *CDNPurgeMetrics) SkippedTotal() int64 {
	if m == nil || m.PurgeSkipped == nil {
		return 0
	}
	var total float64
	children := make(chan prometheus.Metric, 16)
	go func() {
		m.PurgeSkipped.Collect(children)
		close(children)
	}()
	for child := range children {
		var metric dto.Metric
		if err := child.Write(&metric); err == nil {
			total += metric.GetCounter().GetValue()
		}
	}
	return int64(total)
}

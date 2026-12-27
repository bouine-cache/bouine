package origin

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics holds Prometheus collectors for origin health events and pool
// diagnostics; a nil Metrics is a no-op, so tests and unregistered setups
// work without special-casing.
type Metrics struct {
	passiveErrors *prometheus.CounterVec
	probeErrors   *prometheus.CounterVec
	ejections     *prometheus.CounterVec
	restores      *prometheus.CounterVec
	// ActiveConnections is in-flight origin requests per pool and target;
	// detects pool exhaustion before 502s appear.
	ActiveConnections *prometheus.GaugeVec
	// RequestDuration measures origin response time, separate from bouine's
	// handler latency. Labels: pool, target, status.
	RequestDuration *prometheus.HistogramVec
	// ConnectionErrors counts connection failures by reason (timeout,
	// refused, reset); distinguishes origin-side failures from pool exhaustion.
	ConnectionErrors *prometheus.CounterVec
}

// RegisterMetrics creates and registers origin collectors on the provided
// registerer; a nil registerer returns a zero-value Metrics (all no-ops).
func RegisterMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return &Metrics{}
	}
	m := &Metrics{
		passiveErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "origin_passive_errors_total",
			Help:      "Passive health errors (5xx responses and connection errors) per upstream target, by error status.",
		}, []string{"pool", "target", "status"}),
		probeErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "origin_probe_errors_total",
			Help:      "Active health probe failures per upstream target.",
		}, []string{"pool", "target"}),
		ejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "origin_ejections_total",
			Help:      "Target ejections by health check source (passive or active).",
		}, []string{"pool", "target", "source"}),
		restores: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "origin_restores_total",
			Help:      "Target restores by health check source (active, manual, or eject_for window expiry).",
		}, []string{"pool", "target", "source"}),
		ActiveConnections: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      "origin_active_connections",
			Help:      "Current in-flight origin requests per pool and target. A value near the connection pool cap indicates pool exhaustion.",
		}, []string{"pool", "target"}),
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace:                       "bouine",
			Name:                            "origin_request_duration_seconds",
			Help:                            "Origin response time per pool, target, and status. Separate from bouine's handler latency. Also exposed as a native (sparse-bucket) histogram; the classic _bucket series stay on the wire until a metric_relabel_configs rule drops them (see docs/runbook/native-histogram.md).",
			Buckets:                         []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  80,
			NativeHistogramMinResetDuration: time.Hour,
		}, []string{"pool", "target", "status"}),
		ConnectionErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "origin_connection_errors_total",
			Help:      "Origin connection failures by reason (timeout, refused, reset). Distinguishes origin-side failures from pool exhaustion.",
		}, []string{"pool", "target", "reason"}),
	}
	reg.MustRegister(m.passiveErrors, m.probeErrors, m.ejections, m.restores,
		m.ActiveConnections, m.RequestDuration, m.ConnectionErrors)
	return m
}

// incPassiveError increments the passive error counter for pool, target,
// status (e.g. "502", "timeout"). Nil-safe.
func (m *Metrics) incPassiveError(pool, target, status string) {
	if m == nil || m.passiveErrors == nil {
		return
	}
	m.passiveErrors.WithLabelValues(pool, target, status).Inc()
}

// incProbeError increments the probe error counter. Nil-safe.
func (m *Metrics) incProbeError(pool, target string) {
	if m == nil || m.probeErrors == nil {
		return
	}
	m.probeErrors.WithLabelValues(pool, target).Inc()
}

// incEjection increments the ejection counter. Nil-safe.
func (m *Metrics) incEjection(pool, target, source string) {
	if m == nil || m.ejections == nil {
		return
	}
	m.ejections.WithLabelValues(pool, target, source).Inc()
}

// incRestore increments the restore counter. Nil-safe.
func (m *Metrics) incRestore(pool, target, source string) {
	if m == nil || m.restores == nil {
		return
	}
	m.restores.WithLabelValues(pool, target, source).Inc()
}

// incActiveConnection increments the active connection gauge. Nil-safe.
func (m *Metrics) incActiveConnection(pool, target string) {
	if m == nil || m.ActiveConnections == nil {
		return
	}
	m.ActiveConnections.WithLabelValues(pool, target).Inc()
}

// decActiveConnection decrements the active connection gauge. Nil-safe.
func (m *Metrics) decActiveConnection(pool, target string) {
	if m == nil || m.ActiveConnections == nil {
		return
	}
	m.ActiveConnections.WithLabelValues(pool, target).Dec()
}

// observeRequestDuration records the origin response duration. Nil-safe.
func (m *Metrics) observeRequestDuration(pool, target, status string, dur float64) {
	if m == nil || m.RequestDuration == nil {
		return
	}
	m.RequestDuration.WithLabelValues(pool, target, status).Observe(dur)
}

// noopObserver is the nil-Metrics stand-in for the per-status duration
// observer (see Target.observer).
type noopObserver struct{}

func (noopObserver) Observe(float64) {}

// gaugeAdder is the active-connections gauge narrowed to the methods the
// fetch path uses (Inc + Dec). prometheus.Gauge satisfies it; the narrow
// local shape keeps the nil-Metrics stand-in free of the client_model
// dependency that depguard forbids in this layer.
type gaugeAdder interface {
	Inc()
	Dec()
}

// noopGauge is the nil-Metrics stand-in for the active-connections gauge
// (see Target.activeGaugeCached).
type noopGauge struct{}

func (noopGauge) Inc() {}
func (noopGauge) Dec() {}

// observer returns the per-status origin-duration observer for fetches
// against this target, resolving WithLabelValues once per status and caching
// the result on the target. The hot fetch path calls this per request; the
// label concatenation + map read inside WithLabelValues is measurable at
// multi-k fetch/s, and the first call per (target, status) already yields the
// canonical vec child, so a benign race on the cache miss resolves to the
// same observer. poolName is threaded by the caller because reload-built
// targets never carry a pool pointer. Nil or unregistered Metrics yield a
// no-op observer.
func (t *Target) observer(poolName, status string) prometheus.Observer {
	if t.metrics == nil || t.metrics.RequestDuration == nil {
		return noopObserver{}
	}
	if anyObs, ok := t.obsCache.Load(status); ok {
		return anyObs.(prometheus.Observer)
	}
	obs, _ := t.obsCache.LoadOrStore(status, t.metrics.RequestDuration.WithLabelValues(poolName, t.addr, status))
	return obs.(prometheus.Observer)
}

// activeGaugeCached returns the fixed-label active-connections gauge for
// this target, resolved once and cached (see observer). The fetch path
// calls it twice per fetch (Inc + deferred Dec); caching removes both
// WithLabelValues resolutions.
func (t *Target) activeGaugeCached(poolName string) gaugeAdder {
	if t.metrics == nil || t.metrics.ActiveConnections == nil {
		return noopGauge{}
	}
	if g := t.activeGauge.Load(); g != nil {
		return *g
	}
	var a gaugeAdder = t.metrics.ActiveConnections.WithLabelValues(poolName, t.addr)
	t.activeGauge.Store(&a)
	return a
}

// incConnectionError increments the connection error counter (timeout,
// refused, reset). Nil-safe.
func (m *Metrics) incConnectionError(pool, target, reason string) {
	if m == nil || m.ConnectionErrors == nil {
		return
	}
	m.ConnectionErrors.WithLabelValues(pool, target, reason).Inc()
}

package observability

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// StartupMetrics holds the startup-path collectors; label cardinality is bounded
// (single label, ≤4 condition values) within the budget.
type StartupMetrics struct {
	// StartupPhase is the current phase: 0=init, 1=loading_warm, 2=loading_wal,
	// 3=recompute_stats, 4=cluster_join, 5=ready.
	StartupPhase *prometheus.GaugeVec
	// StartupConditionReady reports 1/0 for a named readiness condition; the
	// condition label is bounded (≤4 values).
	StartupConditionReady *prometheus.GaugeVec
	// StartupDurationSeconds measures process start → all readiness conditions met.
	StartupDurationSeconds prometheus.Histogram
}

// NewStartupMetrics registers startup metrics on reg; nil reg is a no-op
// (collectors created, not registered — tests).
func NewStartupMetrics(reg *prometheus.Registry) *StartupMetrics {
	m := &StartupMetrics{
		StartupPhase: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      "startup_phase",
			Help:      "Current startup phase: 0=init, 1=loading_warm, 2=loading_wal, 3=recompute_stats, 4=cluster_join, 5=ready.",
		}, []string{"phase"}),
		StartupConditionReady: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      "startup_condition_ready",
			Help:      "Readiness condition status: 1=ready, 0=not-ready. Label 'condition' is bounded to startup gate names.",
		}, []string{"condition"}),
		StartupDurationSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace:                       "bouine",
			Name:                            "startup_duration_seconds",
			Help:                            "Total startup duration from process start to all readiness conditions met. Also exposed as a native (sparse-bucket) histogram; the classic _bucket series stay on the wire until a metric_relabel_configs rule drops them (see docs/runbook/native-histogram.md).",
			Buckets:                         prometheus.ExponentialBuckets(0.1, 2, 12),
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  80,
			NativeHistogramMinResetDuration: time.Hour,
		}),
	}
	if reg != nil {
		reg.MustRegister(
			m.StartupPhase,
			m.StartupConditionReady,
			m.StartupDurationSeconds,
		)
	}
	return m
}

// SetPhase sets the current startup phase gauge.
func (m *StartupMetrics) SetPhase(phase string) {
	if m == nil || m.StartupPhase == nil {
		return
	}
	phaseMap := map[string]float64{
		"init":            0,
		"loading_warm":    1,
		"loading_wal":     2,
		"recompute_stats": 3,
		"cluster_join":    4,
		"ready":           5,
	}
	val, ok := phaseMap[phase]
	if !ok {
		return
	}
	m.StartupPhase.WithLabelValues(phase).Set(val)
}

// SetCondition sets the readiness condition gauge for a named condition.
func (m *StartupMetrics) SetCondition(name string, ready bool) {
	if m == nil || m.StartupConditionReady == nil {
		return
	}
	val := float64(0)
	if ready {
		val = 1
	}
	m.StartupConditionReady.WithLabelValues(name).Set(val)
}

// ObserveStartupDuration records the total startup duration.
func (m *StartupMetrics) ObserveStartupDuration(seconds float64) {
	if m == nil {
		return
	}
	m.StartupDurationSeconds.Observe(seconds)
}

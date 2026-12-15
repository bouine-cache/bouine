package wal

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics holds WAL Prometheus collectors; nil pointers are safe (Inc/Observe/Set are no-ops),
// so ephemeral deployments skip registration entirely. Stable.
type Metrics struct {
	// WriteDuration measures one drainAndSync cycle (batch write + fsync); high values
	// indicate disk I/O pressure.
	WriteDuration prometheus.Histogram
	// WriteQueueDepth is entries buffered in the async channel; near syncChSize means drops soon.
	WriteQueueDepth prometheus.Gauge
	// WriteTotal counts async write attempts including drops (sync-mode writes aren't counted —
	// no drops there); with WALDroppedEntries it yields the drop rate.
	WriteTotal prometheus.Counter
}

// RegisterMetrics creates and registers WAL collectors; a nil registerer returns no-op Metrics.
func RegisterMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return &Metrics{}
	}
	m := &Metrics{
		WriteDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace:                       "bouine",
			Name:                            "wal_write_duration_seconds",
			Help:                            "Wall time of a single WAL drain-and-sync cycle (batch write + fsync). High values indicate disk I/O pressure. Also exposed as a native (sparse-bucket) histogram; the classic _bucket series stay on the wire until a metric_relabel_configs rule drops them (see docs/runbook/native-histogram.md).",
			Buckets:                         []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  80,
			NativeHistogramMinResetDuration: time.Hour,
		}),
		WriteQueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      "wal_write_queue_depth",
			Help:      "Current number of entries buffered in the async WAL sync channel. Near the channel capacity (4096) means drops are imminent.",
		}),
		WriteTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "wal_write_total",
			Help:      "Total WAL write attempts (Enqueue + EnqueueBatch entries, including drops). Drop rate: bouine_wal_dropped_entries_total / bouine_wal_write_total.",
		}),
	}
	reg.MustRegister(m.WriteDuration, m.WriteQueueDepth, m.WriteTotal)
	return m
}

// ObserveWriteDuration records a drain-and-sync cycle; nil-safe.
func (m *Metrics) ObserveWriteDuration(d time.Duration) {
	if m == nil || m.WriteDuration == nil {
		return
	}
	m.WriteDuration.Observe(d.Seconds())
}

// SetQueueDepth sets the async channel depth gauge; nil-safe.
func (m *Metrics) SetQueueDepth(depth int) {
	if m == nil || m.WriteQueueDepth == nil {
		return
	}
	m.WriteQueueDepth.Set(float64(depth))
}

// IncWriteTotal increments the write attempt counter by n; nil-safe.
func (m *Metrics) IncWriteTotal(n int) {
	if m == nil || m.WriteTotal == nil {
		return
	}
	m.WriteTotal.Add(float64(n))
}

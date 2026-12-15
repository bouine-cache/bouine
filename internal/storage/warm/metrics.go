package warm

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics holds warm-tier Prometheus collectors; nil pointers are safe (Inc/Set are no-ops),
// so single-node mode (no warm tier) skips registration. Stable.
type Metrics struct {
	// DiskBytes is the total on-disk size of all warm segment files (live + tombstones +
	// superseded); polled by the engine from Store.DiskBytes().
	DiskBytes prometheus.Gauge
	// MaxBytes is the configured byte budget (0 = unlimited); set once at construction.
	MaxBytes prometheus.Gauge
	// OverBudget counts Put rejections from ErrOverBudget — sustained rate: the tier is full and
	// eviction cannot keep up (everything protected, or the record exceeds the budget).
	OverBudget prometheus.Counter
	// OverBudgetBytes is the current byte overshoot (0 at/under budget) — severity to
	// OverBudget's event count.
	OverBudgetBytes prometheus.Gauge
	// Evictions counts SIEVE evictions; paired with OverBudget shows whether eviction keeps up.
	Evictions prometheus.Counter
	// CompactionTriggered counts Compact() calls (not gated on NeedsCompaction — direct callers
	// like tests/admin increment it regardless).
	CompactionTriggered prometheus.Counter
	// CompactionDuration measures one compaction cycle; high values block request handlers.
	CompactionDuration prometheus.Histogram
	// CompactionBytesReclaimed counts dead bytes reclaimed; efficiency vs CompactionTriggered.
	CompactionBytesReclaimed prometheus.Counter
	// PromotionSkipped counts skipped hot→warm promotions by reason (low_frequency,
	// warm_disabled, budget_full).
	PromotionSkipped *prometheus.CounterVec
	// MmapResidentPageDelta counts the cumulative resident-page increase between polls — NOT
	// page faults (net new residency only). Linux-only; 0 elsewhere.
	MmapResidentPageDelta prometheus.Counter
	// MmapResidentBytes is the estimated resident memory from mmap'd pages — diagnoses RSS
	// overruns mmap causes outside GOMEMLIMIT. Linux-only; 0 elsewhere.
	MmapResidentBytes prometheus.Gauge
}

// RegisterMetrics creates and registers warm-tier metrics; nil registry = no metrics.
func RegisterMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return &Metrics{}
	}
	m := &Metrics{
		DiskBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      "warm_disk_bytes",
			Help:      "Total on-disk size of all warm-tier segment files, including tombstones and superseded entries.",
		}),
		MaxBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      "warm_max_bytes",
			Help:      "Configured warm-tier byte budget (0 = unlimited). Put is rejected with ErrOverBudget when live bytes exceed this limit and eviction cannot free space.",
		}),
		OverBudget: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "warm_over_budget_total",
			Help:      "Warm-tier Put rejections due to ErrOverBudget (either the record exceeds the total budget, or eviction could not free enough space).",
		}),
		OverBudgetBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      "warm_over_budget_bytes",
			Help:      "Current bytes over the warm-tier budget (0 when at or under budget). Complements warm_over_budget_total which counts events but not severity.",
		}),
		Evictions: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "warm_evictions_total",
			Help:      "Warm-tier entries evicted by SIEVE since boot.",
		}),
		CompactionTriggered: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "warm_compaction_triggered_total",
			Help:      "Warm-tier Compact() calls since boot. The production compactLoop only calls Compact when NeedsCompaction is true, but direct callers (tests, admin) increment it regardless.",
		}),
		CompactionDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace:                       "bouine",
			Name:                            "warm_compaction_duration_seconds",
			Help:                            "Wall time of a single warm-tier compaction cycle (Compact or CompactSegment). High values indicate compaction is blocking request handlers. Also exposed as a native (sparse-bucket) histogram; the classic _bucket series stay on the wire until a metric_relabel_configs rule drops them (see docs/runbook/native-histogram.md).",
			Buckets:                         []float64{.01, .05, .1, .25, .5, 1, 2.5, 5, 10},
			NativeHistogramBucketFactor:     1.1,
			NativeHistogramMaxBucketNumber:  80,
			NativeHistogramMinResetDuration: time.Hour,
		}),
		CompactionBytesReclaimed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "warm_compaction_bytes_reclaimed_total",
			Help:      "Dead bytes (tombstones + superseded entries) reclaimed by warm-tier compaction since boot. Measures compaction efficiency.",
		}),
		PromotionSkipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "warm_promotion_skipped_total",
			Help:      "Hot→warm promotions skipped, by reason (low_frequency, warm_disabled, budget_full). Used to validate selective promotion effectiveness.",
		}, []string{"reason"}),
		MmapResidentPageDelta: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "bouine",
			Name:      "warm_mmap_resident_page_delta_total",
			Help:      "Cumulative increase in resident pages from warm-tier mmap'd segments between polls. NOT page faults — measures net new residency (non-zero only when working set grows). Linux-only; always 0 on other platforms.",
		}),
		MmapResidentBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "bouine",
			Name:      "warm_mmap_resident_bytes",
			Help:      "Estimated resident memory from warm-tier mmap'd segment pages. Helps diagnose RSS overruns in hot+warm configurations. Linux-only; always 0 on other platforms.",
		}),
	}
	reg.MustRegister(
		m.DiskBytes, m.MaxBytes, m.OverBudget, m.OverBudgetBytes,
		m.Evictions, m.CompactionTriggered,
		m.CompactionDuration, m.CompactionBytesReclaimed,
		m.PromotionSkipped,
		m.MmapResidentPageDelta, m.MmapResidentBytes,
	)
	return m
}

// IncOverBudget increments the over-budget rejection counter; nil-safe.
func (m *Metrics) IncOverBudget() {
	if m == nil || m.OverBudget == nil {
		return
	}
	m.OverBudget.Inc()
}

// SetOverBudgetBytes sets the bytes-over-budget gauge (0 at/under budget); nil-safe.
func (m *Metrics) SetOverBudgetBytes(bytes int64) {
	if m == nil || m.OverBudgetBytes == nil {
		return
	}
	if bytes < 0 {
		bytes = 0
	}
	m.OverBudgetBytes.Set(float64(bytes))
}

// IncEvictions increments the eviction counter; nil-safe.
func (m *Metrics) IncEvictions() {
	if m == nil || m.Evictions == nil {
		return
	}
	m.Evictions.Inc()
}

// IncCompactionTriggered increments the compaction counter; nil-safe.
func (m *Metrics) IncCompactionTriggered() {
	if m == nil || m.CompactionTriggered == nil {
		return
	}
	m.CompactionTriggered.Inc()
}

// ObserveCompactionDuration records one compaction cycle's wall time; nil-safe.
func (m *Metrics) ObserveCompactionDuration(d time.Duration) {
	if m == nil || m.CompactionDuration == nil {
		return
	}
	m.CompactionDuration.Observe(d.Seconds())
}

// AddCompactionBytesReclaimed adds n bytes reclaimed by a compaction; nil-safe.
func (m *Metrics) AddCompactionBytesReclaimed(n int64) {
	if m == nil || m.CompactionBytesReclaimed == nil {
		return
	}
	m.CompactionBytesReclaimed.Add(float64(n))
}

// IncPromotionSkipped increments the promotion-skipped counter for a reason; nil-safe.
func (m *Metrics) IncPromotionSkipped(reason string) {
	if m == nil || m.PromotionSkipped == nil {
		return
	}
	m.PromotionSkipped.WithLabelValues(reason).Inc()
}

// AddPromotionSkipped adds n to the promotion-skipped counter for a reason; nil-safe.
func (m *Metrics) AddPromotionSkipped(reason string, n int) {
	if m == nil || m.PromotionSkipped == nil || n <= 0 {
		return
	}
	m.PromotionSkipped.WithLabelValues(reason).Add(float64(n))
}

// IncMmapResidentPageDelta adds n to the resident page delta counter; nil-safe.
func (m *Metrics) IncMmapResidentPageDelta(n int64) {
	if m == nil || m.MmapResidentPageDelta == nil {
		return
	}
	m.MmapResidentPageDelta.Add(float64(n))
}

// SetMmapResidentBytes sets the estimated mmap resident bytes gauge; nil-safe.
func (m *Metrics) SetMmapResidentBytes(bytes int64) {
	if m == nil || m.MmapResidentBytes == nil {
		return
	}
	m.MmapResidentBytes.Set(float64(bytes))
}

// SetDiskBytes sets the total on-disk segment size gauge; nil-safe.
func (m *Metrics) SetDiskBytes(bytes int64) {
	if m == nil || m.DiskBytes == nil {
		return
	}
	m.DiskBytes.Set(float64(bytes))
}

// SetMaxBytes sets the configured byte budget gauge; nil-safe.
func (m *Metrics) SetMaxBytes(bytes int64) {
	if m == nil || m.MaxBytes == nil {
		return
	}
	m.MaxBytes.Set(float64(bytes))
}

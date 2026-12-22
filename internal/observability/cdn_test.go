package observability

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newCDNMetrics(t *testing.T, provider string) (*CDNPurgeMetrics, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	m, err := NewCDNPurgeMetrics(reg, provider)
	require.NoError(t, err)
	return m, reg
}

func TestCDNPurgeMetrics_SkippedTotal(t *testing.T) {
	t.Parallel()
	m, _ := newCDNMetrics(t, "fastly")

	assert.Equal(t, int64(0), m.SkippedTotal())
	m.PurgeSkipped.WithLabelValues("unsupported_ban").Inc()
	m.PurgeSkipped.WithLabelValues("unsupported_ban").Inc()
	m.PurgeSkipped.WithLabelValues("unsupported_kind").Add(4)

	assert.Equal(t, int64(6), m.SkippedTotal(), "every reason counts, not a fixed list of them")
}

func TestCDNPurgeMetrics_SkippedTotal_Nil(t *testing.T) {
	t.Parallel()
	var m *CDNPurgeMetrics
	assert.Equal(t, int64(0), m.SkippedTotal())
}

// cloudflareSuffixes are the collector names of the Cloudflare family after their prefix.
var cloudflareSuffixes = []string{
	"purge_total",
	"purge_duration_seconds",
	"purge_skipped_total",
	"batch_flushed_total",
	"batch_deduped_total",
	"batch_flush_error_total",
	"circuit_rejected_total",
	"circuit_state",
	"dlq_enqueued_total",
	"dlq_dropped_total",
	"dlq_retried_total",
	"dlq_expired_total",
	"dlq_depth",
}

// TestCDNPurgeMetrics_CloudflareNamesAreStable pins the collector names of the Cloudflare
// family: dashboards and alerts outside this repository query them.
func TestCDNPurgeMetrics_CloudflareNamesAreStable(t *testing.T) {
	t.Parallel()
	m, reg := newCDNMetrics(t, "cloudflare")
	m.PurgeTotal.WithLabelValues("purge", "ok").Inc()
	m.PurgeDuration.WithLabelValues("purge").Observe(0.05)
	m.PurgeSkipped.WithLabelValues("empty_input").Inc()
	m.BatchFlushed.WithLabelValues("urls").Add(2)
	m.BatchDeduped.WithLabelValues("urls").Inc()
	m.BatchFlushErr.WithLabelValues("urls", "server_error").Inc()
	m.CircuitRejected.Inc()
	m.CircuitState.Set(1)
	m.DLQEnqueued.WithLabelValues("urls").Inc()
	m.DLQDropped.WithLabelValues("urls").Inc()
	m.DLQRetried.WithLabelValues("urls").Inc()
	m.DLQExpired.WithLabelValues("urls").Inc()
	m.DLQDepth.Set(1)

	families, err := reg.Gather()
	require.NoError(t, err)
	var names []string
	for _, family := range families {
		names = append(names, family.GetName())
	}
	want := make([]string, len(cloudflareSuffixes))
	for i, suffix := range cloudflareSuffixes {
		want[i] = "bouine_cloudflare_" + suffix
	}

	assert.ElementsMatch(t, want, names)
}

// TestCDNPurgeMetrics_DurationIsANativeHistogram pins that the purge duration is exposed as a
// sparse-bucket histogram alongside the classic buckets.
func TestCDNPurgeMetrics_DurationIsANativeHistogram(t *testing.T) {
	t.Parallel()
	m, reg := newCDNMetrics(t, "cloudflare")
	m.PurgeDuration.WithLabelValues("purge").Observe(0.05)

	families, err := reg.Gather()
	require.NoError(t, err)
	var found bool
	for _, family := range families {
		if family.GetName() != "bouine_cloudflare_purge_duration_seconds" {
			continue
		}
		found = true
		for _, metric := range family.GetMetric() {
			histogram := metric.GetHistogram()
			assert.Equal(t, int32(3), histogram.GetSchema(), "schema 3 is the 1.1 bucket factor")
			assert.Equal(t, uint64(1), histogram.GetSampleCount())
		}
	}
	assert.True(t, found, "bouine_cloudflare_purge_duration_seconds must be gathered")
}

func TestCDNPurgeMetrics_SecondRegistrationFails(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	_, err := NewCDNPurgeMetrics(reg, "cloudflare")
	require.NoError(t, err)

	_, err = NewCDNPurgeMetrics(reg, "cloudflare")

	require.Error(t, err, "a provider's collectors may be registered once")
}

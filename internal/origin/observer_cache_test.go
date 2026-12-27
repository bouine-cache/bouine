package origin

import (
	"reflect"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stretchr/testify/require"

	"github.com/valyala/fasthttp"
)

// TestPoolFetchMetrics_CachedObservers pins the origin-fetch metrics fast
// path: the per-target observer cache must resolve the SAME canonical
// Prometheus children that WithLabelValues resolves (so no series diverges),
// and real fetches through the pool must still record every request in the
// duration histogram with the active-connections gauge returning to zero —
// the behavior the three WithLabelValues calls per fetch used to provide.
func TestPoolFetchMetrics_CachedObservers(t *testing.T) {
	t.Parallel()

	addr := newSlowOrigin(t, 0)
	reg := prometheus.NewRegistry()
	m := RegisterMetrics(reg)
	p, err := NewPool(PoolConfig{
		Name:                  "cachedobs",
		Targets:               []string{"http://" + addr},
		Logger:                newDiscardLogger(),
		Metrics:               m,
		ResponseHeaderTimeout: 2 * time.Second,
	})
	require.NoError(t, err)
	c := p.FastClient()

	// The cached accessors must be the canonical vec children, not
	// duplicates: same backing object as a direct WithLabelValues call.
	target := p.pick()
	require.NotNil(t, target)
	canonical := m.RequestDuration.WithLabelValues(p.Name, target.addr, "200")
	cached := target.observer(p.Name, "200")
	require.Equal(t,
		reflect.ValueOf(canonical).Pointer(),
		reflect.ValueOf(cached).Pointer(),
		"cached observer must be the canonical WithLabelValues child")
	require.Equal(t,
		reflect.ValueOf(m.ActiveConnections.WithLabelValues(p.Name, target.addr)).Pointer(),
		reflect.ValueOf(target.activeGaugeCached(p.Name)).Pointer(),
		"cached gauge must be the canonical WithLabelValues child")

	// Three real fetches must all land in the histogram, and the gauge must
	// return to zero afterwards (Inc/Dec pairing through the cache).
	for i := 0; i < 3; i++ {
		req := fasthttp.AcquireRequest()
		resp := fasthttp.AcquireResponse()
		req.Header.SetMethod("GET")
		req.SetRequestURI("/x")
		req.SetHost(addr)
		require.NoError(t, c.DoDeadline(req, resp, time.Now().Add(2*time.Second)))
		fasthttp.ReleaseRequest(req)
		fasthttp.ReleaseResponse(resp)
	}

	var fetchCount uint64
	var activeConns float64
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		switch fam.GetName() {
		case "bouine_origin_request_duration_seconds":
			for _, metric := range fam.GetMetric() {
				fetchCount += metric.GetHistogram().GetSampleCount()
			}
		case "bouine_origin_active_connections":
			for _, metric := range fam.GetMetric() {
				activeConns += metric.GetGauge().GetValue()
			}
		}
	}
	require.Equal(t, uint64(3), fetchCount, "every fetch must be observed in the duration histogram")
	require.Equal(t, float64(0), activeConns, "active-connections gauge must return to zero after the fetches")

}

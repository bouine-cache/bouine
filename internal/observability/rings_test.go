package observability

import (
	"context"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequestRing_RecordAndFlush(t *testing.T) {
	t.Parallel()
	r := &RequestRing{}

	r.RecordRequest("HIT", 200, 5)
	r.RecordRequest("HIT", 200, 15)
	r.RecordRequest("MISS", 500, 3)

	r.Flush(time.Now())

	snap := r.Snapshot(1)
	require.Len(t, snap, 1)
	b := snap[0]
	assert.Equal(t, int64(3), b.Requests)
	assert.Equal(t, int64(2), b.Hits)
	assert.Equal(t, int64(1), b.Misses)
	assert.Equal(t, int64(1), b.Errors)
	assert.Equal(t, int64(15), b.P99MS)
	assert.Equal(t, int64(0), r.liveRequests.Load())
}

func TestRequestRing_AllCategories(t *testing.T) {
	t.Parallel()
	r := &RequestRing{}
	r.RecordRequest("HIT", 200, 1)
	r.RecordRequest("MISS", 200, 1)
	r.RecordRequest("STALE", 200, 1)
	r.RecordRequest("BYPASS", 200, 1)
	r.RecordRequest("REVALIDATED", 200, 1)
	r.Flush(time.Now())
	snap := r.Snapshot(1)
	b := snap[0]
	assert.Equal(t, int64(5), b.Requests)
	if b.Hits != 1 || b.Misses != 1 || b.StaleHits != 1 || b.Bypasses != 1 || b.Revalidated != 1 {
		t.Errorf("category counts wrong: %+v", b)
	}
}

func TestRequestRing_SnapshotOrder(t *testing.T) {
	t.Parallel()
	r := &RequestRing{}
	base := time.Now().Truncate(10 * time.Second)

	for i := range 5 {
		r.RecordRequest("MISS", 200, int64(i+1))
		r.Flush(base.Add(time.Duration(i) * 10 * time.Second))
	}

	snap := r.Snapshot(5)
	require.Len(t, snap, 5)
	for i := range 4 {
		if snap[i].Timestamp > snap[i+1].Timestamp {
			t.Errorf("buckets not in ascending order at index %d: %d > %d",
				i, snap[i].Timestamp, snap[i+1].Timestamp)
		}
	}
}

func TestRequestRing_SnapshotWraparound(t *testing.T) {
	t.Parallel()
	r := &RequestRing{}
	now := time.Now()
	for i := range requestBuckets + 10 {
		r.RecordRequest("HIT", 200, 1)
		r.Flush(now.Add(time.Duration(i) * requestBucketSecs * time.Second))
	}
	snap := r.Snapshot(requestBuckets)
	assert.Len(t, snap, requestBuckets)
}

func TestRouteRing_RecordAndFlush(t *testing.T) {
	t.Parallel()
	r := &RouteRing{}
	r.RecordRoute("/api/v1", "HIT", 200, 10, false)
	r.RecordRoute("/api/v1", "HIT", 200, 10, false)
	r.RecordRoute("/api/v1", "MISS", 200, 20, false)
	r.RecordRoute("/static", "HIT", 200, 5, false)
	r.Flush(time.Now())

	stats := r.RouteStats(1)
	byRoute := map[string]RouteStat{}
	for _, s := range stats {
		byRoute[s.Route] = s
	}

	api, ok := byRoute["/api/v1"]
	require.True(t, ok)
	assert.Equal(t, int64(3), api.Requests)
	assert.Equal(t, int64(2), api.Hits)

	st, ok := byRoute["/static"]
	require.True(t, ok)
	if st.HitPct < 99.9 {
		t.Errorf("/static HitPct: want ~100, got %.1f", st.HitPct)
	}
}

// TestRouteRing_CookiedCounter pins the ADR-0054 insight signal: the
// cookied flag flows RecordRoute → Flush → RouteStats and merges
// across summaries, so the cookie-bypass rule can size the cookied
// share per route.
func TestRouteRing_CookiedCounter(t *testing.T) {
	t.Parallel()
	r := &RouteRing{}
	r.RecordRoute("/ssr", "HIT", 200, 10, true)
	r.RecordRoute("/ssr", "MISS", 200, 20, true)
	r.RecordRoute("/ssr", "HIT", 200, 10, false)
	r.RecordRoute("/static", "HIT", 200, 5, false)
	r.Flush(time.Now())

	stats := r.RouteStats(1)
	byRoute := map[string]RouteStat{}
	for _, s := range stats {
		byRoute[s.Route] = s
	}

	ssr, ok := byRoute["/ssr"]
	require.True(t, ok)
	assert.Equal(t, int64(3), ssr.Requests)
	assert.Equal(t, int64(2), ssr.Cookied, "two of three /ssr requests were cookied")

	st, ok := byRoute["/static"]
	require.True(t, ok)
	assert.Equal(t, int64(0), st.Cookied)

	// Cluster merge: summaries sum Cookied per route.
	merged := mergeRouteStatsList([]MetricsSummary{
		{RouteStats: []RouteStat{{Route: "/ssr", Requests: 2, Cookied: 1}}},
		{RouteStats: []RouteStat{{Route: "/ssr", Requests: 3, Cookied: 2}}},
	})
	require.Len(t, merged, 1)
	assert.Equal(t, int64(5), merged[0].Requests)
	assert.Equal(t, int64(3), merged[0].Cookied)
}

func TestRouteRing_Sparkline(t *testing.T) {
	t.Parallel()
	r := &RouteRing{}
	now := time.Now()
	for i := range 10 {
		for range i + 1 {
			r.RecordRoute("/test", "HIT", 200, 10, false)
		}
		r.Flush(now.Add(time.Duration(i) * time.Minute))
	}
	stats := r.RouteStats(30)
	require.NotEmpty(t, stats)
	assert.Len(t, stats[0].Sparkline, sparklinePoints)
}

func TestOpsLogRing_RecordAndSnapshot(t *testing.T) {
	t.Parallel()
	r := &OpsLogRing{}
	r.Record("purge", "https://example.com/foo", "ok")
	r.Record("ban", "^/api/", "ok")

	snap := r.Snapshot(10)
	require.Len(t, snap, 2)
	assert.Equal(t, "purge", snap[0].Op)
	assert.Equal(t, "ban", snap[1].Op)
}

func TestOpsLogRing_Wraparound(t *testing.T) {
	t.Parallel()
	r := &OpsLogRing{}
	for range opsLogCap + 5 {
		r.Record("purge", "url", "ok")
	}
	snap := r.Snapshot(opsLogCap)
	assert.Len(t, snap, opsLogCap)
}

func TestRings_SaveLoad(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "metrics.snap")

	ri := NewRings("node-1")
	ri.Request.RecordRequest("HIT", 200, 10)
	ri.Request.Flush(time.Now())
	ri.Route.RecordRoute("/test", "HIT", 200, 10, false)
	ri.Route.Flush(time.Now())

	err := ri.Save(path)
	require.NoError(t, err, "Save")

	ri2 := NewRings("node-1")
	err = ri2.Load(path)
	require.NoError(t, err, "Load")

	snap := ri2.Request.Snapshot(requestBuckets)
	require.Len(t, snap, requestBuckets)
	var found bool
	for _, b := range snap {
		if b.Requests > 0 {
			assert.Equal(t, int64(1), b.Requests)
			found = true
		}
	}
	assert.True(t, found)
}

func TestRings_LoadMissingFile(t *testing.T) {
	t.Parallel()
	ri := NewRings("node-x")
	err := ri.Load("/tmp/bouine-nonexistent-snap-12345.snap")
	assert.Nil(t, err)
}

func TestMergeSummaries(t *testing.T) {
	t.Parallel()
	now := time.Now()
	a := MetricsSummary{
		NodeName:    "a",
		CollectedAt: now,
		RequestSnap: make([]RequestBucket, requestBuckets),
		RouteStats:  []RouteStat{{Route: "/foo", Requests: 10, Hits: 8}},
	}
	a.RequestSnap[0] = RequestBucket{Requests: 100, Hits: 80, P99MS: 20}

	b := MetricsSummary{
		NodeName:    "b",
		CollectedAt: now,
		RequestSnap: make([]RequestBucket, requestBuckets),
		RouteStats:  []RouteStat{{Route: "/foo", Requests: 5, Hits: 3}},
	}
	b.RequestSnap[0] = RequestBucket{Requests: 50, Hits: 30, P99MS: 50}

	merged := MergeSummaries([]MetricsSummary{a, b})
	assert.Equal(t, int64(150), merged.RequestSnap[0].Requests)
	assert.Equal(t, int64(110), merged.RequestSnap[0].Hits)
	assert.Equal(t, int64(50), merged.RequestSnap[0].P99MS)
	require.Len(t, merged.RouteStats, 1)
	assert.Equal(t, int64(15), merged.RouteStats[0].Requests)
}

func TestMergeSummaries_Empty(t *testing.T) {
	t.Parallel()
	m := MergeSummaries(nil)
	assert.Equal(t, "", m.NodeName)
}

// TestRequestRing_RecordRequestZeroAllocs asserts the hot-path constraint
// from AGENTS.md §7 and exit criterion §6.8: zero allocations per call.
func TestRequestRing_RecordRequestZeroAllocs(t *testing.T) {
	r := &RequestRing{}
	// Warm up once so no lazy initialisation skews the count.
	r.RecordRequest("HIT", 200, 1)
	allocs := testing.AllocsPerRun(200, func() {
		r.RecordRequest("HIT", 200, 5)
	})
	assert.Equal(t, float64(0), allocs)
}

// TestRouteRing_RecordRouteZeroAllocs asserts zero allocations for the
// steady-state path (route already known).
func TestRouteRing_RecordRouteZeroAllocs(t *testing.T) {
	r := &RouteRing{}
	r.RecordRoute("/api/v1", "HIT", 200, 10, false) // seed so LoadOrStore hits fast path
	allocs := testing.AllocsPerRun(200, func() {
		r.RecordRoute("/api/v1", "HIT", 200, 10, false)
	})
	assert.Equal(t, float64(0), allocs)
}

// TestRouteRing_CapEnforced verifies that RecordRoute stops creating new
// route entries after routeRingCap is reached. Defense-in-depth: ring
// entries only ever come from router-set route labels (config-derived);
// the cap guards against future wiring mistakes.
func TestRouteRing_CapEnforced(t *testing.T) {
	t.Parallel()
	r := &RouteRing{}
	// Fill up to the cap.
	for i := range routeRingCap {
		r.RecordRoute("route-"+strconv.Itoa(i), "HIT", 200, 10, false)
	}
	assert.Equal(t, int64(routeRingCap), r.size.Load(),
		"size should equal routeRingCap after filling")

	// These should be silently dropped.
	r.RecordRoute("overflow-1", "HIT", 200, 10, false)
	r.RecordRoute("overflow-2", "HIT", 200, 10, false)

	// size must not have grown beyond the cap (best-effort, single-goroutine
	// so no TOCTOU concern here).
	assert.Equal(t, int64(routeRingCap), r.size.Load(),
		"size must not exceed routeRingCap")

	// Overflow routes must not have been tracked.
	_, ok := r.liveRoutes.Load("overflow-1")
	assert.False(t, ok, "overflow route must not be tracked after cap reached")
}

// BenchmarkRequestRing_RecordRequest measures hot-path throughput and
// is used by the CI bench gate (see Makefile bench target).
func BenchmarkRequestRing_RecordRequest(b *testing.B) {
	r := &RequestRing{}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		r.RecordRequest("HIT", 200, 5)
	}
}

// BenchmarkRouteRing_RecordRoute measures steady-state route recording.
func BenchmarkRouteRing_RecordRoute(b *testing.B) {
	r := &RouteRing{}
	r.RecordRoute("/api", "HIT", 200, 10, false) // seed
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		r.RecordRoute("/api", "HIT", 200, 10, false)
	}
}

func TestLatencyHistogram_Percentile(t *testing.T) {
	var h LatencyHistogram
	got := h.Percentile(0.5)
	require.Equal(t, int64(0), got)
	// 100 requests all in the ≤10ms bucket (index 3, bound 10).
	h[3] = 100
	for _, p := range []float64{0.5, 0.9, 0.99} {
		got := h.Percentile(p)
		require.Equal(t, int64(10), got)
	}
	// Mixed: 90 fast (≤1ms idx0), 10 slow (overflow idx10).
	h = LatencyHistogram{}
	h[0] = 90
	h[latencyHistBuckets-1] = 10
	got = h.Percentile(0.5)
	require.Equal(t, int64(1), got)
	got = h.Percentile(0.99)
	require.Equal(t, LatencyBoundsMs[len(LatencyBoundsMs)-1], got)
}

func TestLatencyBucketIndex(t *testing.T) {
	cases := []struct {
		durMs int64
		want  int
	}{
		{0, 0}, {1, 0}, {2, 1}, {3, 2}, {10, 3}, {11, 4},
		{1000, 9}, {1001, 10}, {2000, 10}, {2001, 11}, {5000, 11}, {5001, 12},
		{10000, 12}, {10001, latencyHistBuckets - 1}, {99999, latencyHistBuckets - 1},
	}
	for _, c := range cases {
		got := latencyBucketIndex(c.durMs)
		require.Equal(t, c.want, got)
	}
}

func TestRequestRing_LatencyHistogramFlush(t *testing.T) {
	r := &RequestRing{}
	r.RecordRequest("HIT", 200, 1)
	r.RecordRequest("HIT", 200, 8)
	r.RecordRequest("MISS", 200, 20000)
	r.Flush(time.Unix(100, 0))
	snap := r.Snapshot(1)
	b := snap[0]
	if b.LatHist[0] != 1 || b.LatHist[3] != 1 || b.LatHist[latencyHistBuckets-1] != 1 {
		t.Fatalf("unexpected latency histogram: %v", b.LatHist)
	}
}

func TestMergeSummaries_LatencyHistogram(t *testing.T) {
	t.Parallel()
	s1 := MetricsSummary{
		NodeName:    "n1",
		RequestSnap: make([]RequestBucket, requestBuckets),
	}
	s1.RequestSnap[0].LatHist[0] = 2
	s1.RequestSnap[0].LatHist[3] = 5
	s1.RequestSnap[0].LatHist[latencyHistBuckets-1] = 1
	last := requestBuckets - 1
	s1.RequestSnap[last].LatHist[1] = 3
	s1.RequestSnap[last].LatHist[5] = 4

	s2 := MetricsSummary{
		NodeName:    "n2",
		RequestSnap: make([]RequestBucket, requestBuckets),
	}
	s2.RequestSnap[0].LatHist[0] = 4
	s2.RequestSnap[0].LatHist[3] = 7
	s2.RequestSnap[0].LatHist[latencyHistBuckets-1] = 2
	s2.RequestSnap[last].LatHist[1] = 6
	s2.RequestSnap[last].LatHist[5] = 8

	merged := MergeSummaries([]MetricsSummary{s1, s2})

	b0 := merged.RequestSnap[0].LatHist
	if b0[0] != 6 || b0[3] != 12 || b0[latencyHistBuckets-1] != 3 {
		t.Fatalf("merged LatHist[0] not summed: got %v", b0)
	}

	bLast := merged.RequestSnap[last].LatHist
	if bLast[1] != 9 || bLast[5] != 12 {
		t.Fatalf("merged LatHist[%d] not summed: got %v", last, bLast)
	}

	for i := range requestBuckets {
		if i != 0 && i != last {
			h := merged.RequestSnap[i].LatHist
			for _, v := range h {
				require.Equal(t, int64(0), v)
			}
		}
	}
}

func TestPeerRing_RecordAndHealth(t *testing.T) {
	t.Parallel()
	r := &PeerRing{}
	r.Record("node1", true)
	r.Record("node1", true)
	r.Record("node1", false)
	r.Record("node2", true)

	health := r.PeerHealth()
	assert.Equal(t, 2, len(health))
	assert.InDelta(t, 66.67, health["node1"], 0.1)
	assert.Equal(t, 100.0, health["node2"])
}

func TestPeerRing_Empty(t *testing.T) {
	t.Parallel()
	r := &PeerRing{}
	health := r.PeerHealth()
	assert.Empty(t, health)
}

func TestURLKey(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "/", urlKey(""))
	assert.Equal(t, "/", urlKey("/"))
	assert.Equal(t, "/api", urlKey("/api"))
	assert.Equal(t, "/api/v1/users", urlKey("/api/v1/users/123"))
	assert.Equal(t, "/api/v1/users", urlKey("/api/v1/users/123?foo=bar"))
}

func TestURLRing_RecordAndStats(t *testing.T) {
	t.Parallel()
	r := &URLRing{}
	r.RecordURL("/api", "api", "HIT")
	r.RecordURL("/api", "api", "MISS")
	r.RecordURL("/api", "api", "HIT")
	r.RecordURL("/static", "static", "HIT")
	stats := r.URLStats()
	assert.NotEmpty(t, stats)
	// Find the /api/v1 entry.
	var apiStat *URLStat
	for i := range stats {
		if stats[i].URL == "/api" {
			apiStat = &stats[i]
			break
		}
	}
	require.NotNil(t, apiStat)
	assert.Equal(t, int64(3), apiStat.Requests)
	assert.Equal(t, int64(2), apiStat.Hits)
	assert.Equal(t, int64(1), apiStat.Misses)
}

func TestURLRing_SampleRate(t *testing.T) {
	t.Parallel()
	r := &URLRing{}
	r.SetSampleRate(2) // 1-in-2
	for i := range 100 {
		r.RecordURL("/test", "test", "HIT")
		_ = i
	}
	stats := r.URLStats()
	// With 1-in-2 sampling, approximately 50 records.
	if len(stats) > 0 {
		assert.LessOrEqual(t, stats[0].Requests, int64(100))
	}
}

// TestURLRing_SampleRateRoundTrip pins the hot-config knob read path
// (`bouine config get url_ring_sample_rate`).
func TestURLRing_SampleRateRoundTrip(t *testing.T) {
	t.Parallel()
	r := &URLRing{}
	assert.Equal(t, 0, r.SampleRate(), "default is record-everything")
	r.SetSampleRate(100)
	assert.Equal(t, 100, r.SampleRate())
	r.SetSampleRate(0)
	assert.Equal(t, 0, r.SampleRate())
}

// TestURLRing_SampleRateConcurrentSetAndRecord exercises the atomic
// sample-rate slot under the race detector: RecordURL on the data
// plane must never observe a torn read while the admin plane swaps
// the rate (the pre-hot-config int64 field was a real data race).
func TestURLRing_SampleRateConcurrentSetAndRecord(t *testing.T) {
	t.Parallel()
	r := &URLRing{}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { // data plane
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				r.RecordURL("/api", "api", "MISS")
			}
		}
	}()
	go func() { // admin plane flipping the hot knob
		defer wg.Done()
		for i := range 200 {
			r.SetSampleRate(i % 7)
		}
		close(stop)
	}()
	wg.Wait()
	assert.LessOrEqual(t, len(r.URLStats()), URLRingCap)
}

func TestURLRing_CapReached(t *testing.T) {
	t.Parallel()
	r := &URLRing{}
	// Fill to cap and beyond — should not panic or grow unbounded.
	for i := range URLRingCap + 100 {
		r.RecordURL("/path/"+strconv.Itoa(i), "test", "HIT")
	}
	stats := r.URLStats()
	assert.LessOrEqual(t, len(stats), URLRingCap)
}

func TestRings_Summary(t *testing.T) {
	t.Parallel()
	ri := NewRings("node1")
	ri.Request.RecordRequest("HIT", 200, 5)
	sum := ri.Summary()
	assert.Equal(t, "node1", sum.NodeName)
	assert.NotEmpty(t, sum.RequestSnap)
}

func TestRings_SaveAndLoad(t *testing.T) {
	t.Parallel()
	ri := NewRings("node1")
	ri.Request.RecordRequest("HIT", 200, 5)
	path := filepath.Join(t.TempDir(), "snapshot")
	require.NoError(t, ri.Save(path))
	// Load into a new Rings.
	ri2 := NewRings("node2")
	require.NoError(t, ri2.Load(path))
}

func TestRings_Load_Nonexistent(t *testing.T) {
	t.Parallel()
	ri := NewRings("node1")
	// Loading a nonexistent file should not error.
	err := ri.Load(filepath.Join(t.TempDir(), "nonexistent"))
	assert.NoError(t, err)
}

func TestRings_Start(t *testing.T) {
	t.Parallel()
	ri := NewRings("node1")
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	ri.Start(ctx, "") // no snapshot path
}

func TestURLRing_TopURLs(t *testing.T) {
	t.Parallel()
	r := &URLRing{}
	var now time.Time
	r.now = func() time.Time { return now }
	for range 5 {
		r.RecordURL("/a/one", "api", "MISS")
	}
	r.RecordURL("/a/one", "api", "STALE")
	r.RecordURL("/b/two", "api", "BYPASS")
	r.RecordURL("/b/two", "api", "REVALIDATED")
	r.RecordURL("/b/two", "api", "MISS")
	r.RecordURL("/c/three", "api", "MISS")

	top := r.TopURLs(2, "")
	require.Len(t, top, 2)
	assert.Equal(t, "/a/one", top[0].Prefix)
	assert.Equal(t, int64(6), top[0].Requests)
	assert.Equal(t, int64(5), top[0].Misses)
	assert.Equal(t, int64(1), top[0].Stale)
	assert.Equal(t, int64(0), top[0].Revalidated)
	assert.Equal(t, int64(0), top[0].Bypass)
	assert.Equal(t, "api", top[0].Route)
	assert.Equal(t, "/b/two", top[1].Prefix)
	assert.Equal(t, int64(1), top[1].Revalidated)
	assert.Equal(t, int64(1), top[1].Bypass)

	// A class filter keeps only prefixes with traffic of that class
	// and sorts by that class's count.
	missTop := r.TopURLs(10, "miss")
	require.Len(t, missTop, 3)
	assert.Equal(t, "/a/one", missTop[0].Prefix)

	bypassTop := r.TopURLs(10, "bypass")
	require.Len(t, bypassTop, 1)
	assert.Equal(t, "/b/two", bypassTop[0].Prefix)

	// Unknown classes match nothing — the admin layer validates
	// before calling, this pins the defensive behavior.
	assert.Empty(t, r.TopURLs(10, "hit"))

	// Tie-break determinism: equal class counts order by total
	// requests, then prefix ascending.
	tie := &URLRing{}
	tie.now = func() time.Time { return now }
	tie.RecordURL("/x/same", "api", "MISS")
	tie.RecordURL("/y/same", "api", "MISS")
	tied := tie.TopURLs(10, "")
	require.Len(t, tied, 2)
	assert.Equal(t, "/x/same", tied[0].Prefix)
	assert.Equal(t, "/y/same", tied[1].Prefix)
}

func TestURLRing_RecentURLs(t *testing.T) {
	t.Parallel()
	r := &URLRing{}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := base
	r.now = func() time.Time { return now }
	for range 10 {
		r.RecordURL("/busy/old", "api", "MISS")
	}
	now = base.Add(time.Hour)
	r.RecordURL("/mid/recent", "api", "MISS")
	now = base.Add(2 * time.Hour)
	r.RecordURL("/new/latest", "api", "MISS")

	recent := r.RecentURLs(3, "")
	require.Len(t, recent, 3)
	// Recency wins over volume: /busy/old has 10 requests but the
	// oldest timestamp.
	assert.Equal(t, "/new/latest", recent[0].Prefix)
	assert.Equal(t, "/mid/recent", recent[1].Prefix)
	assert.Equal(t, "/busy/old", recent[2].Prefix)
	// time.Unix reconstructs in the process zone, so compare instants.
	assert.True(t, recent[0].LastSeen.Equal(base.Add(2*time.Hour)))

	// Same timestamp: more requests first, then prefix ascending.
	tie := &URLRing{}
	tie.now = func() time.Time { return now }
	tie.RecordURL("/a/tie", "api", "MISS")
	tie.RecordURL("/a/tie", "api", "MISS")
	tie.RecordURL("/b/tie", "api", "MISS")
	tied := tie.RecentURLs(10, "")
	require.Len(t, tied, 2)
	assert.Equal(t, "/a/tie", tied[0].Prefix)
	assert.Equal(t, "/b/tie", tied[1].Prefix)

	// The class filter applies to recent too.
	filtered := r.RecentURLs(10, "miss")
	require.Len(t, filtered, 3)
}

func TestURLRing_TopURLs_EmptyPrefixRecorded(t *testing.T) {
	t.Parallel()
	r := &URLRing{}
	r.RecordURL("/", "root", "MISS")
	top := r.TopURLs(10, "")
	require.Len(t, top, 1)
	assert.Equal(t, "/", top[0].Prefix)
	assert.Equal(t, int64(1), top[0].Requests)
}

// TestURLRing_URLStatsCarriesFullBreakdown pins issue #971: URLStats()
// must carry the stale/revalidated/bypass breakdown and LastSeen the
// cluster-mode keys listing renders, not just requests/hits/misses.
func TestURLRing_URLStatsCarriesFullBreakdown(t *testing.T) {
	t.Parallel()
	r := &URLRing{}
	var now time.Time
	r.now = func() time.Time { return now }
	now = time.Unix(1700000000, 0)
	r.RecordURL("/a/one", "api", "MISS")
	r.RecordURL("/a/one", "api", "STALE")
	r.RecordURL("/a/one", "api", "REVALIDATED")
	r.RecordURL("/a/one", "api", "BYPASS")

	stats := r.URLStats()
	require.Len(t, stats, 1)
	st := stats[0]
	assert.Equal(t, "/a/one", st.URL)
	assert.Equal(t, int64(4), st.Requests)
	assert.Equal(t, int64(1), st.Misses)
	assert.Equal(t, int64(1), st.Stale)
	assert.Equal(t, int64(1), st.Revalidated)
	assert.Equal(t, int64(1), st.Bypass)
	assert.Equal(t, now, st.LastSeen)
}

// TestMergeURLStatsList_FullBreakdown pins that the cluster merge sums
// the whole breakdown and takes the max LastSeen (issue #971).
func TestMergeURLStatsList_FullBreakdown(t *testing.T) {
	t.Parallel()
	t1 := time.Unix(1000, 0)
	t2 := time.Unix(2000, 0)
	a := MetricsSummary{URLStats: []URLStat{
		{URL: "/a", Requests: 4, Misses: 3, Stale: 1, LastSeen: t1},
		{URL: "/only-a", Requests: 2, Bypass: 2, LastSeen: t1},
	}}
	b := MetricsSummary{URLStats: []URLStat{
		{URL: "/a", Requests: 5, Misses: 4, Stale: 2, Revalidated: 1, LastSeen: t2},
	}}
	merged := MergeSummaries([]MetricsSummary{a, b})
	byURL := map[string]URLStat{}
	for _, us := range merged.URLStats {
		byURL[us.URL] = us
	}
	require.Len(t, byURL, 2)
	got := byURL["/a"]
	assert.Equal(t, int64(9), got.Requests)
	assert.Equal(t, int64(7), got.Misses)
	assert.Equal(t, int64(3), got.Stale)
	assert.Equal(t, int64(1), got.Revalidated)
	assert.Equal(t, t2, got.LastSeen, "max LastSeen wins")
	assert.Equal(t, int64(2), byURL["/only-a"].Bypass)
}

// TestTopRecentURLStats_Merged pins the cluster-mode listing helpers
// (issue #971): they order/filter merged stats exactly like the ring
// methods do.
func TestTopRecentURLStats_Merged(t *testing.T) {
	t.Parallel()
	t1 := time.Unix(1000, 0)
	t2 := time.Unix(2000, 0)
	stats := []URLStat{
		{URL: "/a", Requests: 6, Misses: 5, Stale: 1, LastSeen: t1},
		{URL: "/b", Requests: 3, Bypass: 3, LastSeen: t2},
	}
	top := TopURLStats(stats, 10, "")
	require.Len(t, top, 2)
	assert.Equal(t, "/a", top[0].Prefix)
	assert.Equal(t, int64(6), top[0].Requests)
	assert.Equal(t, int64(1), top[0].Stale)

	bypass := TopURLStats(stats, 10, "bypass")
	require.Len(t, bypass, 1)
	assert.Equal(t, "/b", bypass[0].Prefix)

	recent := RecentURLStats(stats, 1, "")
	require.Len(t, recent, 1)
	assert.Equal(t, "/b", recent[0].Prefix, "newest lastSeen leads, limited to 1")
	assert.Equal(t, t2, recent[0].LastSeen)
}

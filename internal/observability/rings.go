// rings.go holds the in-memory ring buffers for the dashboard data
// layer. Hot path: only atomic.Add calls. Rings are updated by a
// background goroutine every 10s from live atomic accumulators.

package observability

import (
	"encoding/gob"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
)

// ── Constants ────────────────────────────────────────────────────────

const (
	requestBucketSecs = 10                              // 10-second buckets
	requestBuckets    = 6 * 60 * 60 / requestBucketSecs // 2160 = 6h
	routeBuckets      = 24 * 60                         // 1440 = 24h, 1-min buckets
	sparklinePoints   = 8                               // per-route sparkline width
	opsLogCap         = 100                             // max ops-log entries
	peerBucketSecs    = 30                              // 30-second buckets for the peer health ring
	peerBuckets       = 30 * 60 / peerBucketSecs        // 60 = 30 min
	// latencyHistBuckets is the number of fixed log-scale latency buckets
	// recorded per request window (13 finite bands + 1 overflow).
	latencyHistBuckets = 14
	// routeRingCap is the max number of distinct routes tracked by the
	// RouteRing. Best-effort: a few extra entries may appear under
	// concurrent inserts before the cap is observed (same TOCTOU as
	// URLRing). Entries only ever come from router-set labels
	// (config-derived); the cap is defense-in-depth.
	routeRingCap = 256
)

// LatencyBoundsMs are the inclusive upper bounds (ms) for the first 13
// latency histogram buckets; the 14th bucket captures everything above
// the last bound. Index i holds requests with bound[i-1] < dur <= bound[i].
var LatencyBoundsMs = [latencyHistBuckets - 1]int64{1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2000, 5000, 10000}

// latencyBucketIndex returns the histogram bucket for a duration in ms.
func latencyBucketIndex(durMs int64) int {
	for i, bound := range LatencyBoundsMs {
		if durMs <= bound {
			return i
		}
	}
	return latencyHistBuckets - 1
}

// LatencyHistogram is a summed latency distribution over a window.
type LatencyHistogram [latencyHistBuckets]int64

// Percentile returns the upper bound (ms) of the bucket containing the
// p-th percentile (0..1), or 0 when the histogram is empty. The overflow
// bucket reports the last finite bound (i.e. ">10000ms" → 10000).
func (h LatencyHistogram) Percentile(p float64) int64 {
	var total int64
	for _, c := range h {
		total += c
	}
	if total == 0 {
		return 0
	}
	target := int64(float64(total) * p)
	var cum int64
	for i, c := range h {
		cum += c
		if cum >= target {
			if i >= len(LatencyBoundsMs) {
				return LatencyBoundsMs[len(LatencyBoundsMs)-1]
			}
			return LatencyBoundsMs[i]
		}
	}
	return LatencyBoundsMs[len(LatencyBoundsMs)-1]
}

// Merge adds the counts from other into h element-wise, returning the
// combined histogram. Used to aggregate latency distributions across
// routes that share the same upstream pool.
func (h LatencyHistogram) Merge(other LatencyHistogram) LatencyHistogram {
	var out LatencyHistogram
	for i := range h {
		out[i] = h[i] + other[i]
	}
	return out
}

// ── Request ring ─────────────────────────────────────────────────────

// RequestBucket holds aggregated counters for one time window.
// All five X-Cache categories are tracked so the dashboard can render
// a full cache-breakdown donut.
type RequestBucket struct {
	Requests    int64
	Hits        int64
	Misses      int64
	StaleHits   int64
	Bypasses    int64            // X-Cache: BYPASS
	Revalidated int64            // X-Cache: REVALIDATED
	Errors      int64            // HTTP 5xx
	DurSumMs    int64            // sum of request durations in ms (for avg)
	DurN        int64            // number of samples with duration
	P99MS       int64            // running max latency ms (approximation; superseded by LatHist)
	LatHist     LatencyHistogram // latency distribution for this window
	Timestamp   int64            // unix seconds of window start
}

// RequestRing is a circular buffer of requestBuckets.
// The live* fields are updated by the data-plane hot path via
// atomic.Add and flushed into the ring every requestBucketSecs.
type RequestRing struct {
	mu      sync.RWMutex
	buckets [requestBuckets]RequestBucket
	head    int // next write position

	// live accumulators — updated atomically on the hot path
	liveRequests    atomic.Int64
	liveHits        atomic.Int64
	liveMisses      atomic.Int64
	liveStaleHits   atomic.Int64
	liveBypasses    atomic.Int64
	liveRevalidated atomic.Int64
	liveErrors      atomic.Int64
	liveDurSumMs    atomic.Int64
	liveDurN        atomic.Int64
	liveP99MS       atomic.Int64 // max duration seen since last flush
	liveLatHist     [latencyHistBuckets]atomic.Int64
}

// RecordRequest is called on the hot path for every completed request.
// xCache is the value of the X-Cache response header ("HIT", "MISS",
// "STALE", "BYPASS", "REVALIDATED"). Zero allocations — only atomic adds.
func (r *RequestRing) RecordRequest(xCache string, statusCode int, durMs int64) {
	r.liveRequests.Add(1)
	switch xCache {
	case "HIT":
		r.liveHits.Add(1)
	case "MISS":
		r.liveMisses.Add(1)
	case "STALE":
		r.liveStaleHits.Add(1)
	case "BYPASS":
		r.liveBypasses.Add(1)
	case "REVALIDATED":
		r.liveRevalidated.Add(1)
	}
	if statusCode >= 500 {
		r.liveErrors.Add(1)
	}
	r.liveDurSumMs.Add(durMs)
	r.liveDurN.Add(1)
	r.liveLatHist[latencyBucketIndex(durMs)].Add(1)
	for {
		old := r.liveP99MS.Load()
		if durMs <= old {
			break
		}
		if r.liveP99MS.CompareAndSwap(old, durMs) {
			break
		}
	}
}

// Flush drains the live accumulators into the next ring bucket.
// Called by the background goroutine every requestBucketSecs.
func (r *RequestRing) Flush(now time.Time) {
	b := RequestBucket{
		Requests:    r.liveRequests.Swap(0),
		Hits:        r.liveHits.Swap(0),
		Misses:      r.liveMisses.Swap(0),
		StaleHits:   r.liveStaleHits.Swap(0),
		Bypasses:    r.liveBypasses.Swap(0),
		Revalidated: r.liveRevalidated.Swap(0),
		Errors:      r.liveErrors.Swap(0),
		DurSumMs:    r.liveDurSumMs.Swap(0),
		DurN:        r.liveDurN.Swap(0),
		P99MS:       r.liveP99MS.Swap(0),
		Timestamp:   now.Unix(),
	}
	for i := range r.liveLatHist {
		b.LatHist[i] = r.liveLatHist[i].Swap(0)
	}
	r.mu.Lock()
	r.buckets[r.head] = b
	r.head = (r.head + 1) % requestBuckets
	r.mu.Unlock()
}

// Snapshot returns up to n most-recent buckets, oldest first.
func (r *RequestRing) Snapshot(n int) []RequestBucket {
	if n > requestBuckets {
		n = requestBuckets
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]RequestBucket, n)
	head := r.head
	for i := 0; i < n; i++ {
		idx := (head - n + i + requestBuckets) % requestBuckets
		out[i] = r.buckets[idx]
	}
	return out
}

// ── Route ring ───────────────────────────────────────────────────────

// RouteBucket holds per-route aggregated counters for one minute.
type RouteBucket struct {
	Route    string
	Requests int64
	Hits     int64
	Misses   int64
	Errors   int64 // HTTP 5xx
	// Cookied counts requests carrying a non-empty Cookie header.
	// The signal behind the cookie-bypass insight rule (ADR-0054): a
	// route that stores responses while serving cookied traffic is the
	// personalized-SSR leak shape unless bypass_on_cookie is on.
	Cookied   int64
	LatHist   LatencyHistogram
	Timestamp int64
}

// RouteRing holds per-route 1-minute buckets for the last 24h.
type RouteRing struct {
	// live per-route accumulators
	liveRoutes sync.Map      // string → *routeCounters
	buckets    []RouteBucket // grows as routes are discovered
	// size tracks the number of entries in liveRoutes for best-effort
	// cap enforcement. A few extra entries may appear under concurrent
	// inserts before the cap is observed (TOCTOU, same as URLRing).
	size atomic.Int64
	mu   sync.RWMutex
}

type routeCounters struct {
	requests atomic.Int64
	hits     atomic.Int64
	misses   atomic.Int64
	errors   atomic.Int64
	cookied  atomic.Int64
	latHist  [latencyHistBuckets]atomic.Int64
}

// RecordRoute is called on the hot path.
// xCache is the X-Cache header value; "HIT" increments hits, "MISS" misses.
// statusCode is used to track 5xx errors per route.
// durMs is the request duration in milliseconds, used for per-route latency.
// cookied reports whether the request carried a non-empty Cookie header —
// the insight signal for cookie-bypass coverage (ADR-0054); it does not
// feed Prometheus (no new label; cardinality rules §9).
// New routes are silently dropped once routeRingCap distinct routes are
// tracked (best-effort, same TOCTOU as URLRing).
func (r *RouteRing) RecordRoute(route, xCache string, statusCode int, durMs int64, cookied bool) {
	v, ok := r.liveRoutes.Load(route)
	if !ok {
		if r.size.Load() >= routeRingCap {
			return // cap reached, silently drop
		}
		nc := &routeCounters{}
		v, ok = r.liveRoutes.LoadOrStore(route, nc)
		if !ok {
			r.size.Add(1)
		}
	}
	c := v.(*routeCounters)
	c.requests.Add(1)
	if cookied {
		c.cookied.Add(1)
	}
	switch xCache {
	case "HIT":
		c.hits.Add(1)
	case "MISS":
		c.misses.Add(1)
	}
	if statusCode >= 500 {
		c.errors.Add(1)
	}
	c.latHist[latencyBucketIndex(durMs)].Add(1)
}

// Flush drains live per-route counters into the ring.
func (r *RouteRing) Flush(now time.Time) {
	ts := now.Unix()
	r.liveRoutes.Range(func(k, v any) bool {
		route := k.(string)
		c := v.(*routeCounters)
		b := RouteBucket{
			Route:     route,
			Requests:  c.requests.Swap(0),
			Hits:      c.hits.Swap(0),
			Misses:    c.misses.Swap(0),
			Errors:    c.errors.Swap(0),
			Cookied:   c.cookied.Swap(0),
			Timestamp: ts,
		}
		for i := range c.latHist {
			b.LatHist[i] = c.latHist[i].Swap(0)
		}
		r.mu.Lock()
		r.buckets = append(r.buckets, b)
		// Trim to 24h × routes.
		if len(r.buckets) > routeBuckets*20 {
			r.buckets = r.buckets[len(r.buckets)-routeBuckets*20:]
		}
		r.mu.Unlock()
		return true
	})
}

// RouteStats returns the latest aggregated stats per route over windowBuckets
// minutes, including a sparkline of the most recent sparklinePoints buckets.
func (r *RouteRing) RouteStats(windowBuckets int) []RouteStat {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// Aggregate totals over the window.
	agg := make(map[string]*RouteStat)
	cutoff := max(0, len(r.buckets)-windowBuckets*20)
	for _, b := range r.buckets[cutoff:] {
		s, ok := agg[b.Route]
		if !ok {
			s = &RouteStat{Route: b.Route}
			agg[b.Route] = s
		}
		s.Requests += b.Requests
		s.Hits += b.Hits
		s.Misses += b.Misses
		s.Errors += b.Errors
		s.Cookied += b.Cookied
		s.LatHist = s.LatHist.Merge(b.LatHist)
	}

	// Build sparkline (last sparklinePoints per-minute counts) per route.
	// Walk backwards through all buckets collecting up to sparklinePoints
	// distinct timestamps per route.
	type tsCount struct {
		ts  int64
		req int64
	}
	sparkRaw := make(map[string][]tsCount)
	for i := len(r.buckets) - 1; i >= 0; i-- {
		b := r.buckets[i]
		pts := sparkRaw[b.Route]
		if len(pts) < sparklinePoints {
			sparkRaw[b.Route] = append(pts, tsCount{b.Timestamp, b.Requests})
		}
	}

	out := make([]RouteStat, 0, len(agg))
	for _, s := range agg {
		if s.Requests > 0 {
			s.HitPct = math.Round(float64(s.Hits)/float64(s.Requests)*1000) / 10
		}
		s.P99MS = s.LatHist.Percentile(0.99)
		// Reverse sparkline so oldest-first.
		raw := sparkRaw[s.Route]
		s.Sparkline = make([]int64, sparklinePoints)
		for i, pt := range raw {
			s.Sparkline[sparklinePoints-1-i] = pt.req
		}
		out = append(out, *s)
	}
	return out
}

// RouteStat is the aggregated view of one route over a time window.
type RouteStat struct {
	Route     string
	Sparkline []int64 // last sparklinePoints per-minute request counts
	LatHist   LatencyHistogram
	Requests  int64
	Hits      int64
	Misses    int64
	Errors    int64 // HTTP 5xx
	Cookied   int64 // requests carrying a Cookie header (ADR-0054 signal)
	P99MS     int64
	HitPct    float64 // 0-100
}

// ── Ops log ring ─────────────────────────────────────────────────────

// OpsLogEntry records a single operator invalidation action.
type OpsLogEntry struct {
	Op        string // "purge" | "ban" | "refresh"
	Arg       string // URL or predicate summary
	Result    string // "ok" | error message
	Timestamp int64  // unix seconds
}

// OpsLogRing is a circular buffer of the last opsLogCap operator actions.
// It is safe for concurrent use and never allocates on Record after warm-up.
type OpsLogRing struct {
	entries [opsLogCap]OpsLogEntry
	head    int
	count   int
	mu      sync.Mutex
}

// Record appends an invalidation event to the ring.
func (r *OpsLogRing) Record(op, arg, result string) {
	e := OpsLogEntry{
		Timestamp: time.Now().Unix(),
		Op:        op,
		Arg:       arg,
		Result:    result,
	}
	r.mu.Lock()
	r.entries[r.head] = e
	r.head = (r.head + 1) % opsLogCap
	if r.count < opsLogCap {
		r.count++
	}
	r.mu.Unlock()
}

// Snapshot returns the most recent n entries, oldest first.
func (r *OpsLogRing) Snapshot(n int) []OpsLogEntry {
	if n > opsLogCap {
		n = opsLogCap
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if n > r.count {
		n = r.count
	}
	out := make([]OpsLogEntry, n)
	for i := range n {
		idx := (r.head - n + i + opsLogCap) % opsLogCap
		out[i] = r.entries[idx]
	}
	return out
}

// ── Peer ring ─────────────────────────────────────────────────────────

// PeerBucket records whether a peer was reachable in a 30s window.
type PeerBucket struct {
	NodeName  string
	Timestamp int64
	Reachable bool
}

// PeerRing is a sliding-window ring of peer health snapshots.
// It records one sample per peer per 30s window and retains 30 minutes
// of history (60 buckets per peer).
type PeerRing struct {
	buckets []PeerBucket
	mu      sync.Mutex
}

// Record appends a health sample; old samples beyond peerBuckets are pruned.
func (r *PeerRing) Record(nodeName string, reachable bool) {
	b := PeerBucket{
		Timestamp: time.Now().Truncate(peerBucketSecs * time.Second).Unix(),
		NodeName:  nodeName,
		Reachable: reachable,
	}
	cutoff := b.Timestamp - int64(peerBuckets*peerBucketSecs)
	r.mu.Lock()
	r.buckets = append(r.buckets, b)
	start := 0
	for start < len(r.buckets) && r.buckets[start].Timestamp < cutoff {
		start++
	}
	if start > 0 {
		r.buckets = r.buckets[start:]
	}
	r.mu.Unlock()
}

// PeerHealth returns the uptime percentage (0-100) per node over the
// retention window. Nodes not seen are absent from the map.
func (r *PeerRing) PeerHealth() map[string]float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	total := make(map[string]int, 4)
	reach := make(map[string]int, 4)
	for _, b := range r.buckets {
		total[b.NodeName]++
		if b.Reachable {
			reach[b.NodeName]++
		}
	}
	out := make(map[string]float64, len(total))
	for name, t := range total {
		if t > 0 {
			out[name] = float64(reach[name]) / float64(t) * 100
		}
	}
	return out
}

// ── Rings manager ────────────────────────────────────────────────────

// Rings holds all ring buffers and their background flush goroutine.
type Rings struct {
	Request    *RequestRing
	Route      *RouteRing
	URL        *URLRing
	OpsLog     *OpsLogRing
	Peer       *PeerRing
	HeaderRing *OriginHeaderRing
	NodeName   string
}

// NewRings creates initialised ring buffers.
func NewRings(nodeName string) *Rings {
	return &Rings{
		Request:  &RequestRing{},
		Route:    &RouteRing{},
		URL:      &URLRing{},
		OpsLog:   &OpsLogRing{},
		Peer:     &PeerRing{},
		NodeName: nodeName,
	}
}

// Start launches the background flush goroutine. Blocks until ctx is done.
func (ri *Rings) Start(ctx interface{ Done() <-chan struct{} }, snapshotPath string) {
	reqTicker := time.NewTicker(requestBucketSecs * time.Second)
	snapTicker := time.NewTicker(60 * time.Second)
	defer reqTicker.Stop()
	defer snapTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			if snapshotPath != "" {
				_ = ri.Save(snapshotPath)
			}
			return
		case now := <-reqTicker.C:
			ri.Request.Flush(now)
			ri.Route.Flush(now)
		case <-snapTicker.C:
			if snapshotPath != "" {
				_ = ri.Save(snapshotPath)
			}
		}
	}
}

// ── Snapshot (persistence) ───────────────────────────────────────────

// ringSnapshot is the gob-serialisable form of all rings.
type ringSnapshot struct {
	SavedAt      time.Time
	RouteBucts   []RouteBucket
	RequestBucts [requestBuckets]RequestBucket
	RequestHead  int
}

// Save serialises rings to a file. Called on graceful shutdown and every 60s.
func (ri *Rings) Save(path string) error {
	ri.Request.mu.RLock()
	snap := ringSnapshot{
		SavedAt:      time.Now(),
		RequestHead:  ri.Request.head,
		RequestBucts: ri.Request.buckets,
	}
	ri.Request.mu.RUnlock()
	ri.Route.mu.RLock()
	snap.RouteBucts = make([]RouteBucket, len(ri.Route.buckets))
	copy(snap.RouteBucts, ri.Route.buckets)
	ri.Route.mu.RUnlock()

	f, err := os.CreateTemp(filepath.Dir(path), ".metrics-snap-*")
	if err != nil {
		return fmt.Errorf("rings save: %w", err)
	}
	if err := gob.NewEncoder(f).Encode(snap); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return fmt.Errorf("rings save encode: %w", err)
	}
	_ = f.Close()
	return os.Rename(f.Name(), path)
}

// Load restores rings from a snapshot file if it is < 10 minutes old.
func (ri *Rings) Load(path string) error {
	f, err := os.Open(path) //nolint:gosec // path is derived from operator-configured WarmDir, not user input
	if err != nil {
		return nil // file absent — not an error
	}
	defer func() { _ = f.Close() }()

	var snap ringSnapshot
	if err := gob.NewDecoder(f).Decode(&snap); err != nil {
		return fmt.Errorf("rings load decode: %w", err)
	}
	if time.Since(snap.SavedAt) > 10*time.Minute {
		return nil // stale — ignore
	}

	ri.Request.mu.Lock()
	ri.Request.buckets = snap.RequestBucts
	ri.Request.head = snap.RequestHead
	ri.Request.mu.Unlock()

	ri.Route.mu.Lock()
	ri.Route.buckets = snap.RouteBucts
	ri.Route.mu.Unlock()
	return nil
}

// ── Cluster summary ──────────────────────────────────────────────────

// MetricsSummary is the compact struct returned by /v1/peer/metrics
// and used for fan-out aggregation.
//
//nolint:govet // fieldalignment: snapshot struct on the cold admin/metrics path, not the hit path
type MetricsSummary struct {
	CollectedAt time.Time
	// Last requestBuckets buckets
	RequestSnap []RequestBucket
	// Per-route stats over last 30 min
	RouteStats []RouteStat
	// Per-URL-prefix stats (top-N by request count)
	URLStats []URLStat
	// Store is the node's cumulative store stats (entries/bytes per
	// tier, hits/misses/evictions since boot), added for issue #971 so
	// cluster aggregates can sum the cache section. nil on peers too
	// old to send it; the aggregator decodes with plain json.Unmarshal,
	// so the additive field is wire-safe in both directions.
	Store    *api.Stats
	NodeName string
}

// Summary builds a MetricsSummary from the local rings.
func (ri *Rings) Summary() MetricsSummary {
	return MetricsSummary{
		NodeName:    ri.NodeName,
		CollectedAt: time.Now(),
		RequestSnap: ri.Request.Snapshot(requestBuckets),
		RouteStats:  ri.Route.RouteStats(30),
		URLStats:    ri.URL.URLStats(),
	}
}

// mergeRequestBuckets accumulates per-bucket counters and latency histogram
// bins from all summaries into merged.
func mergeRequestBuckets(merged *MetricsSummary, summaries []MetricsSummary) {
	for _, s := range summaries {
		for i, b := range s.RequestSnap {
			m := &merged.RequestSnap[i]
			m.Requests += b.Requests
			m.Hits += b.Hits
			m.Misses += b.Misses
			m.StaleHits += b.StaleHits
			m.Bypasses += b.Bypasses
			m.Revalidated += b.Revalidated
			m.Errors += b.Errors
			m.DurSumMs += b.DurSumMs
			m.DurN += b.DurN
			if b.P99MS > m.P99MS {
				m.P99MS = b.P99MS
			}
			if b.Timestamp > m.Timestamp {
				m.Timestamp = b.Timestamp
			}
			for j := range b.LatHist {
				m.LatHist[j] += b.LatHist[j]
			}
		}
	}
}

// mergeRouteStatsList sums counters and sparklines for each route across summaries.
func mergeRouteStatsList(summaries []MetricsSummary) []RouteStat {
	routeAgg := make(map[string]*RouteStat)
	for _, s := range summaries {
		for _, rs := range s.RouteStats {
			a, ok := routeAgg[rs.Route]
			if !ok {
				cp := rs
				routeAgg[rs.Route] = &cp
				continue
			}
			a.Requests += rs.Requests
			a.Hits += rs.Hits
			a.Misses += rs.Misses
			a.Cookied += rs.Cookied
			if len(rs.Sparkline) == sparklinePoints {
				if len(a.Sparkline) != sparklinePoints {
					a.Sparkline = make([]int64, sparklinePoints)
				}
				for i := range sparklinePoints {
					a.Sparkline[i] += rs.Sparkline[i]
				}
			}
		}
	}
	out := make([]RouteStat, 0, len(routeAgg))
	for _, a := range routeAgg {
		if a.Requests > 0 {
			a.HitPct = math.Round(float64(a.Hits)/float64(a.Requests)*1000) / 10
		}
		out = append(out, *a)
	}
	return out
}

// mergeURLStatsList sums counters for each URL across summaries, and
// takes the max LastSeen. The stale/revalidated/bypass breakdown feeds
// the cluster-mode keys listing (issue #971): KeysTopEntry renders
// them but a single node's URLStats() used to drop them.
func mergeURLStatsList(summaries []MetricsSummary) []URLStat {
	urlAgg := make(map[string]*URLStat)
	for _, s := range summaries {
		for _, us := range s.URLStats {
			a, ok := urlAgg[us.URL]
			if !ok {
				cp := us
				urlAgg[us.URL] = &cp
				continue
			}
			a.Requests += us.Requests
			a.Hits += us.Hits
			a.Misses += us.Misses
			a.Stale += us.Stale
			a.Revalidated += us.Revalidated
			a.Bypass += us.Bypass
			if us.LastSeen.After(a.LastSeen) {
				a.LastSeen = us.LastSeen
			}
		}
	}
	out := make([]URLStat, 0, len(urlAgg))
	for _, a := range urlAgg {
		if a.Requests > 0 {
			a.HitPct = math.Round(float64(a.Hits)/float64(a.Requests)*1000) / 10
		}
		out = append(out, *a)
	}
	return out
}

// MergeSummaries combines per-node metric snapshots into a single cluster-wide
// summary. Rules:
//   - Counters: sum
//   - Ratios: weighted average
//   - Latency p99: max
//   - Latency histogram: element-wise sum across all peer summaries.
func MergeSummaries(summaries []MetricsSummary) MetricsSummary {
	if len(summaries) == 0 {
		return MetricsSummary{}
	}
	merged := MetricsSummary{
		NodeName:    "cluster",
		CollectedAt: time.Now(),
		RequestSnap: make([]RequestBucket, requestBuckets),
		RouteStats:  nil,
	}
	mergeRequestBuckets(&merged, summaries)
	merged.RouteStats = mergeRouteStatsList(summaries)
	merged.URLStats = mergeURLStatsList(summaries)
	return merged
}

// ── URL ring ──────────────────────────────────────────────────────────

const (
	// URLRingCap is the max distinct URL prefixes tracked. Exported so
	// the admin keys listing (GET /v1/keys/top, issue #816) can bound
	// its limit parameter by the same ceiling.
	URLRingCap    = 512
	urlSuffixSegs = 3 // number of path segments kept as the key
)

// URLStat is the per-URL-prefix cache result summary. The stale /
// revalidated / bypass breakdown and LastSeen back the cluster-merged
// keys listing (issue #971); they are additive wire fields on
// /v1/peer/metrics, decoded leniently by the aggregator.
//
//nolint:govet // fieldalignment: snapshot row on the cold admin/metrics path, not the hit path
type URLStat struct {
	Requests    int64
	Hits        int64
	Misses      int64
	Stale       int64
	Revalidated int64
	Bypass      int64
	HitPct      float64
	URL         string
	Route       string
	// LastSeen is the prefix's most recent recorded request (zero
	// before the first one).
	LastSeen time.Time
}

// urlCounters holds live atomic accumulators for one URL prefix.
type urlCounters struct {
	route       string
	requests    atomic.Int64
	hits        atomic.Int64
	misses      atomic.Int64
	stale       atomic.Int64
	revalidated atomic.Int64
	bypass      atomic.Int64
	// lastSeen is the unix-nano timestamp of the most recent record;
	// 0 until the prefix's first non-HIT request. Backs the recent
	// listing (bouine keys recent, issue #816).
	lastSeen atomic.Int64
}

// URLRing tracks per-URL-prefix hit/miss counters using a fixed-capacity
// sync.Map. When the cap is reached new URLs are silently dropped.
// Zero allocations on the hot path for known URLs (Load fast-path).
type URLRing struct {
	// now supplies the timestamp stamped into lastSeen. Injectable so
	// tests get deterministic recency ordering; nil means time.Now.
	// Read once per recorded (sampled, in-cap) request — never on the
	// sampling fast path.
	now     func() time.Time
	entries sync.Map // urlKey → *urlCounters
	size    atomic.Int64
	// sampleRate controls 1-in-N sampling. 0 = record every call.
	// Atomic so the hot-config surface (bouine config set
	// url_ring_sample_rate) can change it live without stopping the
	// data plane; the RecordURL read is one atomic load, allocation-free.
	sampleRate    atomic.Int64
	sampleCounter atomic.Int64
}

// urlKey returns a stable cache key from a URL path: the first
// urlSuffixSegs non-empty path segments joined with "/", e.g.
// "/api/v1/users/123?foo=bar" → "/api/v1/users".
func urlKey(path string) string {
	return urlKeyBytes([]byte(path))
}

// urlKeyBytes is urlKey over raw bytes: the returned key aliases the
// input when no truncation is needed at the segment boundary... it always
// copies into a string, but only AFTER the caller's sampling gate, so
// sampled-out requests never pay the conversion.
func urlKeyBytes(path []byte) string {
	if len(path) == 0 || (len(path) == 1 && path[0] == '/') {
		return "/"
	}
	segs := 0
	end := 0
	for i := 1; i < len(path); i++ {
		if path[i] == '?' || path[i] == '#' {
			end = i
			break
		}
		if path[i] == '/' {
			segs++
			if segs == urlSuffixSegs {
				end = i
				break
			}
		}
	}
	if end == 0 {
		end = len(path)
	}
	return string(path[:end])
}

// SetSampleRate configures 1-in-N sampling for RecordURL. A rate of
// 100 records 1 in 100 calls; 0 records every call. This reduces
// sync.Map.Load overhead under high miss rates.
func (r *URLRing) SetSampleRate(n int) {
	r.sampleRate.Store(int64(n))
}

// SampleRate returns the current 1-in-N sampling rate (0 = record
// every call). Read by the hot-config surface for reporting.
func (r *URLRing) SampleRate() int {
	return int(r.sampleRate.Load())
}

// SetNowFunc injects a custom time function for the recorded lastSeen
// stamps, so tests get deterministic recency ordering. nil restores
// time.Now.
func (r *URLRing) SetNowFunc(fn func() time.Time) {
	if fn == nil {
		fn = time.Now
	}
	r.now = fn
}

// RecordURL is called on the hot path. Zero allocs for known URLs.
// When sampling is enabled (sampleRate > 0), only 1-in-N calls proceed
// past the atomic counter check — the remaining calls return in ~5 ns.
func (r *URLRing) RecordURL(path, route, xCache string) {
	r.RecordURLBytes([]byte(path), route, xCache)
}

// RecordURLBytes is RecordURL over the raw path bytes: the 1-in-N sampling
// gate runs BEFORE any string conversion, so sampled-out calls never
// allocate. The conversion happens only on the calls that record.
func (r *URLRing) RecordURLBytes(path []byte, route, xCache string) {
	if rate := r.sampleRate.Load(); rate > 0 {
		if r.sampleCounter.Add(1)%rate != 0 {
			return
		}
	}
	key := urlKeyBytes(path)
	v, ok := r.entries.Load(key)
	if !ok {
		if r.size.Load() >= URLRingCap {
			return // cap reached, silently drop
		}
		nc := &urlCounters{route: route}
		v, ok = r.entries.LoadOrStore(key, nc)
		if !ok {
			r.size.Add(1)
			v = nc
		}
	}
	c := v.(*urlCounters)
	c.requests.Add(1)
	switch xCache {
	case "HIT":
		c.hits.Add(1)
	case "MISS":
		c.misses.Add(1)
	case "STALE":
		c.stale.Add(1)
	case "REVALIDATED":
		c.revalidated.Add(1)
	case "BYPASS":
		c.bypass.Add(1)
	}
	if r.now != nil {
		c.lastSeen.Store(r.now().UnixNano())
	} else {
		c.lastSeen.Store(time.Now().UnixNano())
	}
}

// URLStats returns a snapshot of all tracked URLs sorted by request count.
func (r *URLRing) URLStats() []URLStat {
	out := make([]URLStat, 0, 64)
	r.entries.Range(func(k, v any) bool {
		c := v.(*urlCounters)
		reqs := c.requests.Load()
		if reqs == 0 {
			return true
		}
		hits := c.hits.Load()
		stat := URLStat{
			URL:         k.(string),
			Route:       c.route,
			Requests:    reqs,
			Hits:        hits,
			Misses:      c.misses.Load(),
			Stale:       c.stale.Load(),
			Revalidated: c.revalidated.Load(),
			Bypass:      c.bypass.Load(),
			LastSeen:    time.Unix(0, c.lastSeen.Load()),
		}
		if reqs > 0 {
			stat.HitPct = math.Round(float64(hits)/float64(reqs)*1000) / 10
		}
		out = append(out, stat)
		return true
	})
	return out
}

// URLTopStat is one URL prefix in the keys top/recent listing
// (bouine keys top / bouine keys recent, issue #816): the recorded
// request traffic with its cache-result breakdown. The ring records
// non-HIT traffic by design (the data-plane middleware skips HITs
// before calling RecordURL), so this is a request-traffic view of
// what the node is missing on, not a storage inventory.
//
//nolint:govet // fieldalignment: field order mirrors the wire JSON order
type URLTopStat struct {
	Prefix      string
	Route       string
	Requests    int64
	Misses      int64
	Stale       int64
	Revalidated int64
	Bypass      int64
	// LastSeen is the time of the prefix's most recent recorded
	// request (zero before the first one).
	LastSeen time.Time
}

// urlClassCount returns st's counter for a cache-result class.
// Unknown classes match nothing, so a listing filtered by them is
// empty; the admin layer validates the class before calling.
func urlClassCount(st URLTopStat, class string) int64 {
	switch class {
	case "miss":
		return st.Misses
	case "stale":
		return st.Stale
	case "revalidated":
		return st.Revalidated
	case "bypass":
		return st.Bypass
	}
	return 0
}

// urlTopSnapshot collects the recorded prefixes, keeping only those
// with traffic of the requested cache-result class (empty class keeps
// everything).
func (r *URLRing) urlTopSnapshot(class string) []URLTopStat {
	out := make([]URLTopStat, 0, 64)
	r.entries.Range(func(k, v any) bool {
		c := v.(*urlCounters)
		reqs := c.requests.Load()
		if reqs == 0 {
			return true
		}
		st := URLTopStat{
			Prefix:      k.(string),
			Route:       c.route,
			Requests:    reqs,
			Misses:      c.misses.Load(),
			Stale:       c.stale.Load(),
			Revalidated: c.revalidated.Load(),
			Bypass:      c.bypass.Load(),
			LastSeen:    time.Unix(0, c.lastSeen.Load()),
		}
		if class != "" && urlClassCount(st, class) == 0 {
			return true
		}
		out = append(out, st)
		return true
	})
	return out
}

// TopURLs returns up to limit URL prefixes with the most recorded
// requests, optionally filtered to prefixes with traffic of one
// cache-result class ("miss", "stale", "revalidated", "bypass";
// empty keeps all). With a class filter the sort key is that class's
// count. A limit <= 0 returns every recorded prefix. Ties break by
// total requests, then prefix ascending, so the order is
// deterministic.
func (r *URLRing) TopURLs(limit int, class string) []URLTopStat {
	return sortTopURLs(r.urlTopSnapshot(class), limit, class)
}

// RecentURLs returns up to limit URL prefixes ordered by the time of
// their most recent recorded request (newest first), with the same
// cache-result class filter and limit semantics as TopURLs. Ties
// break by total requests, then prefix ascending.
func (r *URLRing) RecentURLs(limit int, class string) []URLTopStat {
	return sortRecentURLs(r.urlTopSnapshot(class), limit)
}

// sortTopURLs applies the top ordering (class count, then requests,
// then prefix) and the limit to a snapshot.
func sortTopURLs(entries []URLTopStat, limit int, class string) []URLTopStat {
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		ka, kb := a.Requests, b.Requests
		if class != "" {
			ka, kb = urlClassCount(a, class), urlClassCount(b, class)
		}
		if ka != kb {
			return ka > kb
		}
		if a.Requests != b.Requests {
			return a.Requests > b.Requests
		}
		return a.Prefix < b.Prefix
	})
	if limit > 0 && len(entries) > limit {
		entries = entries[:limit]
	}
	return entries
}

// sortRecentURLs applies the recent ordering (last-seen desc, then
// requests, then prefix) and the limit to a snapshot.
func sortRecentURLs(entries []URLTopStat, limit int) []URLTopStat {
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if !a.LastSeen.Equal(b.LastSeen) {
			return a.LastSeen.After(b.LastSeen)
		}
		if a.Requests != b.Requests {
			return a.Requests > b.Requests
		}
		return a.Prefix < b.Prefix
	})
	if limit > 0 && len(entries) > limit {
		entries = entries[:limit]
	}
	return entries
}

// urlStatToTopStat converts one merged URLStat into the listing row
// shape. Used by the cluster-mode keys listing (issue #971), which
// sorts merged per-peer stats instead of the local ring.
func urlStatToTopStat(us URLStat) URLTopStat {
	return URLTopStat{
		Prefix:      us.URL,
		Route:       us.Route,
		Requests:    us.Requests,
		Misses:      us.Misses,
		Stale:       us.Stale,
		Revalidated: us.Revalidated,
		Bypass:      us.Bypass,
		LastSeen:    us.LastSeen,
	}
}

// urlStatsTop filters merged stats to one cache-result class (empty
// keeps all) and orders them like TopURLs. The input is not mutated
// beyond sorting its converted copy.
func urlStatsTop(stats []URLStat, limit int, class string) []URLTopStat {
	entries := make([]URLTopStat, 0, len(stats))
	for _, us := range stats {
		e := urlStatToTopStat(us)
		if class != "" && urlClassCount(e, class) == 0 {
			continue
		}
		entries = append(entries, e)
	}
	return sortTopURLs(entries, limit, class)
}

// urlStatsRecent is urlStatsTop's recent-activity counterpart.
func urlStatsRecent(stats []URLStat, limit int, class string) []URLTopStat {
	entries := make([]URLTopStat, 0, len(stats))
	for _, us := range stats {
		e := urlStatToTopStat(us)
		if class != "" && urlClassCount(e, class) == 0 {
			continue
		}
		entries = append(entries, e)
	}
	return sortRecentURLs(entries, limit)
}

// TopURLStats lists merged per-peer URL stats (issue #971 cluster
// mode) with the same ordering, class filter, and limit semantics as
// URLRing.TopURLs.
func TopURLStats(stats []URLStat, limit int, class string) []URLTopStat {
	return urlStatsTop(stats, limit, class)
}

// RecentURLStats lists merged per-peer URL stats by most recent
// activity, same semantics as URLRing.RecentURLs.
func RecentURLStats(stats []URLStat, limit int, class string) []URLTopStat {
	return urlStatsRecent(stats, limit, class)
}

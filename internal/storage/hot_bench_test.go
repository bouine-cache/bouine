package storage

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/testutil/testkey"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

func BenchmarkGate_HotStore_Get_Hit(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("bench-hit"))
	_ = s.Put(context.Background(), k, obj(k, 1024))

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

func BenchmarkHotStore_Get_Miss(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), testkey.Key(0xDEADBEEF))
	}
}

func BenchmarkHotStore_Put(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	hdr := headerMap(header.ContentType, "text/plain")

	b.ResetTimer()
	b.ReportAllocs()
	for i := range b.N {
		k := testkey.Key(uint64(i))
		_ = s.Put(context.Background(), k, &api.Object{
			Key:        k,
			StatusCode: 200,
			Header:     hdr,
			Body:       make([]byte, 1024),
			BodySize:   1024,
			StoredAt:   time.Now(),
			TTL:        time.Minute,
		})
	}
}

func BenchmarkHotStore_Put_Eviction(b *testing.B) {
	// Tight budget forces eviction on every put after warmup.
	s := NewHotStore(HotConfig{MaxBytes: 8192, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()
	// Fill up.
	for i := range 100 {
		k := testkey.Key(uint64(i))
		_ = s.Put(context.Background(), k, obj(k, 512))
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := range b.N {
		k := testkey.Key(uint64(i + 10000))
		_ = s.Put(context.Background(), k, obj(k, 512))
	}
}

func BenchmarkGate_SIEVE_Access(b *testing.B) {
	// Benchmark the SIEVE access path in isolation.
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 1})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("sieve-bench"))
	_ = s.Put(context.Background(), k, obj(k, 64))

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

// BenchmarkGate_Cachaner_Access measures the cachaner hit path in
// isolation. The visited bit is pre-set so every Get takes the RLock
// fast path — the same path as SIEVE. The slow path (freq increment)
// and eviction path are benchmarked in the cachaner package directly
// (BenchmarkGate_Cachaner_EvictBounded). Alloc budget: 0.
func BenchmarkGate_Cachaner_Access(b *testing.B) {
	s := NewHotStore(HotConfig{
		MaxBytes:             256 << 20,
		NumShards:            1,
		HotEvictionAlgorithm: config.EvictionCachaner,
	})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("cachaner-bench"))
	_ = s.Put(context.Background(), k, obj(k, 64))
	// Prime visited bit so subsequent Gets take the fast path.
	_, _, _ = s.Get(context.Background(), k)

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

// BenchmarkHotGet_NoBans_Parallel measures the concurrent hit path with
// no active bans. After the Phase 1 atomic banCount fast path, the global
// bansMu is never taken, so ns/op should stay roughly flat as GOMAXPROCS
// scales. Run with: go test -bench BenchmarkHotGet_NoBans_Parallel -cpu 1,2,4,8
func BenchmarkHotGet_NoBans_Parallel(b *testing.B) {
	const keys = 1024
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	ks := make([]api.Key, keys)
	for i := range ks {
		ks[i] = testkey.Key(uint64(i + 1))
		_ = s.Put(context.Background(), ks[i], obj(ks[i], 1024))
	}
	// Warm the visited bits so every Get takes the RLock fast path.
	for _, k := range ks {
		_, _, _ = s.Get(context.Background(), k)
		_, _, _ = s.Get(context.Background(), k)
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		var i uint64
		for pb.Next() {
			k := ks[i%keys]
			i++
			_, _, _ = s.Get(ctx, k)
		}
	})
}

// BenchmarkHotGet_WithBan_Parallel is the contended baseline: one active
// ban forces matchesActiveBan past the atomic fast path onto the global
// bansMu. Comparing this against the NoBans variant quantifies the lock's
// cost and confirms the fast path removes it when no bans exist.
func BenchmarkHotGet_WithBan_Parallel(b *testing.B) {
	const keys = 1024
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	ks := make([]api.Key, keys)
	for i := range ks {
		ks[i] = testkey.Key(uint64(i + 1))
		_ = s.Put(context.Background(), ks[i], obj(ks[i], 1024))
	}
	for _, k := range ks {
		_, _, _ = s.Get(context.Background(), k)
		_, _, _ = s.Get(context.Background(), k)
	}
	// Register a ban that matches nothing currently cached (objects were
	// stored before this ban's CreatedAt is in the future), so every Get
	// still pays the global-lock cost without evicting the working set.
	_, _ = s.Ban(context.Background(), api.BanExpr{
		PathRegex: "^/never-matches-anything$",
		CreatedAt: time.Now().Add(time.Hour),
	})

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		var i uint64
		for pb.Next() {
			k := ks[i%keys]
			i++
			_, _, _ = s.Get(ctx, k)
		}
	})
}

// BenchmarkGate_HotStore_Get_Hit_Bans pins the hit-path cost while a
// ban list is active (the continuous invalidation-storm case: bans sit
// in the lazy list for banTTL and are evaluated on every hit). The
// literal fast-path keeps this at zero allocations and a handful of
// comparisons per active ban. Alloc budget: 0.
func BenchmarkGate_HotStore_Get_Hit_Bans(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("bench-hit-with-bans"))
	_ = s.Put(context.Background(), k, obj(k, 1024))
	// Register non-matching bans with future CreatedAt so no hit evicts
	// and each Get pays the full ban-list walk.
	for range 8 {
		_, _ = s.Ban(context.Background(), api.BanExpr{
			HostRegex: "nomatch.invalid",
			CreatedAt: time.Now().Add(time.Hour),
		})
	}
	_, _, _ = s.Get(context.Background(), k) // warm the visited bit

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

// BenchmarkHotStore_Ban_Steady measures the ban registration cost once
// scan coalescing absorbs the eager pass (the storm steady state: every
// ban after the first inside the window). The literal host pattern
// avoids regexp compilation on this path.
func BenchmarkHotStore_Ban_Steady(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("bench-hit-ban-storm"))
	_ = s.Put(context.Background(), k, obj(k, 1024))
	// Prime the coalescer so b.Loop iterations exercise the skip path.
	_, _ = s.Ban(context.Background(), api.BanExpr{HostRegex: "prime.invalid"})

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _ = s.Ban(context.Background(), api.BanExpr{HostRegex: "storm.invalid"})
	}
}

// BenchmarkHotStore_Ban_SaturatedList measures ban registration against
// a list pre-filled to banListCap — the production steady state, where
// an external invalidation service registers 100+ surrogate bans/s over a list that sits
// at the cap. The refresh path (re-issued tag) and the evict-append
// path (distinct tag rotating through a fixed set, keeping the list at
// cap) are measured separately.
func BenchmarkHotStore_Ban_SaturatedList(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	for i := range banListCap {
		_, _ = s.Ban(context.Background(), api.BanExpr{SurrogateKey: "fill-" + strconv.Itoa(i)})
	}

	b.Run("refresh", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = s.Ban(context.Background(), api.BanExpr{SurrogateKey: "fill-0"})
		}
	})
	b.Run("evict-append", func(b *testing.B) {
		keys := make([]string, 64)
		for i := range keys {
			keys[i] = "rotate-" + strconv.Itoa(i)
		}
		next := 0
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			_, _ = s.Ban(context.Background(), api.BanExpr{SurrogateKey: keys[next%len(keys)]})
			next++
		}
	})
}

// benchSubjectObj builds an object shaped like production traffic: a
// 16-entry header map and StoredAt two hours in the past, so it is
// SUBJECT to bans issued more recently — the production shape when a
// ban list is active over an existing cache.
func benchSubjectObj(key api.Key, host string, bodySize int) *api.Object {
	o := obj(key, bodySize)
	o.Header.Set(header.XBouineHost, host)
	o.Header.Set(header.XBouinePath, "/some/path")
	for i := range 12 {
		o.Header.Set(fmt.Sprintf("X-Extra-%d", i), "value")
	}
	o.StoredAt = time.Now().Add(-2 * time.Hour)
	return o
}

// benchSeedSubjectBans registers nBans distinct non-matching bans with
// CreatedAt one hour in the past — after the object's StoredAt, so the
// object is subject to every ban and each Get pays the ban check.
// The literal seeds use dot-free patterns (isBanLiteral shape) and
// alternate with anchored-exact escaped-dot hostnames, reflecting the
// production ban forms that classify into the snapshot's fast paths;
// the regex seeds are genuinely opaque (alternation, any-char dots).
func benchSeedSubjectBans(s *HotStore, nBans int, class string) {
	for i := range nBans {
		var pat string
		switch class {
		case "literal":
			if i%2 == 0 {
				pat = "host-" + strconv.Itoa(i) + "-invalidx"
			} else {
				pat = "^host-" + strconv.Itoa(i) + `\.invalid$`
			}
		case "prefix":
			pat = "^host-" + strconv.Itoa(i) + "/"
		default: // opaque regex
			pat = "host-" + strconv.Itoa(i) + `.invalid` // any-char dot, unanchored
		}
		_, _ = s.Ban(context.Background(), api.BanExpr{
			HostRegex: pat,
			CreatedAt: time.Now().Add(-time.Hour),
		})
	}
}

// BenchmarkHotGet_SubjectBans_256 is the continuous invalidation-storm
// baseline: a hit on an object subject to 256 active bans. Before the
// composite ban snapshot this scaled linearly (~4 µs at 256 bans);
// after it the cost is O(1) regardless of ban count.
func BenchmarkHotGet_SubjectBans_256(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("bench-subject-256"))
	_ = s.Put(context.Background(), k, benchSubjectObj(k, "real.example.com", 1024))
	_, _, _ = s.Get(context.Background(), k)
	benchSeedSubjectBans(s, 256, "literal")

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

// BenchmarkHotGet_SubjectBans_4096 is the worst case at the ban-list
// cap: before the composite snapshot ~10 µs (literal bans) to ~23 µs
// (regex bans) per hit per 1k bans; after, O(1).
func BenchmarkHotGet_SubjectBans_4096(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("bench-subject-4096"))
	_ = s.Put(context.Background(), k, benchSubjectObj(k, "real.example.com", 1024))
	_, _, _ = s.Get(context.Background(), k)
	benchSeedSubjectBans(s, banListCap, "literal")

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

// BenchmarkHotGet_SubjectBans_4096_Regex keeps banListCap regex bans
// active: the composite snapshot cannot fully collapse regex bans, but
// the common rejection path still exits after the host/path set checks.
func BenchmarkHotGet_SubjectBans_4096_Regex(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("bench-subject-4096-regex"))
	_ = s.Put(context.Background(), k, benchSubjectObj(k, "real.example.com", 1024))
	_, _, _ = s.Get(context.Background(), k)
	benchSeedSubjectBans(s, banListCap, "opaque")

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

// BenchmarkHotGet_SubjectBans_4096_Surrogate is the tag-invalidation
// shape at the ban-list cap: banListCap distinct surrogate-only bans and
// a subject object carrying non-matching tags. Must be O(1) through the
// surrogate set (issue #871: these used to classify opaque and cost a
// cap-sized predicate walk per hit).
func BenchmarkHotGet_SubjectBans_4096_Surrogate(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("bench-subject-4096-surrogate"))
	// Page-sized body: tag-invalidated objects are typically documents.
	o := benchSubjectObj(k, "tagged.example.com", 16<<10)
	o.SurrogateKeys = []string{"live-tag-a", "live-tag-b", "live-tag-c"}
	_ = s.Put(context.Background(), k, o)
	_, _, _ = s.Get(context.Background(), k)
	for i := range banListCap {
		_, _ = s.Ban(context.Background(), api.BanExpr{
			SurrogateKey: "tag-" + strconv.Itoa(i),
			CreatedAt:    time.Now().Add(-time.Hour),
		})
	}

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

// BenchmarkHotStore_Ban_Eager measures a full eager scan (the spike
// case: first ban outside the coalesce window) against a populated
// store. Not a gate — cost is O(entries) by design.
func BenchmarkHotStore_Ban_Eager(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	for i := range 50_000 {
		k := testkey.Key(uint64(i))
		_ = s.Put(context.Background(), k, obj(k, 256))
	}
	// Coalesce window elapsed between iterations is NOT guaranteed, so
	// reset the coalescer per iteration to force the eager path.
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		s.lastBanScan.Store(0)
		_, _ = s.Ban(context.Background(), api.BanExpr{HostRegex: "scan.invalid"})
	}
}

// BenchmarkHotPut_Overflow drives a working set 1.5x larger than the
// budget so every Put after warmup triggers SIEVE eviction. Tracks the
// cost (and allocs) of the eviction-on-Put critical path targeted by
// Phase 2.
func BenchmarkHotPut_Overflow(b *testing.B) {
	const (
		bodySize    = 1024
		budgetBytes = 4 << 20 // 4 MiB
	)
	s := NewHotStore(HotConfig{MaxBytes: budgetBytes, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	// Pre-fill to the budget so we start in steady-state eviction.
	prefill := (budgetBytes / (bodySize + 256))
	for i := range prefill {
		k := testkey.Key(uint64(i))
		_ = s.Put(context.Background(), k, obj(k, bodySize))
	}

	b.ResetTimer()
	b.ReportAllocs()
	ctx := context.Background()
	for i := range b.N {
		// 1.5x working set: keep churning fresh keys past the budget.
		k := testkey.Key(uint64(i + prefill))
		_ = s.Put(ctx, k, obj(k, bodySize))
	}
}

// BenchmarkHotMixed_80_20 runs an 80% Get / 20% Put workload at ~1.4x
// overflow and reports a p99 latency metric per op. This is the closest
// micro-equivalent of the innerspace memory-pressure load test and is the
// primary gate for the HIT p99 target.
func BenchmarkHotMixed_80_20(b *testing.B) {
	const (
		bodySize    = 1024
		budgetBytes = 4 << 20
		working     = 6000 // ~1.4x the ~4100 objects the budget holds
	)
	s := NewHotStore(HotConfig{MaxBytes: budgetBytes, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	for i := range working {
		k := testkey.Key(uint64(i))
		_ = s.Put(context.Background(), k, obj(k, bodySize))
	}

	var (
		getLatencies = make([]time.Duration, 0, 1<<16)
		mu           atomicAppender
		ctr          atomic.Uint64
	)

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		local := make([]time.Duration, 0, 4096)
		for pb.Next() {
			n := ctr.Add(1)
			k := testkey.Key(uint64(n % working))
			if n%5 == 0 {
				// 20% writes.
				_ = s.Put(ctx, k, obj(k, bodySize))
				continue
			}
			// 80% reads, timed for the p99 distribution.
			start := time.Now()
			_, _, _ = s.Get(ctx, k)
			local = append(local, time.Since(start))
		}
		mu.append(&getLatencies, local)
	})
	b.StopTimer()

	if len(getLatencies) > 0 {
		sort.Slice(getLatencies, func(i, j int) bool {
			return getLatencies[i] < getLatencies[j]
		})
		p := func(q float64) float64 {
			idx := int(float64(len(getLatencies)) * q)
			if idx >= len(getLatencies) {
				idx = len(getLatencies) - 1
			}
			return float64(getLatencies[idx].Nanoseconds())
		}
		b.ReportMetric(p(0.50), "get-p50-ns")
		b.ReportMetric(p(0.99), "get-p99-ns")
		b.ReportMetric(p(0.999), "get-p999-ns")
	}
}

// atomicAppender serialises the merge of per-goroutine latency slices.
type atomicAppender struct {
	mu sync.Mutex
}

func (a *atomicAppender) append(dst *[]time.Duration, src []time.Duration) {
	a.mu.Lock()
	*dst = append(*dst, src...)
	a.mu.Unlock()
}

// BenchmarkHotStore_Get_Parallel_64Shards measures the parallel hit path
// with 64 shards, one key per shard. This isolates shard-level scalability
// under SO_REUSEPORT-style multi-listener contention (each listener goroutine
// hammering a different shard). The high shard count ensures zero cross-shard
// lock contention, so ns/op should scale linearly with GOMAXPROCS.
func BenchmarkHotStore_Get_Parallel_64Shards(b *testing.B) {
	const shards = 64
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: shards})
	defer func() { _ = s.Close(context.Background()) }()
	ks := make([]api.Key, shards)
	for i := range ks {
		ks[i] = testkey.Key(uint64(i + 1))
		_ = s.Put(context.Background(), ks[i], obj(ks[i], 1024))
	}
	for _, k := range ks {
		_, _, _ = s.Get(context.Background(), k)
		_, _, _ = s.Get(context.Background(), k)
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		var i uint64
		for pb.Next() {
			k := ks[i%shards]
			i++
			_, _, _ = s.Get(ctx, k)
		}
	})
}

// BenchmarkHotStore_Ban_SurrogateStorm measures the dominant production
// ban shape: distinct surrogate-key bans against a populated store.
// Option B makes these O(1) (lazy enforcement, no eager scan), so the
// per-ban cost is registration + snapshot rebuild only — compare with
// BenchmarkHotStore_Ban_Eager for the scanned path.
func BenchmarkHotStore_Ban_SurrogateStorm(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	for i := range 50_000 {
		k := testkey.Key(uint64(i))
		_ = s.Put(context.Background(), k, obj(k, 256))
	}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _ = s.Ban(context.Background(), api.BanExpr{
			SurrogateKey: fmt.Sprintf("storm-tag-%d", b.N),
		})
	}
}

// BenchmarkGate_HotStore_KeysBySurrogate_Indexed measures the admin-path
// reverse-index lookup (no scan). Alloc budget: it allocates the result
// slice only; the per-tag set is not copied anymore (lookup copies under
// the read lock, sized to maxKeys).
func BenchmarkGate_HotStore_KeysBySurrogate_Indexed(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	const n = 1000
	for i := 0; i < n; i++ {
		k := testkey.Key(uint64(i))
		o := obj(k, 64)
		o.SurrogateKeys = []string{"bench-tag"}
		_ = s.Put(context.Background(), k, o)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_ = s.KeysBySurrogate(context.Background(), "bench-tag", 100000)
	}
}

// BenchmarkGate_HotStore_KeysBySurrogate_Scan measures the fallback
// shard-parallel scan for an untracked tag. Admin path only, but bounded:
// it must never allocate on the hit path (it never runs there).
func BenchmarkGate_HotStore_KeysBySurrogate_Scan(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	const n = 10000
	for i := 0; i < n; i++ {
		k := testkey.Key(uint64(i))
		o := obj(k, 64)
		o.SurrogateKeys = []string{"other-tag"}
		_ = s.Put(context.Background(), k, o)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_ = s.KeysBySurrogate(context.Background(), "absent-tag", 100000)
	}
}

// BenchmarkGate_HotStore_Put_SurrogateIndexed pins the Put-path cost with
// surrogate keys attached: the inline reverse-index add must not push
// Put over its alloc budget. Alloc budget: 1 (the index set insert may
// allocate the tag's map entry once; steady state is 0 extra per Put
// once the set exists, but the first Put per tag allocates — we measure
// steady state after warmup by pre-creating the tag).
func BenchmarkGate_HotStore_Put_SurrogateIndexed(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 1 << 30, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	hdr := headerMap(header.ContentType, "text/plain")
	// Warm the tag's index entry so steady-state adds allocate nothing.
	wk := testkey.Key(0xFFFFFF)
	_ = s.Put(context.Background(), wk, &api.Object{
		Key: wk, StatusCode: 200, Header: hdr, Body: make([]byte, 1024), BodySize: 1024,
		StoredAt: time.Now(), TTL: time.Minute, SurrogateKeys: []string{"put-bench-tag"},
	})
	b.ResetTimer()
	b.ReportAllocs()
	for i := range b.N {
		k := testkey.Key(uint64(i))
		_ = s.Put(context.Background(), k, &api.Object{
			Key: k, StatusCode: 200, Header: hdr, Body: make([]byte, 1024), BodySize: 1024,
			StoredAt: time.Now(), TTL: time.Minute, SurrogateKeys: []string{"put-bench-tag"},
		})
	}
}

// BenchmarkGate_HotStore_Get_SlabHit measures a hit whose body the slab placed. Eviction recycles
// slab memory under readers, so Get hands out a heap copy in a clone: those two allocations are
// the budget. The store is built through NewHotStoreSimulatedSlab so the path runs on every
// platform.
func BenchmarkGate_HotStore_Get_SlabHit(b *testing.B) {
	s := NewHotStoreSimulatedSlab(HotConfig{MaxBytes: 256 << 20, NumShards: 16})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("bench-slab-hit"))
	_ = s.Put(context.Background(), k, obj(k, 1024))

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

// BenchmarkGate_HotStore_Get_SlabFallbackHit measures a hit on a body the slab could not place
// (above its largest size class). That body stays on the Go heap, which eviction never
// invalidates, so it is served as it is: no copy, as without the slab.
func BenchmarkGate_HotStore_Get_SlabFallbackHit(b *testing.B) {
	s := NewHotStore(HotConfig{MaxBytes: 256 << 20, NumShards: 16, Slab: true})
	defer func() { _ = s.Close(context.Background()) }()
	k := testkey.Hash([]byte("bench-slab-fallback-hit"))
	_ = s.Put(context.Background(), k, obj(k, 1<<20+9))

	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = s.Get(context.Background(), k)
	}
}

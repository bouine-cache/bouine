package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/storage/evictor"
	"github.com/bouine-cache/bouine/internal/storage/warm"
	"github.com/bouine-cache/bouine/internal/testutil/poll"
	"github.com/bouine-cache/bouine/internal/testutil/testkey"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

func obj(key api.Key, bodySize int) *api.Object {
	return &api.Object{
		Key:        key,
		StatusCode: 200,
		Header:     headerMap(header.ContentType, "text/plain"),
		Body:       make([]byte, bodySize),
		BodySize:   int64(bodySize),
		StoredAt:   time.Now(),
		TTL:        time.Minute,
	}
}

func TestHotStore_PutGet(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})

	k := testkey.Hash([]byte("test-key"))
	o := obj(k, 100)

	err := s.Put(context.Background(), k, o)
	require.NoError(t, err, "put")
	got, src, err := s.Get(context.Background(), k)
	require.NoError(t, err, "get")
	require.NotNil(t, got)
	require.Equal(t, 200, got.StatusCode)
	// Put inserts with visited=true (one SIEVE sweep of protection),
	// so the first Get takes the fast path which does not increment
	// Object.Hits (only the slow path does). The hit is counted in
	// stats.hits and windowHits (both atomic), not Object.Hits.
	require.Equal(t, uint64(0), got.Hits)
	require.Equal(t, api.SourceHot, src)
}

func TestHotStore_PutOwnsCallerBody(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})

	k := testkey.Hash([]byte("owns-caller-body"))
	body := []byte("original body bytes")
	o := obj(k, 0)
	o.Body = body
	o.BodySize = int64(len(body))

	err := s.Put(context.Background(), k, o)
	require.NoError(t, err, "put")

	// The caller is free to reuse or mutate its buffers once Put has
	// returned — the cache must own the bytes it serves, otherwise a
	// later Get hands back whatever the caller's slice currently holds.
	copy(body, "MUTATED!!!")

	got, src, err := s.Get(context.Background(), k)
	require.NoError(t, err, "get")
	require.NotNil(t, got)
	require.Equal(t, api.SourceHot, src)
	require.Equal(t, "original body bytes", string(got.Body), "stored body must be cache-owned, not aliased to the caller's slice")
}

func TestHotStore_PutOwnsCallerHeaders(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})

	k := testkey.Hash([]byte("owns-caller-headers"))
	o := obj(k, 16)
	o.Header = headerMap("X-Original", "yes")

	err := s.Put(context.Background(), k, o)
	require.NoError(t, err, "put")

	// Mutating the caller's header map after Put must not change what
	// the cache serves: the serialized response head is built from the
	// stored headers on every hit.
	o.Header.Set("X-Original", "mutated")

	got, _, err := s.Get(context.Background(), k)
	require.NoError(t, err, "get")
	require.NotNil(t, got)
	require.Equal(t, "yes", got.Header.Get("X-Original"), "stored headers must be cache-owned, not aliased to the caller's map")
}

// TestHotStore_Put_VaryResolverBodyDuplicated pins the storage-level fact
// behind the doubled hot-tier RAM of a Vary response. The cache handler
// builds the primary-key Vary resolver as a shallow copy sharing the
// variant's Body slice, but Put deep-copies the body on every store
// (TestHotStore_PutOwnsCallerBody), so the two entries the handler stores
// end up holding two independent copies of the same bytes: the
// handler-side "share the body" alias never reaches storage.
func TestHotStore_Put_VaryResolverBodyDuplicated(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})

	variantKey := testkey.Hash([]byte("vary-dup/variant"))
	primaryKey := testkey.Hash([]byte("vary-dup/primary"))
	body := []byte("<html>the page</html>")
	variant := obj(variantKey, 0)
	variant.Body = body
	variant.BodySize = int64(len(body))

	// The handler's clone shape: resolver aliases the variant's Body slice
	// and differs in Key (and on the slow path, VaryKey).
	resolver := variant.CloneForReturn(variant.Body)
	resolver.Key = primaryKey

	require.NoError(t, s.Put(context.Background(), variantKey, variant))
	require.NoError(t, s.Put(context.Background(), primaryKey, resolver))

	vShard := s.shard(variantKey)
	vShard.mu.RLock()
	storedVariant := vShard.entries[variantKey].obj
	vShard.mu.RUnlock()
	rShard := s.shard(primaryKey)
	rShard.mu.RLock()
	storedResolver := rShard.entries[primaryKey].obj
	rShard.mu.RUnlock()

	require.Equal(t, body, storedVariant.Body)
	require.Equal(t, body, storedResolver.Body, "the resolver entry holds a full byte copy of the variant body")
	//nolint:gosec // test-only pointer identity, no dereference
	require.NotSame(t, unsafe.SliceData(storedVariant.Body), unsafe.SliceData(storedResolver.Body),
		"the two stored entries must not share a backing array")
	//nolint:gosec // test-only pointer identity, no dereference
	require.NotSame(t, unsafe.SliceData(body), unsafe.SliceData(storedVariant.Body),
		"stored bytes must be cache-owned (TestHotStore_PutOwnsCallerBody)")

	stats := s.Stats()
	require.Equal(t, int64(2), stats.HotEntries)
	require.Equal(t, objSize(storedVariant)+objSize(storedResolver), stats.HotBytes,
		"each entry accounts a full body copy — len(body) is charged twice")
	require.GreaterOrEqual(t, stats.HotBytes, int64(2*len(body)),
		"the same page bytes sit in the hot tier twice")
}

func TestHotStore_Miss(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})

	got, src, err := s.Get(context.Background(), testkey.Key(999))
	require.NoError(t, err, "get")
	require.Nil(t, got)
	require.Equal(t, api.Source(""), src)
	st := s.Stats()
	require.Equal(t, int64(1), st.Misses)
}

func TestHotStore_Get_DelegatesToGet(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	k := testkey.Hash([]byte("delegate"))
	o := obj(k, 100)

	err := s.Put(context.Background(), k, o)
	require.NoError(t, err, "put")

	got, _, err := s.Get(context.Background(), k)
	require.NoError(t, err, "Get")
	require.NotNil(t, got)
}

func TestHotStore_Delete(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	k := testkey.Hash([]byte("del"))
	_ = s.Put(context.Background(), k, obj(k, 50))
	_ = s.Delete(context.Background(), k)

	got, _, _ := s.Get(context.Background(), k)
	require.Nil(t, got)
}

func TestHotStore_EvictsOnFull(t *testing.T) {
	t.Parallel()
	// 4 shards, 4096 bytes total = 1024 per shard.
	s := NewHotStore(HotConfig{MaxBytes: 4096, NumShards: 4})

	// Body 460 keeps a single entry (~998 B with the 336 B object
	// struct, ADR-0051) under the 1024 B/shard budget, so the final
	// HotBytes assert is deterministic — overshoot beyond one entry
	// per shard is drained by the ASYNC sweeper and would race the
	// Stats() read. Two entries per shard still exceed the budget,
	// which is what this test exercises.
	for i := range 100 {
		k := testkey.Key(uint64(i))
		_ = s.Put(context.Background(), k, obj(k, 460))
	}

	st := s.Stats()
	require.NotEqual(t, 0, st.Evictions)
	if st.HotBytes > 4096 {
		t.Fatalf("HotBytes = %d, exceeds budget", st.HotBytes)
	}
}

func TestHotStore_ReapExpired_RemovesDeadEntries(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	ctx := context.Background()

	now := time.Now()
	fresh := &api.Object{
		Key:        testkey.Hash([]byte("fresh")),
		StatusCode: 200,
		Header:     headerMap(header.ContentType, "text/plain"),
		Body:       make([]byte, 100),
		BodySize:   100,
		StoredAt:   now,
		TTL:        time.Minute,
	}
	expired := &api.Object{
		Key:                  testkey.Hash([]byte("expired")),
		StatusCode:           200,
		Header:               headerMap(header.ContentType, "text/plain"),
		Body:                 make([]byte, 100),
		BodySize:             100,
		StoredAt:             now.Add(-10 * time.Minute),
		TTL:                  time.Second,
		StaleWhileRevalidate: time.Second,
		StaleIfError:         time.Second,
	}

	_ = s.Put(ctx, fresh.Key, fresh)
	_ = s.Put(ctx, expired.Key, expired)

	before := s.Stats()
	require.Equal(t, int64(2), before.HotEntries)

	s.reapExpired(now)

	after := s.Stats()
	require.Equal(t, int64(1), after.HotEntries)
	got, _, _ := s.Get(ctx, expired.Key)
	require.Nil(t, got)
	got, _, _ = s.Get(ctx, fresh.Key)
	require.NotNil(t, got)
}

func TestHotStore_ReapExpired_KeepsSWRAndSIEEntries(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	ctx := context.Background()

	now := time.Now()
	withinSWR := &api.Object{
		Key:                  testkey.Hash([]byte("swr")),
		StatusCode:           200,
		Header:               headerMap(header.ContentType, "text/plain"),
		Body:                 make([]byte, 100),
		BodySize:             100,
		StoredAt:             now.Add(-5 * time.Second),
		TTL:                  time.Second,
		StaleWhileRevalidate: 30 * time.Second,
	}
	withinSIE := &api.Object{
		Key:          testkey.Hash([]byte("sie")),
		StatusCode:   200,
		Header:       headerMap(header.ContentType, "text/plain"),
		Body:         make([]byte, 100),
		BodySize:     100,
		StoredAt:     now.Add(-5 * time.Second),
		TTL:          time.Second,
		StaleIfError: 30 * time.Second,
	}

	_ = s.Put(ctx, withinSWR.Key, withinSWR)
	_ = s.Put(ctx, withinSIE.Key, withinSIE)

	s.reapExpired(now)

	st := s.Stats()
	require.Equal(t, int64(2), st.HotEntries)
}

// graceObj builds an expired (past TTL+SWR+SIE) graced object.
func graceObj(key string, keepGrace bool, now time.Time) *api.Object {
	return &api.Object{
		Key:        testkey.Hash([]byte(key)),
		StatusCode: 200,
		Header:     headerMap(header.ContentType, "text/plain"),
		Body:       make([]byte, 100),
		BodySize:   100,
		StoredAt:   now.Add(-10 * time.Minute),
		TTL:        time.Second,
		KeepGrace:  keepGrace,
		Pool:       "origin-main",
	}
}

// TestHotStore_ReapExpired_GraceGate pins the stayin_alive grace
// contract on the reaper (ADR-0051): an expired KeepGrace entry is
// removed only when the MayReap gate allows it. A nil gate keeps the
// historical behavior (reap), and the gate is never consulted for
// non-graced entries.
func TestHotStore_ReapExpired_GraceGate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Now()

	tests := []struct {
		name        string
		mayReap     func(obj *api.Object) bool
		wantEntries int64
		wantHolds   int64
	}{
		{
			// DoD 1: origin pool cannot refill — the reaper holds.
			name:        "graced held when gate withholds",
			mayReap:     func(*api.Object) bool { return false },
			wantEntries: 1,
			wantHolds:   1,
		},
		{
			// DoD 2: pool healthy again — reaped on the normal schedule.
			name:        "graced reaped when gate allows",
			mayReap:     func(*api.Object) bool { return true },
			wantEntries: 0,
			wantHolds:   0,
		},
		{
			// W3: nil gate (unwired store) must not pin memory.
			name:        "graced reaped when gate is nil",
			mayReap:     nil,
			wantEntries: 0,
			wantHolds:   0,
		},
		{
			// DoD 3: non-graced entries ignore the gate entirely.
			name: "non-graced reaped regardless of gate",
			mayReap: func(*api.Object) bool {
				return false
			},
			wantEntries: 0,
			wantHolds:   0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			graced := tc.name != "non-graced reaped regardless of gate"
			s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4, ReaperInterval: -1, MayReap: tc.mayReap})
			obj := graceObj("grace-gate", graced, now)
			_ = s.Put(ctx, obj.Key, obj)

			s.reapExpired(now)

			st := s.Stats()
			require.Equal(t, tc.wantEntries, st.HotEntries, "entries after reap")
			require.Equal(t, tc.wantHolds, st.ReaperGraceHolds, "grace holds after reap")
			got, _, _ := s.Get(ctx, obj.Key)
			if tc.wantEntries == 0 {
				require.Nil(t, got)
			} else {
				require.NotNil(t, got, "held graced entry must still serve stale")
			}
		})
	}
}

// TestHotStore_ReapExpired_GraceGateNotConsultedForFreshEntries pins
// that the gate is only consulted for *expired* graced entries: a
// fresh graced object must not reach MayReap at all.
func TestHotStore_ReapExpired_GraceGateNotConsultedForFreshEntries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Now()

	var gateCalls int
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4, ReaperInterval: -1,
		MayReap: func(*api.Object) bool {
			gateCalls++
			return false
		}})
	obj := &api.Object{
		Key:       testkey.Hash([]byte("fresh-graced")),
		Header:    headerMap(header.ContentType, "text/plain"),
		Body:      make([]byte, 100),
		BodySize:  100,
		StoredAt:  now,
		TTL:       time.Minute,
		KeepGrace: true,
		Pool:      "origin-main",
	}
	_ = s.Put(ctx, obj.Key, obj)

	s.reapExpired(now)

	require.Equal(t, 0, gateCalls, "MayReap must not be consulted for fresh entries")
	require.Equal(t, int64(1), s.Stats().HotEntries)
}

func TestObjSize_AccountsForHeaders(t *testing.T) {
	t.Parallel()
	smallHeaders := headerMap(header.XBouinePath, "/a")
	bigHeaders := header.NewMap(0)
	for i := range 20 {
		bigHeaders.Set(fmt.Sprintf("X-H%d", i), strings.Repeat("v", 100))
	}

	bodyLen := int64(100)
	objSmall := &api.Object{Body: make([]byte, bodyLen), Header: smallHeaders}
	objBig := &api.Object{Body: make([]byte, bodyLen), Header: bigHeaders}

	sizeSmall := objSize(objSmall)
	sizeBig := objSize(objBig)

	if sizeSmall <= bodyLen {
		t.Fatalf("sizeSmall = %d, expected > bodyLen (%d) — overhead not counted",
			sizeSmall, bodyLen)
	}
	if sizeBig <= sizeSmall+bodyLen {
		t.Fatalf("sizeBig = %d, sizeSmall = %d — header bytes not accounted for",
			sizeBig, sizeSmall)
	}
}

func TestObjSize_StructSizeConstantsNotDrifted(t *testing.T) {
	t.Parallel()
	want := int64(unsafe.Sizeof(api.Object{}))
	assert.Equal(t, want, objectStructSize)
	want = int64(unsafe.Sizeof(hotEntry{}))
	assert.Equal(t, want, hotEntrySize)
	want = int64(unsafe.Sizeof(evictor.Entry[api.Key]{}))
	assert.Equal(t, want, sieveEntrySize)
}

func TestObjSize_MapOverheadConstant(t *testing.T) {
	t.Parallel()
	// 8-slot bucket = 208 B at load factor 6.5 (16B keys) → ~32 B/entry.
	// The hmap struct header (~96 B) is negligible at 1M+ entries.
	assert.Equal(t, int64(32), mapPerEntryOverhead)
}

func TestObjSize_OrphanedValuesCounted(t *testing.T) {
	t.Parallel()
	hdr := headerMap("Content-Type", "text/html", "Set-Cookie", "session=abc", "X-Custom", "value1")
	hdr.Del("Set-Cookie")

	obj := &api.Object{
		Body:   []byte("hello"),
		Header: hdr,
	}
	size := objSize(obj)

	// Build a version without the orphan for comparison.
	hdrClean := headerMap("Content-Type", "text/html", "X-Custom", "value1")
	objClean := &api.Object{
		Body:   []byte("hello"),
		Header: hdrClean,
	}
	sizeClean := objSize(objClean)

	// The orphaned object should be larger because it counts the
	// orphaned value slot's string header (16 B) and data bytes
	// (len("session=abc") = 11).
	if size <= sizeClean {
		t.Fatalf("orphaned size = %d, clean size = %d — orphaned value not counted",
			size, sizeClean)
	}
	delta := size - sizeClean
	// Expected delta: headerValueHeader(16) + len("session=abc")(11) = 27.
	assert.Equal(t, int64(27), delta)
}

func TestObjSize_ExactValue(t *testing.T) {
	t.Parallel()
	hdr := headerMap("Content-Type", "text/html", "X-Custom", "val")
	obj := &api.Object{
		Body:          []byte("hello"),
		Header:        hdr,
		VaryKey:       "V1",
		ETag:          "E1",
		CacheControl:  "public",
		SurrogateKeys: []string{"s1", "s2"},
	}

	// Pin every component:
	// body: 5
	// objectStructSize: 352 (PairedKey, ADR-0068), hotEntrySize: 32, sieveEntrySize: 40, mapPerEntryOverhead: 32
	// headerEntriesSlice: 24, headerValuesSlice: 24
	// headerEntrySize * 2: 48
	// headerValueHeader * 2: 32
	// valueBytes: len("text/html") + len("val") = 9 + 3 = 12
	// VaryKey: 2, ETag: 2, CacheControl: 6
	// SurrogateKeys: 2 + 2 = 4
	want := int64(5) + 352 + 32 + 40 + 32 +
		24 + 24 + 48 + 32 + 12 +
		2 + 2 + 6 + 4
	got := objSize(obj)
	assert.Equal(t, want, got)
}

func TestHotStore_EvictionFiresWithLargeHeaders(t *testing.T) {
	t.Parallel()
	const budget = 1 << 16 // 64 KiB
	s := NewHotStore(HotConfig{MaxBytes: budget, NumShards: 4})
	ctx := context.Background()

	hdr := header.NewMap(0)
	for i := range 20 {
		hdr.Set(fmt.Sprintf("X-H%d", i), strings.Repeat("v", 200))
	}

	for i := range 500 {
		k := testkey.Key(uint64(i))
		_ = s.Put(ctx, k, &api.Object{
			Key:        k,
			StatusCode: 200,
			Header:     hdr,
			Body:       make([]byte, 64),
			BodySize:   64,
			StoredAt:   time.Now(),
			TTL:        time.Minute,
		})
	}

	st := s.Stats()
	require.NotEqual(t, 0, st.Evictions)
	overshoot := int64(budget * 11 / 10) // 10% transient overshoot bound
	if st.HotBytes > overshoot {
		t.Fatalf("HotBytes = %d, exceeds overshoot bound %d", st.HotBytes, overshoot)
	}
}

func TestHotStore_Replace(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	k := testkey.Hash([]byte("replace"))

	_ = s.Put(context.Background(), k, obj(k, 100))
	_ = s.Put(context.Background(), k, obj(k, 200))

	got, _, _ := s.Get(context.Background(), k)
	require.NotNil(t, got)
	require.Equal(t, int64(200), got.BodySize)
	st := s.Stats()
	require.Equal(t, int64(1), st.HotEntries)
}

func TestHotStore_ConcurrentAccess(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 8})
	var wg sync.WaitGroup

	for g := range 8 {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := range 1000 {
				k := testkey.Key(uint64(base*1000 + i))
				_ = s.Put(context.Background(), k, obj(k, 64))
				_, _, _ = s.Get(context.Background(), k)
			}
		}(g)
	}
	wg.Wait()

	st := s.Stats()
	require.NotEqual(t, 0, st.Hits)
}

func TestHotStore_Stats(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	k := testkey.Hash([]byte("stats"))
	_ = s.Put(context.Background(), k, obj(k, 50))
	_, _, _ = s.Get(context.Background(), k)
	_, _, _ = s.Get(context.Background(), testkey.Key(12345)) // miss

	st := s.Stats()
	require.Equal(t, int64(1), st.HotEntries)
	require.Equal(t, int64(1), st.Hits)
	require.Equal(t, int64(1), st.Misses)
}

// TestHotStore_StatsAggregatesAcrossShards verifies that per-shard counters
// are correctly summed by Stats(). Keys are chosen to land on different
// shards, and concurrent Gets exercise the per-shard atomic increments.
func TestHotStore_StatsAggregatesAcrossShards(t *testing.T) {
	t.Parallel()
	const numShards = 16
	s := NewHotStore(HotConfig{MaxBytes: 1 << 30, NumShards: numShards})
	defer func() { _ = s.Close(context.Background()) }()

	// Put one entry per shard by finding keys that hash to each shard.
	keysByShard := make([][]api.Key, numShards)
	for i := range 10000 {
		k := testkey.Key(uint64(i + 1))
		shardIdx := int(k.Hash64() & s.mask)
		if len(keysByShard[shardIdx]) < 4 {
			keysByShard[shardIdx] = append(keysByShard[shardIdx], k)
			_ = s.Put(context.Background(), k, obj(k, 64))
		}
	}

	// Verify every shard got at least one key.
	for i := range numShards {
		require.NotEmpty(t, keysByShard[i], "shard %d has no keys", i)
	}

	// Each key: 3 hits + 1 miss (different key on same shard).
	const hitsPerKey = 3
	var wg sync.WaitGroup
	for shardIdx := range numShards {
		for _, k := range keysByShard[shardIdx] {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range hitsPerKey {
					_, _, _ = s.Get(context.Background(), k)
				}
				// One miss per shard using a key that's not stored.
				_, _, _ = s.Get(context.Background(), testkey.Key(uint64(999999+shardIdx)))
			}()
		}
	}
	wg.Wait()

	st := s.Stats()
	totalKeys := 0
	for shardIdx := range numShards {
		totalKeys += len(keysByShard[shardIdx])
	}
	expectedHits := int64(totalKeys * hitsPerKey)
	// Each goroutine does one miss; total goroutines = totalKeys.
	// But the first Get on each key may take the slow path (visited bit),
	// which still counts as a hit. The miss key is truly absent.
	expectedMisses := int64(totalKeys)

	require.Equal(t, expectedHits, st.Hits, "hits aggregated across shards")
	require.Equal(t, expectedMisses, st.Misses, "misses aggregated across shards")
	require.Equal(t, int64(totalKeys), st.HotEntries)
}

// TestHotStore_StatsEvictionsAggregated verifies eviction counters are
// correctly aggregated across shards after inline eviction.
func TestHotStore_StatsEvictionsAggregated(t *testing.T) {
	t.Parallel()
	// Tight budget forces eviction on every put after warmup.
	s := NewHotStore(HotConfig{MaxBytes: 8192, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	// Fill well past budget to trigger evictions on multiple shards.
	for i := range 500 {
		k := testkey.Key(uint64(i + 1))
		_ = s.Put(context.Background(), k, obj(k, 512))
	}

	st := s.Stats()
	require.NotEqual(t, int64(0), st.Evictions, "evictions should be non-zero after overflow")

	// Evictions must equal the per-shard sum — verify by checking consistency
	// between two consecutive Stats() calls (no operations between them).
	st2 := s.Stats()
	require.Equal(t, st.Evictions, st2.Evictions, "Stats() must be consistent when idle")
	require.Equal(t, st.Hits, st2.Hits)
	require.Equal(t, st.Misses, st2.Misses)
}

func TestKeyHash_Deterministic(t *testing.T) {
	t.Parallel()
	a := testkey.Hash([]byte("hello"))
	b := testkey.Hash([]byte("hello"))
	require.Equal(t, b, a)
	c := testkey.Hash([]byte("world"))
	require.NotEqual(t, c, a)
}

func TestHotStore_SetBacked(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})

	k := testkey.Hash([]byte("warm-key"))
	o := obj(k, 512)
	err := s.Put(context.Background(), k, o)
	require.NoError(t, err)

	s.SetBacked(k)

	sh := &s.shards[k.Hash64()&s.mask]
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	if e, ok := sh.entries[k]; !ok || !e.hasBackup {
		t.Fatal("expected entry to be marked hasBackup after SetBacked")
	}
	require.Equal(t, int64(1), sh.backedCount)
}

func TestHotStore_EvictPreferBacked(t *testing.T) {
	t.Parallel()
	// Single shard, 2 KiB budget. Each object is 1280 bytes (1024 body +
	// 256 overhead), so the budget holds 1 entry; the 2nd Put forces
	// eviction.
	s := NewHotStore(HotConfig{MaxBytes: 2 << 10, NumShards: 1})
	ctx := context.Background()

	k1 := testkey.Hash([]byte("a"))
	k2 := testkey.Hash([]byte("b"))
	_ = s.Put(ctx, k1, obj(k1, 1024))

	// Mark k1 as backed before k2 arrives.
	s.SetBacked(k1)

	// k2 triggers eviction. k1 (backed) should be evicted, not k2.
	_ = s.Put(ctx, k2, obj(k2, 1024))

	got, _, _ := s.Get(ctx, k1)
	assert.Nil(t, got)
	got, _, _ = s.Get(ctx, k2)
	assert.NotNil(t, got)
}

func TestHotStore_EvictPreferBacked_SkipPath_ReinsertWithVisited(t *testing.T) {
	t.Parallel()
	// This test exercises the hot-only skip branch in evictPreferBacked
	// and proves that the MarkVisited after re-insert is load-bearing.
	//
	// When EvictBounded returns a hot-only entry (hasBackup=false), the
	// entry is re-inserted at the head via Access + MarkVisited.
	// Access pulls a fresh entry from the pool (Reset clears visited to
	// false), so without MarkVisited the re-inserted entry is in the
	// MOST evictable state and gets evicted on the very next sweep —
	// defeating the "second chance" semantic.
	//
	// With visited=true on insert (#484), all freshly inserted entries
	// get one SIEVE sweep of protection. To isolate the re-insert
	// MarkVisited, we ClearVisited on k1, k2, and k3 after their
	// respective inserts, restoring the pre-#484 visited=false insert
	// state. This ensures only the re-insert MarkVisited (not the
	// insert MarkVisited) provides k1's second chance.
	//
	// Scenario (single shard, 3 KiB budget, obj ~1498 B → 2 fit):
	//  1. Insert k1 (hot-only), k2 (backed). ClearVisited both. SetBacked(k2).
	//  2. Insert k3 → first eviction: k1 (tail, visited=false) is swept,
	//     re-inserted at head via Access + MarkVisited (visited=true).
	//     k2 (backed, visited=false) then evicted. List: k3 → k1.
	//     k1.visited=true (from re-insert MarkVisited).
	//  3. ClearVisited k3 → k3.visited=false (isolate re-insert MarkVisited).
	//  4. Insert k4 → second eviction: k1 (visited=true) gets a second
	//     chance (visited cleared, not evicted); k3 (visited=false) evicted.
	//     WITHOUT MarkVisited: k1 (visited=false) evicted immediately.
	//
	// No Get() calls between evictions — Get marks visited and would
	// contaminate the state under test.
	s := NewHotStore(HotConfig{MaxBytes: 4 << 10, NumShards: 1})
	ctx := context.Background()

	k1 := testkey.Hash([]byte("hot"))
	k2 := testkey.Hash([]byte("backed"))
	_ = s.Put(ctx, k1, obj(k1, 1024))
	_ = s.Put(ctx, k2, obj(k2, 1024))
	s.SetBacked(k2)

	// Reset visited bits on k1 and k2 so the first eviction sweep sees
	// them in the old visited=false insert state. Without this, the
	// visited=true from insert (#484) would give both entries a free
	// pass on the first sweep, changing the eviction order and
	// obscuring the re-insert MarkVisited behavior under test.
	shard := &s.shards[0]
	shard.mu.Lock()
	shard.entries[k1].entry.ClearVisited()
	shard.entries[k2].entry.ClearVisited()
	shard.mu.Unlock()

	// First eviction: k1 (visited=false) is swept and re-inserted at
	// head via Access + MarkVisited (visited=true). k2 (backed,
	// visited=false) is then evicted. List: k3 → k1.
	k3 := testkey.Hash([]byte("k3"))
	_ = s.Put(ctx, k3, obj(k3, 1024))

	// Reset k3's visited bit so the second eviction sees k3 in the old
	// visited=false insert state. This ensures k3 is immediately
	// evictable, so k1 (protected by re-insert MarkVisited) survives
	// and k3 is evicted — proving the re-insert MarkVisited is
	// load-bearing.
	shard.mu.Lock()
	shard.entries[k3].entry.ClearVisited()
	shard.mu.Unlock()

	// Second eviction: k1 (visited=true from re-insert) gets a second
	// chance; k3 (visited=false) is evicted.
	k4 := testkey.Hash([]byte("k4"))
	_ = s.Put(ctx, k4, obj(k4, 1024))

	// Assertions after all evictions (no Get between evictions).
	got, _, _ := s.Get(ctx, k1)
	assert.NotNil(t, got, "k1 must survive all evictions — MarkVisited on re-insert gave it a second chance")
	got, _, _ = s.Get(ctx, k2)
	assert.Nil(t, got, "k2 (backed) must be evicted in first sweep")
	got, _, _ = s.Get(ctx, k3)
	assert.Nil(t, got, "k3 must be evicted in second sweep")
	got, _, _ = s.Get(ctx, k4)
	assert.NotNil(t, got, "k4 must be present")
}

func TestHotStore_EvictFallbackNoBacked(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 4 << 10, NumShards: 1})
	ctx := context.Background()

	k1 := testkey.Hash([]byte("x"))
	k2 := testkey.Hash([]byte("y"))
	_ = s.Put(ctx, k1, obj(k1, 1000))
	_ = s.Put(ctx, k2, obj(k2, 1000))

	k3 := testkey.Hash([]byte("z"))
	err := s.Put(ctx, k3, obj(k3, 1000))
	require.NoError(t, err)

	// k3 must have been inserted (eviction loop allowed it).
	_, _, err = s.Get(ctx, k3)
	require.Nil(t, err)
}

func TestHotStore_BackedCountConsistency(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	ctx := context.Background()

	k := testkey.Hash([]byte("consistency"))
	_ = s.Put(ctx, k, obj(k, 100))
	s.SetBacked(k)

	// Overwrite with new entry; backed status resets.
	_ = s.Put(ctx, k, obj(k, 200))
	s.SetBacked(k)

	sh := &s.shards[k.Hash64()&s.mask]
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	if e, ok := sh.entries[k]; !ok || !e.hasBackup {
		t.Fatal("entry should have hasBackup after re-marking")
	}
	require.Equal(t, int64(1), sh.backedCount)
}

// TestHotOverflowLatency validates that under 1.5× working-set overflow,
// the HIT p99 stays below 5 ms and the store does not grow beyond
// maxBytes × 1.1 (transient overshoot bound).
//
// The test runs 30 s of concurrent 80% Get / 20% Put at 1.5× overflow
// using GOMAXPROCS goroutines, then checks the p99 latency histogram and
// RSS-equivalent (s.bytes) for all shards.
func TestHotOverflowLatency(t *testing.T) {
	t.Parallel()

	const (
		bodySize    = 1024
		budgetBytes = 8 << 20 // 8 MiB — small enough to overflow fast
		duration    = 5 * time.Second
		// p99 budget is generous (50 ms) to absorb CI scheduler noise and
		// GC pauses. The test's primary value is the byte-overflow bound
		// below; the latency gate catches gross regressions only.
		p99Budget = 50 * time.Millisecond
	)
	// 1.5× working set: ~1.5 × (budgetBytes / (bodySize+256)) unique keys
	perShardMax := int64(budgetBytes) / int64(runtime.NumCPU())
	approxCap := int(perShardMax / int64(bodySize+256))
	working := approxCap*runtime.NumCPU()*3/2 + 1

	s := NewHotStore(HotConfig{MaxBytes: budgetBytes})
	defer func() { _ = s.Close(context.Background()) }()

	// Pre-fill to capacity.
	for i := range approxCap * runtime.NumCPU() {
		k := testkey.Key(uint64(i))
		_ = s.Put(context.Background(), k, obj(k, bodySize))
	}

	var (
		latencies []time.Duration
		mu        sync.Mutex
		ctr       atomic.Uint64
		stop      atomic.Bool
		wg        sync.WaitGroup
	)

	workers := runtime.NumCPU()
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			local := make([]time.Duration, 0, 1024)
			for !stop.Load() {
				n := ctr.Add(1)
				k := testkey.Key(n % uint64(working))
				if n%5 == 0 {
					_ = s.Put(ctx, k, obj(k, bodySize))
					continue
				}
				start := time.Now()
				_, _, _ = s.Get(ctx, k)
				local = append(local, time.Since(start))
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		}()
	}

	// Run the load for a fixed window. A timer stops the workers after
	// the duration; the main goroutine waits via wg.Wait instead of sleeping.
	time.AfterFunc(duration, func() { stop.Store(true) })
	wg.Wait()

	// p99 latency gate.
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	if len(latencies) > 0 {
		p99idx := int(float64(len(latencies)) * 0.99)
		p99 := latencies[p99idx]
		t.Logf("HIT p99: %v over %d samples (%d workers, %d-key working set)",
			p99, len(latencies), workers, working)
		if p99 > p99Budget {
			t.Errorf("HIT p99 %v exceeds %v budget — Phase 2 eviction regression",
				p99, p99Budget)
		}
	}

	// RSS-equivalent: total shard bytes must not exceed maxBytes × 1.1
	// (the transient overshoot bound documented in HotStore).
	totalBytes := s.Stats().HotBytes
	maxAllowed := int64(budgetBytes) * 11 / 10
	t.Logf("HotBytes after test: %d / %d (limit %d, overshoot bound %d)",
		totalBytes, budgetBytes, maxAllowed, maxAllowed-int64(budgetBytes))
	if totalBytes > maxAllowed {
		t.Errorf("HotBytes %d exceeds overshoot bound %d", totalBytes, maxAllowed)
	}
}

// TestHotClose verifies that Close() stops the background sweeper without
// leaking goroutines. A sequential test (no t.Parallel) is required because
// runtime.NumGoroutine() is a global counter sensitive to other goroutines.
func TestHotClose(t *testing.T) {
	before := runtime.NumGoroutine()

	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	// Poll for the sweeper goroutine to start — 10 ms sleeps are
	// unreliable on 2-core CI runners.
	poll.Eventually(t, 500*time.Millisecond, 10*time.Millisecond, func() bool {
		return runtime.NumGoroutine() > before
	})
	goroutinesWithSweeper := runtime.NumGoroutine()
	if goroutinesWithSweeper <= before {
		t.Error("expected sweeper goroutine to be running after NewHotStore")
	}

	_ = s.Close(context.Background())
	// Poll for the goroutine to exit.
	poll.Eventually(t, 500*time.Millisecond, 10*time.Millisecond, func() bool {
		return runtime.NumGoroutine() <= before+1
	})
	after := runtime.NumGoroutine()
	if after > before+1 { // +1 for test harness variance
		t.Errorf("goroutine leak: before=%d after close=%d", before, after)
	}
}

func TestHotStore_BanByHostRegex(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	k := testkey.Hash([]byte("host-ban"))
	o := obj(k, 50)
	o.Header.Set(header.XBouineHost, "example.com")
	o.Header.Set(header.XBouinePath, "/keep")
	_ = s.Put(context.Background(), k, o)

	count, err := s.Ban(context.Background(), api.BanExpr{HostRegex: "example\\.com"})
	require.NoError(t, err, "ban")
	require.Equal(t, 1, count)

	got, _, _ := s.Get(context.Background(), k)
	require.Nil(t, got)
}

func TestHotStore_BanByPathRegex(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	k := testkey.Hash([]byte("path-ban"))
	o := obj(k, 50)
	o.Header.Set(header.XBouineHost, "example.com")
	o.Header.Set(header.XBouinePath, "/ban-me")
	_ = s.Put(context.Background(), k, o)

	count, err := s.Ban(context.Background(), api.BanExpr{PathRegex: "^/ban-me"})
	require.NoError(t, err, "ban")
	require.Equal(t, 1, count)

	got, _, _ := s.Get(context.Background(), k)
	require.Nil(t, got)
}

func TestHotStore_BanLazyEvictionSlowPath(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	banTime := time.Now()
	count, err := s.Ban(context.Background(), api.BanExpr{
		HostRegex: "example\\.com",
		CreatedAt: banTime,
	})
	require.NoError(t, err, "ban")
	require.Equal(t, 0, count)

	// Simulate peer replication: Put an object with StoredAt before the ban.
	k := testkey.Hash([]byte("lazy-ban"))
	o := obj(k, 50)
	o.Header.Set(header.XBouineHost, "example.com")
	o.Header.Set(header.XBouinePath, "/ban-me")
	o.StoredAt = banTime.Add(-1 * time.Hour)
	_ = s.Put(context.Background(), k, o)

	got, _, _ := s.Get(context.Background(), k)
	require.Nil(t, got)
}

func TestHotStore_BanLazyEvictionFastPath(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	// Put a matching object with old StoredAt and access it to set visited=true.
	k := testkey.Hash([]byte("lazy-fast"))
	o := obj(k, 50)
	o.Header.Set(header.XBouineHost, "example.com")
	o.Header.Set(header.XBouinePath, "/ban-me")
	o.StoredAt = time.Now().Add(-1 * time.Hour)
	_ = s.Put(context.Background(), k, o)

	got, _, _ := s.Get(context.Background(), k)
	require.NotNil(t, got)

	// Issue a ban that covers the object's StoredAt. The next Get
	// takes the fast path (visited=true) and must enforce the lazy ban.
	_, err := s.Ban(context.Background(), api.BanExpr{
		HostRegex: "example\\.com",
		CreatedAt: time.Now(),
	})
	require.NoError(t, err, "ban")

	got, _, _ = s.Get(context.Background(), k)
	require.Nil(t, got)
}

func TestHotStore_BanSkipsObjectStoredAfterBan(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	banTime := time.Now()
	_, err := s.Ban(context.Background(), api.BanExpr{
		HostRegex: "example\\.com",
		CreatedAt: banTime,
	})
	require.NoError(t, err, "ban")

	// Object stored AFTER the ban — should be exempt from lazy eviction.
	k := testkey.Hash([]byte("exempt"))
	o := obj(k, 50)
	o.Header.Set(header.XBouineHost, "example.com")
	o.Header.Set(header.XBouinePath, "/ban-me")
	o.StoredAt = banTime.Add(1 * time.Hour)
	_ = s.Put(context.Background(), k, o)

	got, _, _ := s.Get(context.Background(), k)
	require.NotNil(t, got)
}

// TestHot_484_SieveEvictionDemotesWarm verifies that SIEVE eviction of
// a backed hot entry demotes the warm copy (clears protected) instead
// of tombstoning it. The warm copy stays live and SIEVE-evictable
// (not stranded).
func TestHot_484_SieveEvictionDemotesWarm(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Small hot tier (holds ~1 entry) so a single competing Put evicts k.
	// Small warm tier (holds ~2 entries) to force warm SIEVE eviction.
	ts, err := NewTieredStore(TieredConfig{
		Hot: HotConfig{
			MaxBytes:       4 << 10, // 4 KiB — holds ~1 bigObj(2000)
			NumShards:      1,
			ReaperInterval: -1,
		},
		Warm: &warm.Config{
			Dir:      filepath.Join(dir, "warm"),
			MaxBytes: 5 << 10, // 5 KiB — holds ~2 entries, forces warm SIEVE eviction
			SegMax:   1 << 20,
		},
		WALDir:                 "",
		BodyThreshold:          1024,
		WarmSyncInterval:       -1,
		WarmSyncBatchSize:      100,
		TombstoneDrainInterval: -1,
	})
	require.NoError(t, err, "NewTieredStore")
	t.Cleanup(func() { _ = ts.Close(context.Background()) })

	// Step 1: Insert a large backed entry k.
	k := testkey.Key(1000)
	require.NoError(t, ts.Put(context.Background(), k, bigObj(k, 2000)))

	// Verify warm has k and it's protected.
	require.Len(t, ts.warm.Keys(), 1, "warm should have the backed entry")
	require.Equal(t, 1, ts.warm.ProtectedCount(), "k should be protected")

	// Step 2: Insert a competing entry to force SIEVE eviction of k.
	// Hot holds ~1 entry, so the second Put evicts k (backed, preferred).
	k2 := testkey.Key(2000)
	require.NoError(t, ts.Put(context.Background(), k2, bigObj(k2, 2000)))

	// Drain the warm unprotect queue (async — avoids lock-ordering cycle).
	ts.drainQueues()

	// Step 3: Assert k is still in warm (retained, not tombstoned).
	warmKeys := ts.warm.Keys()
	require.True(t, slices.Contains(warmKeys, k),
		"warm copy of SIEVE-evicted key should be retained (not tombstoned)")

	// Step 4: Assert k's warm copy is now unprotected (demoted).
	// Only k2 (still in hot, backed) should be protected.
	require.Equal(t, 1, ts.warm.ProtectedCount(),
		"only entries still backed by hot should be protected (k2)")

	// Step 5: Assert no tombstones were enqueued for SIEVE evictions.
	require.Equal(t, int64(0), ts.droppedTombstones.Load(),
		"no tombstones should be enqueued for SIEVE evictions")

	// Step 6: Verify k is evictable by warm SIEVE (not stranded).
	// Warm has 2 entries (k unprotected + k2 protected) at ~4 KB,
	// budget 5 KB. One more Put triggers eviction. k is the only
	// unprotected, non-visited entry → warm SIEVE evicts it.
	k3 := testkey.Key(3000)
	_, _, err = ts.warm.Put(k3, make([]byte, 2000))
	require.NoError(t, err, "warm.Put should succeed (evicting unprotected entry k)")

	// k should have been evicted by warm SIEVE (it was unprotected, not stranded).
	warmKeys = ts.warm.Keys()
	require.False(t, slices.Contains(warmKeys, k),
		"demoted warm entry should be evictable by warm SIEVE (not stranded)")
}

// TestHot_484_FreshInsertVisited verifies that a freshly inserted hot
// entry has visited=true, giving it one SIEVE sweep of protection
// before it can be evicted.
func TestHot_484_FreshInsertVisited(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	ts, err := NewTieredStore(TieredConfig{
		Hot: HotConfig{
			MaxBytes:       50 << 10, // 50 KiB — ~20 entries
			NumShards:      1,
			ReaperInterval: -1,
		},
		Warm: &warm.Config{
			Dir:      filepath.Join(dir, "warm"),
			MaxBytes: 100 << 20,
			SegMax:   1 << 20,
		},
		WALDir:                 "",
		BodyThreshold:          1 << 20, // bodies stay hot-only (no warm backing)
		WarmSyncInterval:       -1,
		WarmSyncBatchSize:      100,
		TombstoneDrainInterval: -1,
	})
	require.NoError(t, err, "NewTieredStore")
	t.Cleanup(func() { _ = ts.Close(context.Background()) })

	k := testkey.Key(42)
	require.NoError(t, ts.Put(context.Background(), k, obj(k, 2000)))

	// Freshly inserted entry should have visited=true.
	ts.hot.shards[0].mu.RLock()
	entry, exists := ts.hot.shards[0].entries[k]
	require.True(t, exists, "k should be in hot")
	visited := entry.entry.Visited()
	ts.hot.shards[0].mu.RUnlock()

	require.True(t, visited,
		"freshly inserted entry should have visited=true (one sweep of protection)")
}

// ---------------------------------------------------------------------------
// matchesActiveBan / ban snapshot tests (issue #293)
// ---------------------------------------------------------------------------

// TestMatchesActiveBan_NoBans verifies that matchesActiveBan returns
// false when no bans have been registered (nil atomic pointer).
func TestMatchesActiveBan_NoBans(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	o := obj(testkey.Hash([]byte("x")), 50)
	require.False(t, s.matchesActiveBan(o))
}

// TestMatchesActiveBan_MatchingBan verifies that a ban matching the
// object's host triggers a positive match.
func TestMatchesActiveBan_MatchingBan(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	_, err := s.Ban(context.Background(), api.BanExpr{
		HostRegex: "example\\.com",
		CreatedAt: time.Now(),
	})
	require.NoError(t, err)

	o := obj(testkey.Hash([]byte("x")), 50)
	o.Header.Set(header.XBouineHost, "example.com")
	o.StoredAt = time.Now().Add(-1 * time.Hour)
	require.True(t, s.matchesActiveBan(o))
}

// TestMatchesActiveBan_NonMatchingBan verifies that a ban that does not
// match the object returns false.
func TestMatchesActiveBan_NonMatchingBan(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	_, err := s.Ban(context.Background(), api.BanExpr{
		HostRegex: "other\\.com",
		CreatedAt: time.Now(),
	})
	require.NoError(t, err)

	o := obj(testkey.Hash([]byte("x")), 50)
	o.Header.Set(header.XBouineHost, "example.com")
	o.StoredAt = time.Now().Add(-1 * time.Hour)
	require.False(t, s.matchesActiveBan(o))
}

// TestMatchesActiveBan_StoredAfterBan verifies that an object stored
// after the ban was created is exempt (RFC 9111 §4.4).
func TestMatchesActiveBan_StoredAfterBan(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	banTime := time.Now()
	_, err := s.Ban(context.Background(), api.BanExpr{
		HostRegex: "example\\.com",
		CreatedAt: banTime,
	})
	require.NoError(t, err)

	o := obj(testkey.Hash([]byte("x")), 50)
	o.Header.Set(header.XBouineHost, "example.com")
	o.StoredAt = banTime.Add(1 * time.Hour) // stored after ban
	require.False(t, s.matchesActiveBan(o))
}

// TestBan_PruneExpiredBans verifies that Ban() prunes bans older than
// banTTL (24h) when adding a new ban, keeping the snapshot bounded.
func TestBan_PruneExpiredBans(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	// Add an expired ban (25h old). It must be pruned on the next Ban().
	_, err := s.Ban(context.Background(), api.BanExpr{
		HostRegex: "expired\\.com",
		CreatedAt: time.Now().Add(-25 * time.Hour),
	})
	require.NoError(t, err)

	// Add a live ban. The expired ban should be pruned during this call.
	_, err = s.Ban(context.Background(), api.BanExpr{
		HostRegex: "live\\.com",
		CreatedAt: time.Now(),
	})
	require.NoError(t, err)

	// The snapshot should contain only the live ban.
	require.Equal(t, 1, s.bans.len(), "expired ban should be pruned")

	// An object matching the expired ban's host but not the live ban
	// should NOT be banned (the expired ban was pruned).
	o := obj(testkey.Hash([]byte("x")), 50)
	o.Header.Set(header.XBouineHost, "expired.com")
	o.StoredAt = time.Now().Add(-26 * time.Hour) // before the expired ban
	require.False(t, s.matchesActiveBan(o), "expired ban should not match")

	// An object matching the live ban's host SHOULD be banned.
	o2 := obj(testkey.Hash([]byte("y")), 50)
	o2.Header.Set(header.XBouineHost, "live.com")
	o2.StoredAt = time.Now().Add(-1 * time.Hour)
	require.True(t, s.matchesActiveBan(o2), "live ban should match")
}

// TestBan_ConfigurableTTLBoundsBlastRadius proves the configurable ban
// TTL (invalidation.ban_ttl): with a 1s BanTTL, a ban registered 2s ago
// is already pruned by the next registration/rebuild, while the default
// store keeps it live — the operator lever that bounds how long an
// over-broad surrogate ban poisons the hit ratio.
func TestBan_ConfigurableTTLBoundsBlastRadius(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4, BanTTL: time.Second})
	defer func() { _ = s.Close(context.Background()) }()

	_, err := s.Ban(context.Background(), api.BanExpr{
		SurrogateKey: "prod-hot",
		CreatedAt:    time.Now(),
	})
	require.NoError(t, err)

	// Immediately: the ban is live and matches a pre-ban object.
	o := obj(testkey.Hash([]byte("ttl-blast")), 50)
	o.SurrogateKeys = []string{"prod-hot"}
	o.StoredAt = time.Now().Add(-1 * time.Hour)
	require.True(t, s.matchesActiveBan(o), "fresh ban must match pre-ban object")

	// Age the ban past the configured TTL and force a rebuild.
	time.Sleep(1100 * time.Millisecond)
	s.reapExpired(time.Now())
	require.Equal(t, 0, s.bans.len(), "ban past the configured TTL must be pruned")
	require.False(t, s.matchesActiveBan(o), "pruned ban must not match")
}

// TestBan_PruneKeepsLiveBans verifies that bans within the banTTL
// window are kept when a new ban is added.
func TestBan_PruneKeepsLiveBans(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	// Add a live ban (1h old).
	_, err := s.Ban(context.Background(), api.BanExpr{
		HostRegex: "live1\\.com",
		CreatedAt: time.Now().Add(-1 * time.Hour),
	})
	require.NoError(t, err)

	// Add another live ban (just now).
	_, err = s.Ban(context.Background(), api.BanExpr{
		HostRegex: "live2\\.com",
		CreatedAt: time.Now(),
	})
	require.NoError(t, err)

	require.Equal(t, 2, s.bans.len(), "both live bans should be kept")
}

// TestBan_MultipleBansAllChecked verifies that matchesActiveBan
// evaluates all bans in the snapshot and returns true if any match.
func TestBan_MultipleBansAllChecked(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	_, err := s.Ban(context.Background(), api.BanExpr{
		HostRegex: "first\\.com",
		CreatedAt: time.Now(),
	})
	require.NoError(t, err)

	_, err = s.Ban(context.Background(), api.BanExpr{
		HostRegex: "second\\.com",
		CreatedAt: time.Now(),
	})
	require.NoError(t, err)

	// Object matches the second ban.
	o := obj(testkey.Hash([]byte("x")), 50)
	o.Header.Set(header.XBouineHost, "second.com")
	o.StoredAt = time.Now().Add(-1 * time.Hour)
	require.True(t, s.matchesActiveBan(o))
}

// TestMatchesActiveBan_ConcurrentReadsAndBan verifies no race or
// deadlock when reads happen concurrently with a Ban() call.
func TestMatchesActiveBan_ConcurrentReadsAndBan(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer func() { _ = s.Close(context.Background()) }()

	// Pre-populate an object.
	k := testkey.Hash([]byte("concurrent"))
	o := obj(k, 50)
	o.Header.Set(header.XBouineHost, "example.com")
	o.Header.Set(header.XBouinePath, "/path")
	o.StoredAt = time.Now().Add(-1 * time.Hour)
	_ = s.Put(context.Background(), k, o)

	var wg sync.WaitGroup
	var stop atomic.Bool

	// Reader goroutine: hammer matchesActiveBan.
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				_ = s.matchesActiveBan(o)
			}
		}()
	}

	// Writer: issue a few bans.
	for i := range 5 {
		_, _ = s.Ban(context.Background(), api.BanExpr{
			HostRegex: fmt.Sprintf("host%d\\.com", i),
			CreatedAt: time.Now(),
		})
	}

	stop.Store(true)
	wg.Wait()
}

func TestHotStore_KeysBySurrogate(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer s.Close(context.Background())

	k1 := testkey.Hash([]byte("a"))
	k2 := testkey.Hash([]byte("b"))
	k3 := testkey.Hash([]byte("c"))

	o1 := obj(k1, 10)
	o1.SurrogateKeys = []string{"tag-a", "shared"}
	o2 := obj(k2, 10)
	o2.SurrogateKeys = []string{"shared"}
	o3 := obj(k3, 10) // no surrogate keys
	for _, o := range []*api.Object{o1, o2, o3} {
		require.NoError(t, s.Put(context.Background(), o.Key, o))
	}

	got := s.KeysBySurrogate(context.Background(), "shared", 1000)
	require.ElementsMatch(t, []api.Key{k1, k2}, got)

	got = s.KeysBySurrogate(context.Background(), "tag-a", 1000)
	require.Equal(t, []api.Key{k1}, got)

	require.Empty(t, s.KeysBySurrogate(context.Background(), "absent", 1000))

	// Cap: maxKeys=1 truncates the match set instead of scanning all.
	capped := s.KeysBySurrogate(context.Background(), "shared", 1)
	require.Len(t, capped, 1)
}

func TestHotStore_KeysBySurrogate_NoSideEffects(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer s.Close(context.Background())

	k := testkey.Hash([]byte("sfx"))
	o := obj(k, 10)
	o.SurrogateKeys = []string{"tag"}
	require.NoError(t, s.Put(context.Background(), k, o))

	_ = s.KeysBySurrogate(context.Background(), "tag", 1000)
	// A scan must not count as a hit: windowHits stays 0.
	require.Zero(t, s.WindowHits(k))
}

func TestHotStore_SurrogateIndex_Removal(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
	defer s.Close(context.Background())

	k1 := testkey.Hash([]byte("idx-a"))
	k2 := testkey.Hash([]byte("idx-b"))
	o1 := obj(k1, 10)
	o1.SurrogateKeys = []string{"idx-tag"}
	o2 := obj(k2, 10)
	o2.SurrogateKeys = []string{"idx-tag"}
	require.NoError(t, s.Put(context.Background(), k1, o1))
	require.NoError(t, s.Put(context.Background(), k2, o2))

	require.ElementsMatch(t, []api.Key{k1, k2},
		s.KeysBySurrogate(context.Background(), "idx-tag", 100))

	// Delete one: the index must drop it (falls back to scan only for
	// untracked tags, so the deleted key must not reappear).
	require.NoError(t, s.Delete(context.Background(), k1))
	got := s.KeysBySurrogate(context.Background(), "idx-tag", 100)
	require.ElementsMatch(t, []api.Key{k2}, got)

	// Overwrite with an object carrying a different tag: old tag entry
	// must be gone.
	o2b := obj(k2, 10)
	o2b.SurrogateKeys = []string{"idx-other"}
	require.NoError(t, s.Put(context.Background(), k2, o2b))
	require.Empty(t, s.KeysBySurrogate(context.Background(), "idx-tag", 100))
	require.ElementsMatch(t, []api.Key{k2}, s.KeysBySurrogate(context.Background(), "idx-other", 100))
}

func TestHotStore_KeysBySurrogate_ScanRaceConcurrent(t *testing.T) {
	t.Parallel()
	// Many keys spread over many shards, queried with an untracked tag
	// so every lookup takes the shard-parallel scan path. Run under
	// -race: the per-shard cap check must not read the shared result
	// slice without synchronization.
	s := NewHotStore(HotConfig{MaxBytes: 1 << 30, NumShards: 16})
	defer s.Close(context.Background())

	const n = 4096
	want := make(map[api.Key]struct{}, n)
	for i := 0; i < n; i++ {
		k := testkey.Key(uint64(i))
		o := obj(k, 10)
		o.SurrogateKeys = []string{"scan-tag"}
		require.NoError(t, s.Put(context.Background(), k, o))
		want[k] = struct{}{}
	}

	var wg sync.WaitGroup
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				got := s.KeysBySurrogate(context.Background(), "scan-tag", 100000)
				require.Len(t, got, n)
				for _, k := range got {
					_, ok := want[k]
					require.True(t, ok)
				}
			}
		}()
	}
	wg.Wait()
}

func TestHotStore_KeysBySurrogate_ScanCapRespected(t *testing.T) {
	t.Parallel()
	// maxKeys must be honored on the scan path even when multiple
	// shards contribute concurrently.
	s := NewHotStore(HotConfig{MaxBytes: 1 << 30, NumShards: 16})
	defer s.Close(context.Background())

	for i := 0; i < 512; i++ {
		k := testkey.Key(uint64(i))
		o := obj(k, 10)
		o.SurrogateKeys = []string{"cap-tag"}
		require.NoError(t, s.Put(context.Background(), k, o))
	}

	for _, maxKeys := range []int{1, 7, 100, 511, 512, 10000} {
		got := s.KeysBySurrogate(context.Background(), "cap-tag", maxKeys)
		require.LessOrEqual(t, len(got), maxKeys, "maxKeys=%d", maxKeys)
		require.Len(t, got, min(512, maxKeys), "maxKeys=%d", maxKeys)
	}
}

func TestHotStore_KeysBySurrogate_ScanContextCancel(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 30, NumShards: 16})
	defer s.Close(context.Background())

	for i := 0; i < 256; i++ {
		k := testkey.Key(uint64(i))
		o := obj(k, 10)
		o.SurrogateKeys = []string{"ctx-tag"}
		require.NoError(t, s.Put(context.Background(), k, o))
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// With a cancelled context the scan aborts between shards; the
	// result is allowed to be partial but must never panic or exceed
	// the cap.
	got := s.KeysBySurrogate(ctx, "ctx-tag", 1000)
	require.LessOrEqual(t, len(got), 1000)
}

func TestSurrogateIndex_OverCapTombstones(t *testing.T) {
	t.Parallel()
	si := newSurrogateIndex()
	// Fill past the cap with enough distinct keys. testkey.Key only
	// fills the first 8 bytes, so hash the counter for full-width keys.
	for i := 0; i < maxSurrogateIndexEntries+10; i++ {
		si.add(&api.Object{SurrogateKeys: []string{"hot-tag"}}, testkey.Hash([]byte(fmt.Sprintf("ovf-%d", i))))
	}
	// Over cap: the tag must be tombstoned (lookup returns nil) so
	// KeysBySurrogate falls back to a scan instead of returning the
	// stale partial set.
	require.Nil(t, si.lookup("hot-tag", 100))

	// A new tag under the cap is still tracked normally.
	ck := testkey.Hash([]byte("cold"))
	si.add(&api.Object{SurrogateKeys: []string{"cold-tag"}}, ck)
	got := si.lookup("cold-tag", 100)
	require.Equal(t, []api.Key{ck}, got)
}

func TestHotStore_KeysBySurrogate_OverCapFallsBackToScan(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 30, NumShards: 4})
	defer s.Close(context.Background())

	// Drive a tag past maxSurrogateIndexEntries via direct Puts.
	n := maxSurrogateIndexEntries + 50
	for i := 0; i < n; i++ {
		k := testkey.Hash([]byte(fmt.Sprintf("ovf-%d", i)))
		o := obj(k, 10)
		o.SurrogateKeys = []string{"overflow-tag"}
		require.NoError(t, s.Put(context.Background(), k, o))
	}
	// The index tombstoned the tag; the scan must still find all keys.
	got := s.KeysBySurrogate(context.Background(), "overflow-tag", n+100)
	require.Len(t, got, n)
}

func TestHotStore_KeysBySurrogate_NoSideEffects_UnderConcurrency(t *testing.T) {
	t.Parallel()
	// Side-effect-free guarantee under -race with concurrent scans:
	// no hit accounting, no SIEVE visit, no promotion.
	s := NewHotStore(HotConfig{MaxBytes: 1 << 30, NumShards: 8})
	defer s.Close(context.Background())

	const n = 128
	keys := make([]api.Key, n)
	for i := 0; i < n; i++ {
		k := testkey.Key(uint64(i))
		o := obj(k, 10)
		o.SurrogateKeys = []string{"sfx-tag"}
		require.NoError(t, s.Put(context.Background(), k, o))
		keys[i] = k
	}

	var wg sync.WaitGroup
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = s.KeysBySurrogate(context.Background(), "sfx-tag", n)
			}
		}()
	}
	wg.Wait()
	for _, k := range keys {
		require.Zero(t, s.WindowHits(k), "scan must not count as a hit")
	}
}

func TestSurrogateIndex_OverCapStaysTombstoned(t *testing.T) {
	t.Parallel()
	si := newSurrogateIndex()
	n := maxSurrogateIndexEntries + 10
	keys := make([]api.Key, n)
	objs := make([]*api.Object, n)
	for i := 0; i < n; i++ {
		keys[i] = testkey.Hash([]byte(fmt.Sprintf("sticky-%d", i)))
		objs[i] = &api.Object{SurrogateKeys: []string{"sticky-tag"}}
		si.add(objs[i], keys[i])
	}
	// Over cap: tombstoned.
	require.Nil(t, si.lookup("sticky-tag", 100000))

	// Removing some keys must NOT un-tombstone: the remaining set is
	// still a partial view.
	for i := 0; i < n-1; i++ {
		si.remove(keys[i], objs[i])
		require.Nil(t, si.lookup("sticky-tag", 100000), "must stay scan-served at i=%d", i)
	}
	// Once fully drained the tag returns to normal untracked state;
	// a fresh add recreates a correct index entry.
	si.remove(keys[n-1], objs[n-1])
	require.Nil(t, si.lookup("sticky-tag", 100000))
	k := testkey.Hash([]byte("sticky-new"))
	si.add(&api.Object{SurrogateKeys: []string{"sticky-tag"}}, k)
	require.Equal(t, []api.Key{k}, si.lookup("sticky-tag", 100000))
}

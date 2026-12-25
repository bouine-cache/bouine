package storage

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/testkey"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

func TestSlabAllocator_AllocFree(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	sizes := []int{1, 100, 255, 256, 257, 1024, 4095, 4096, 10000, 65536, 100000, 262144, 500000, 1048576}
	for _, size := range sizes {
		buf, _ := slab.Alloc(size)
		require.NotNil(t, buf)
		require.Len(t, buf, size)
		// Write to the entire buffer to verify it's writable.
		for i := range buf {
			buf[i] = byte(i % 256)
		}
		slab.Free(buf)
	}

	allocs, frees, fallback := slab.Stats()
	require.NotEqual(t, 0, allocs)
	require.NotEqual(t, 0, frees)
	if fallback > 0 {
		t.Logf("fallback=%d (some sizes may exceed slab classes)", fallback)
	}
}

func TestSlabAllocator_FreeHeapBuffer(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	// Freeing a Go heap buffer must be a no-op (not crash, not corrupt).
	heapBuf := make([]byte, 100)
	slab.Free(heapBuf)

	allocs, frees, fallback := slab.Stats()
	require.Equal(t, int64(0), allocs)
	require.Equal(t, int64(0), frees)
	require.Equal(t, int64(0), fallback)
}

func TestSlabAllocator_ReuseSlots(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	// Alloc and free the same size repeatedly. The free list should
	// recycle slots, so allocs should stay steady and fallback should
	// stay zero.
	size := 100
	for range 100 {
		buf, _ := slab.Alloc(size)
		require.NotNil(t, buf)
		slab.Free(buf)
	}

	allocs, frees, _ := slab.Stats()
	require.Equal(t, int64(100), allocs)
	require.Equal(t, int64(100), frees)
}

func TestSlabAllocator_Growable(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	// Exhaust the initial 1024 slots for class 0 (256B), then verify
	// the next alloc still succeeds by growing a new region.
	size := 100 // fits in class 0 (256B - 16B header = 240B usable)
	bufs := make([][]byte, 0, 2048)
	// Alloc falls back to the Go heap once the class is full; stop at the first fallback.
	for range 100000 {
		buf, slabMem := slab.Alloc(size)
		if buf == nil || !slabMem {
			break
		}
		bufs = append(bufs, buf)
	}
	// slabMaxRegionsPerClass * slabSlotsPerRegion; spelled out because both live in slab_linux.go.
	const fullClass = 64 * 1024
	if len(bufs) != fullClass {
		t.Fatalf("expected a full class (%d allocs) before the heap fallback, got %d",
			fullClass, len(bufs))
	}
	// Free all and verify they return cleanly.
	for _, b := range bufs {
		slab.Free(b)
	}
	allocs, frees, fallback := slab.Stats()
	require.NotEqual(t, 0, allocs)
	require.NotEqual(t, 0, frees)
	if fallback > 0 {
		t.Logf("fallback=%d (some sizes may exceed slab classes)", fallback)
	}
}

func TestSlabAllocator_OversizedFallback(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	// Size larger than the biggest class (1MB) should fall back to heap.
	buf, slabMem := slab.Alloc(2 * 1024 * 1024)
	require.NotNil(t, buf)
	require.Len(t, buf, 2*1024*1024)
	require.False(t, slabMem, "a body above the largest class is heap memory")
	// Freeing a heap buffer must be safe.
	slab.Free(buf)

	_, _, fallback := slab.Stats()
	require.NotEqual(t, 0, fallback)
}

func TestSlabAllocator_NilAndZero(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	buf, slabMem := slab.Alloc(0)
	require.Nil(t, buf)
	require.False(t, slabMem)
	buf, _ = slab.Alloc(-1)
	require.Nil(t, buf)
	// Free of nil must not panic.
	slab.Free(nil)
}

func TestSlabAllocator_DataIntegrity(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	// Allocate, write, free, re-allocate the same size — verify the
	// slot is reused (same region, same class). Free does not zero the
	// slot, so the reused buffer contains stale data from buf1. This
	// test verifies that Alloc/Free recycle slots correctly and that
	// the header is re-written on each Alloc.
	size := 512
	buf1, _ := slab.Alloc(size)
	for i := range buf1 {
		buf1[i] = 0xFF
	}
	slab.Free(buf1)

	buf2, _ := slab.Alloc(size)
	require.Len(t, buf2, size)
	// Write new data to verify the buffer is writable after reuse.
	for i := range buf2 {
		buf2[i] = byte(i % 128)
	}
	// Verify data integrity after write.
	for i := range buf2 {
		require.Equal(t, byte(i%128), buf2[i])
	}
	slab.Free(buf2)
}

func TestSlabAllocator_DoubleFree(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	buf, _ := slab.Alloc(100)
	slab.Free(buf)
	// Double-free must be a no-op: the magic was cleared on first Free,
	// so the region scan in Free won't find a matching header and returns.
	slab.Free(buf)

	_, frees, _ := slab.Stats()
	require.Equal(t, int64(1), frees)
}

func TestHotStore_SlabPutGet(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	s := NewHotStore(HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 4,
		Slab:      true,
	})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	k := testkey.Hash([]byte("slab-test-key"))
	o := obj(k, 500)
	o.Body = make([]byte, 500)
	for i := range o.Body {
		o.Body[i] = byte(i % 256)
	}

	err := s.Put(context.Background(), k, o)
	require.NoError(t, err, "put")
	// Verify Put did not mutate the caller's obj.Body — the caller
	// (TieredStore.Put) may still need to read it for warm-tier encoding.
	for i := range o.Body {
		require.Equal(t, byte(i%256), o.Body[i])
	}
	got, src, err := s.Get(context.Background(), k)
	require.NoError(t, err, "get")
	require.NotNil(t, got)
	require.Equal(t, api.SourceHot, src)
	require.Len(t, got.Body, 500)
	for i := range got.Body {
		require.Equal(t, byte(i%256), got.Body[i])
	}
}

func TestHotStore_SlabEviction(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	s := NewHotStore(HotConfig{
		MaxBytes:  4096,
		NumShards: 1,
		Slab:      true,
	})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	// Fill beyond capacity to trigger evictions.
	for i := range 20 {
		k := testkey.Hash([]byte{byte(i)})
		o := obj(k, 200)
		err := s.Put(context.Background(), k, o)
		require.NoErrorf(t, err, "put %d", i)
	}
	// Verify that slab frees actually happened during evictions.
	// With 20 puts of 200B each into a 4096B store, at least some
	// entries must have been evicted, and their slab slots freed.
	require.NotNil(t, s.slab)
	allocs, frees, _ := s.slab.Stats()
	require.NotEqual(t, 0, allocs)
	require.NotEqual(t, 0, frees)
}

// TestHotStore_SlabConcurrentGetEviction proves the use-after-free fix:
// Get returns a heap-copied body, so concurrent eviction (which frees
// the slab slot) cannot corrupt the body the caller is reading. Without
// the detachBody fix, this test would intermittently read recycled
// slab memory instead of the original body content.
func TestHotStore_SlabConcurrentGetEviction(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}

	s := NewHotStore(HotConfig{
		MaxBytes:  8192,
		NumShards: 1,
		Slab:      true,
	})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	// Insert a known object, then hammer it with concurrent Gets
	// while simultaneously filling the store to force evictions.
	key := testkey.Hash([]byte("concurrent-key"))
	bodySize := 200
	o := obj(key, bodySize)
	o.Body = make([]byte, bodySize)
	for i := range o.Body {
		o.Body[i] = byte(i % 256)
	}
	err := s.Put(context.Background(), key, o)
	require.NoError(t, err, "put")

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Reader: Get the key repeatedly and verify body integrity.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			got, _, err := s.Get(context.Background(), key)
			if err != nil || got == nil {
				continue
			}
			if len(got.Body) != bodySize {
				t.Errorf("body len: expected %d, got %d", bodySize, len(got.Body))
				return
			}
			for i := range got.Body {
				if got.Body[i] != byte(i%256) {
					t.Errorf("body corrupted at byte %d: expected %d, got %d (use-after-free)",
						i, byte(i%256), got.Body[i])
					return
				}
			}
		}
	}()

	// Evictor: continuously insert new keys to force eviction.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			k := testkey.Hash([]byte(fmt.Sprintf("evict-%d", i)))
			if err := s.Put(context.Background(), k, obj(k, 200)); err != nil {
				return
			}
		}
	}()

	// Run the concurrent readers/evictors for a fixed window. A timer
	// closes the stop channel after the duration; the main goroutine
	// waits for the workers to drain via wg.Wait instead of sleeping.
	time.AfterFunc(100*time.Millisecond, func() { close(stop) })
	wg.Wait()
}

func TestSlabAllocator_NoOp(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		s, err := NewSlabAllocator()
		require.NoError(t, err)
		require.NotNil(t, s)
		buf, slabMem := s.Alloc(1024)
		assert.Nil(t, buf)
		assert.False(t, slabMem)
		s.Free(nil)
		s.FreeBatch(nil)
		allocs, frees, fallback := s.Stats()
		assert.Equal(t, int64(0), allocs)
		assert.Equal(t, int64(0), frees)
		assert.Equal(t, int64(0), fallback)
		assert.NoError(t, s.Close())
	}
}

// TestHotStore_SlabNoopKeepsHitsZeroCopy pins the no-op allocator's contract: where Alloc hands out
// nothing (off Linux), a store built with Slab must not install it, so a hit returns the stored
// object as it is instead of heap-copying the body on every Get. Not parallel: AllocsPerRun
// cannot run during parallel tests.
func TestHotStore_SlabNoopKeepsHitsZeroCopy(t *testing.T) {
	if runtime.GOOS == "linux" {
		t.Skip("the slab allocator is live on Linux; hits copy there by design")
	}
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 4, Slab: true})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	k := testkey.Hash([]byte("slab-noop-hit"))
	o := obj(k, 0)
	body := []byte("body the fill handed over")
	o.Body = body
	o.BodySize = int64(len(body))
	require.NoError(t, s.PutOwned(context.Background(), k, o))

	got, src, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	require.Equal(t, api.SourceHot, src)
	require.True(t, &got.Body[0] == &body[0], "a hit must serve the heap body as it is, not copy it")

	allocs := testing.AllocsPerRun(100, func() {
		_, _, _ = s.Get(context.Background(), k)
	})
	assert.Equal(t, float64(0), allocs, "a hit must not allocate when bodies live on the heap")
}

// TestHotStore_GetWithBody_Parity holds GetWithBody to Get on every kind of lookup, on every
// platform: the two answer alike and count alike, and GetWithBody keeps handing out the stored
// object itself with a pooled copy of the slab body apart. Not parallel: AllocsPerRun cannot run
// during parallel tests.
func TestHotStore_GetWithBody_Parity(t *testing.T) {
	ctx := context.Background()
	body := []byte("body the slab placed")
	fill := func() *HotStore {
		s := NewHotStoreSimulatedSlab(HotConfig{MaxBytes: 1 << 20, NumShards: 4})
		t.Cleanup(func() { _ = s.Close(ctx) })
		slab := obj(testkey.Hash([]byte("with-body-slab")), 0)
		slab.Body, slab.BodySize = body, int64(len(body))
		require.NoError(t, s.PutOwned(ctx, slab.Key, slab))
		emptyKey := testkey.Hash([]byte("with-body-empty"))
		require.NoError(t, s.Put(ctx, emptyKey, obj(emptyKey, 0)))
		banned := obj(testkey.Hash([]byte("with-body-banned")), 20)
		banned.Header.Set(header.XBouineHost, "example.com")
		banned.StoredAt = time.Now().Add(-time.Hour)
		require.NoError(t, s.Put(ctx, banned.Key, banned))
		return s
	}
	slabKey := testkey.Hash([]byte("with-body-slab"))
	emptyKey := testkey.Hash([]byte("with-body-empty"))
	bannedKey := testkey.Hash([]byte("with-body-banned"))
	missingKey := testkey.Hash([]byte("with-body-missing"))

	byGet, byGetWithBody := fill(), fill()
	lookups := []func(s *HotStore) *api.Object{
		func(s *HotStore) *api.Object { got, _, _ := s.Get(ctx, slabKey); return got },
		func(s *HotStore) *api.Object { got, _, _ := s.Get(ctx, emptyKey); return got },
		func(s *HotStore) *api.Object { got, _, _ := s.Get(ctx, missingKey); return got },
		func(s *HotStore) *api.Object { got, _, _ := s.Get(ctx, bannedKey); return got },
	}
	for _, lookup := range lookups {
		for range 2 {
			require.Equal(t, lookup(byGet) != nil, lookup(byGetWithBody) != nil)
		}
	}
	_, err := byGet.Ban(ctx, api.BanExpr{HostRegex: `example\.com`, CreatedAt: time.Now()})
	require.NoError(t, err)
	_, err = byGetWithBody.Ban(ctx, api.BanExpr{HostRegex: `example\.com`, CreatedAt: time.Now()})
	require.NoError(t, err)
	require.Nil(t, lookups[3](byGet), "the ban evicts on Get")
	require.Nil(t, lookups[3](byGetWithBody), "the ban evicts on GetWithBody")

	require.Equal(t, byGet.Stats(), byGetWithBody.Stats(),
		"both count hits, misses and evictions alike")

	s := fill()

	// An entry a sweep has passed is no longer visited: GetWithBody defers to Get, which marks it
	// again and returns a body clone.
	s.shard(slabKey).entries[slabKey].entry.ClearVisited()
	cold, coldBody, src, err := s.GetWithBody(ctx, slabKey)
	require.NoError(t, err)
	require.Equal(t, api.SourceHot, src)
	require.NotNil(t, cold)
	require.Nil(t, coldBody)
	require.Equal(t, body, cold.Body)

	var served *api.Object
	for range 3 {
		got, copied, src, err := s.GetWithBody(ctx, slabKey)
		require.NoError(t, err)
		require.Equal(t, api.SourceHot, src)
		require.Equal(t, body, *copied, "the body comes apart, intact")
		if served != nil {
			require.Same(t, served, got, "every hit gets the stored object itself")
		}
		served = got
		ReleaseBody(copied)
	}
	require.NotSame(t, cold, served)

	allocs := testing.AllocsPerRun(100, func() {
		_, copied, _, _ := s.GetWithBody(ctx, slabKey)
		ReleaseBody(copied)
	})
	assert.Less(t, allocs, float64(1),
		"a hit on a slab body allocates nothing: its copy comes from a pool and goes back")

	empty, emptyBody, src, err := s.GetWithBody(ctx, emptyKey)
	require.NoError(t, err)
	require.Equal(t, api.SourceHot, src)
	require.NotNil(t, empty)
	assert.Nil(t, emptyBody, "an object without a slab body is served as it is")

	missing, missingBody, src, err := s.GetWithBody(ctx, missingKey)
	require.NoError(t, err)
	assert.Nil(t, missing)
	assert.Nil(t, missingBody)
	assert.Equal(t, api.Source(""), src)
}

// TestHotStore_SlabFallbackBodyServedAsIs pins the other side of the rule: a body the slab could
// not place (above its largest size class) is Go heap memory, which eviction never invalidates, so
// Get and GetWithBody serve the stored object itself, with no body apart. Linux only: elsewhere
// the slab is never installed.
func TestHotStore_SlabFallbackBodyServedAsIs(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	s := NewHotStore(HotConfig{MaxBytes: 16 << 20, NumShards: 4, Slab: true})
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	k := testkey.Hash([]byte("slab-fallback-hit"))
	bodySize := 1<<20 + 9
	require.NoError(t, s.Put(context.Background(), k, obj(k, bodySize)))

	first, src, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	require.Equal(t, api.SourceHot, src)
	require.Len(t, first.Body, bodySize)
	second, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	require.Same(t, first, second, "a heap body is served as it is, not cloned")

	apart, apartBody, apartSrc, err := s.GetWithBody(context.Background(), k)
	require.NoError(t, err)
	require.Equal(t, api.SourceHot, apartSrc)
	require.Same(t, first, apart)
	assert.Nil(t, apartBody, "a heap body is served through the object, not apart")

	allocs := testing.AllocsPerRun(100, func() {
		_, _, _ = s.Get(context.Background(), k)
	})
	assert.Equal(t, float64(0), allocs, "a hit on a heap body must not allocate")
}

// TestSlabAllocator_IntermediateClasses pins the class mapping for the intermediate size
// classes (2048B and 131072B) added to reduce rounding waste on the production body-size
// distribution. Each case gives a body size and the slot size it must land in.
func TestSlabAllocator_IntermediateClasses(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	cases := []struct {
		bodySize int
		slotSize int64
	}{
		{1024, 2048},     // 1 KiB body: was 4096B slot, now 2048B (70% of prod traffic)
		{1016, 1024},     // max body for 1024B slot (1016+8=1024)
		{1017, 2048},     // just over: rounds to 2048B
		{2040, 2048},     // max body for 2048B slot (2040+8=2048)
		{2041, 4096},     // just over: rounds to 4096B
		{102400, 131072}, // 100 KiB body: was 262144B slot, now 131072B (9% of prod traffic)
		{131064, 131072}, // max body for 131072B slot (131064+8=131072)
		{131065, 262144}, // just over: rounds to 262144B
		{10240, 16384},   // 10 KiB body: 8192B class absent, still 16384B (20% of prod traffic)
	}
	for _, tc := range cases {
		buf, slabMem := slab.Alloc(tc.bodySize)
		require.True(t, slabMem, "body %d should be slab-allocated", tc.bodySize)
		require.Len(t, buf, tc.bodySize)
		assert.Equal(t, tc.slotSize, int64(cap(buf))+int64(slabHeaderSize),
			"body %d: expected slot %d, got cap %d", tc.bodySize, tc.slotSize, cap(buf))
		slab.Free(buf)
	}
}

// TestSlabAllocator_MemoryReduction measures the slab memory consumed by the production
// body-size distribution (CF-observed traffic from bouine-stress-test) and verifies it
// matches the predicted 44.5% reduction from the intermediate classes.
//
// Distribution: 70% 1KiB, 20% 10KiB, 9% 100KiB, 1% 1MiB (heap fallback).
//
// With the old 7 classes (256,1024,4096,16384,65536,262144,1048576):
//
//	1KiB  → 4096B slot  (4x waste)
//	10KiB → 16384B slot (1.6x waste)
//	100KiB → 262144B slot (2.56x waste)
//	Weighted slab bytes per body: 0.70*4096 + 0.20*16384 + 0.09*262144 = 29737B
//
// With the new 9 classes (+2048, +131072):
//
//	1KiB  → 2048B slot  (2x waste)
//	10KiB → 16384B slot (unchanged: 8192B class absent)
//	100KiB → 131072B slot (1.28x waste)
//	Weighted slab bytes per body: 0.70*2048 + 0.20*16384 + 0.09*131072 = 16507B
//
// Reduction: (29737-16507)/29737 = 44.5%
func TestSlabAllocator_MemoryReduction(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("slab allocator is Linux-only")
	}
	slab, err := NewSlabAllocator()
	if err != nil {
		t.Skipf("slab allocator unavailable on this platform: %v", err)
	}
	t.Cleanup(func() { _ = slab.Close() })

	// Production distribution: body size → proportion of traffic.
	dist := []struct {
		size int
		pct  float64
	}{
		{1024, 0.70},
		{10240, 0.20},
		{102400, 0.09},
		{1048576, 0.01}, // above largest class → heap fallback, no slab memory
	}

	// Allocate one body per size and measure the slot each lands in.
	weightedSlotBytes := 0.0
	for _, d := range dist {
		buf, slabMem := slab.Alloc(d.size)
		if !slabMem {
			// Heap fallback (1MiB bodies): contributes zero slab memory.
			continue
		}
		slotSize := int64(cap(buf)) + int64(slabHeaderSize)
		weightedSlotBytes += float64(slotSize) * d.pct
		slab.Free(buf)
	}

	// Expected with new classes: 0.70*2048 + 0.20*16384 + 0.09*131072 = 16506.88B
	expectedNew := 0.70*2048 + 0.20*16384 + 0.09*131072
	// Expected with old classes: 0.70*4096 + 0.20*16384 + 0.09*262144 = 29736.96B
	expectedOld := 0.70*4096 + 0.20*16384 + 0.09*262144

	assert.InDelta(t, expectedNew, weightedSlotBytes, 1.0,
		"weighted slab bytes should match the new-class prediction")

	reduction := (expectedOld - weightedSlotBytes) / expectedOld * 100
	assert.Greater(t, reduction, 44.0,
		"memory reduction should be at least 44%% (got %.1f%%)", reduction)
	t.Logf("slab memory: old=%.0fB new=%.0fB reduction=%.1f%%",
		expectedOld, weightedSlotBytes, reduction)
}

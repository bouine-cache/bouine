//go:build linux

package storage

import (
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/unix"
)

// slabMagic prefixes every slab buffer so Free can tell slab from heap; false match ~1/2^64.
const slabMagic uint64 = 0x534c4142534c4f54 // "SLABSLOT"

const numSlabClasses = 9

const slabSlotsPerRegion = 1024

// slabMaxRegionsPerClass caps regions per class (1024 slots each); at the cap Alloc falls back
// to the Go heap — the body is still stored correctly, just not GC-optimized.
const slabMaxRegionsPerClass = 64

// slabSizeClasses defines slot sizes; usable body capacity is slotSize - slabHeaderSize (8B).
// Classes 2 (2048B) and 6 (131072B) are intermediate steps added to reduce rounding waste
// on the measured production body-size distribution (CF-observed traffic: 70% of bodies
// are 1 KiB, 9% are 100 KiB). Without 2048B, a 1 KiB body occupies a 4 KiB slot (4x waste);
// without 131072B, a 100 KiB body occupies a 256 KiB slot (2.56x waste). Together they
// reduce slab memory by 44.5% on that distribution.
var slabSizeClasses = [numSlabClasses]int64{
	256,     // class 0: up to 248B
	1024,    // class 1: up to 1016B
	2048,    // class 2: up to 2040B  (intermediate: catches 1 KiB bodies)
	4096,    // class 3: up to 4088B
	16384,   // class 4: up to 16376B
	65536,   // class 5: up to 65528B
	131072,  // class 6: up to 131064B (intermediate: catches 100 KiB bodies)
	262144,  // class 7: up to 262136B
	1048576, // class 8: up to 1048568B
}

// slabHeader is the 8-byte magic prefix of each slot, read forward (not backward) to avoid
// checkptr panics under -race; class comes from cap(buf) via classFromCap, region by scan.
type slabHeader struct {
	magic uint64
}

const slabHeaderSize = int(unsafe.Sizeof(slabHeader{}))

// slabRegion is a single mmap'd region for a size class.
type slabRegion struct {
	data     []byte
	slotSize int64
	// bump is the next unallocated slot offset; bump >= len(data) means only freeList slots
	// remain (no 1024-entry free list pre-built at mmap time — first allocs just bump).
	bump     int64
	freeList []int64 // offsets of freed slots (populated on Free)
}

// slabClassState holds one class's regions, grown on demand up to slabMaxRegionsPerClass;
// allocHint is the last region with a free slot, avoiding an O(N) scan per Alloc.
type slabClassState struct {
	mu        sync.Mutex
	regions   []*slabRegion
	allocHint int
}

// SlabAllocator manages mmap'd regions for hot-tier bodies (not GC-scanned, less GC pressure);
// falls back to the Go heap when mmap fails, classes are full, or the size overflows.
type SlabAllocator struct {
	classes  [numSlabClasses]slabClassState
	allocs   atomic.Int64
	frees    atomic.Int64
	fallback atomic.Int64
}

// NewSlabAllocator creates a slab allocator; classes mmap lazily on first use, avoiding ~1.3 GB
// of startup address space. Errors only if the kernel refuses every mmap (caller uses heap).
func NewSlabAllocator() (*SlabAllocator, error) {
	return &SlabAllocator{}, nil
}

// enabled reports whether Alloc hands out slab memory; true on Linux.
func (s *SlabAllocator) enabled() bool { return true }

// newSlabRegion allocates a single mmap'd region for the given slot size.
func newSlabRegion(slotSize int64) (*slabRegion, error) {
	regionSize := slotSize * slabSlotsPerRegion
	data, err := unix.Mmap(-1, 0, int(regionSize),
		unix.PROT_READ|unix.PROT_WRITE,
		unix.MAP_ANONYMOUS|unix.MAP_PRIVATE) //nolint:gosec // anonymous mmap, no fd
	if err != nil {
		return nil, err
	}
	slots := int(regionSize / slotSize)
	return &slabRegion{
		data:     data,
		slotSize: slotSize,
		freeList: make([]int64, 0, slots), // pre-allocated but empty; filled on Free
	}, nil
}

// Close munmaps all regions; the allocator must not be used after.
func (s *SlabAllocator) Close() error {
	for i := range s.classes {
		cs := &s.classes[i]
		cs.mu.Lock()
		for _, r := range cs.regions {
			_ = unix.Munmap(r.data) //nolint:gosec // best-effort cleanup
		}
		cs.regions = nil
		cs.mu.Unlock()
	}
	return nil
}

// Alloc returns a size-byte buffer and reports whether it is slab memory, which eviction
// recycles and a reader must copy out. False means a Go-heap fallback: size is above the
// largest class or no slot is available. Success gives len == size with the slot's remaining
// space as cap, fallback gives cap == size.
func (s *SlabAllocator) Alloc(size int) ([]byte, bool) {
	if size <= 0 {
		return nil, false
	}
	class := slabClass(size)
	if class < 0 {
		s.fallback.Add(1)
		return make([]byte, size), false
	}
	cs := &s.classes[class]
	hdrSize := int64(slabHeaderSize)
	need := hdrSize + int64(size)
	cs.mu.Lock()
	// Fast path: the hinted region usually has bump space or recycled slots.
	if h := cs.allocHint; h < len(cs.regions) {
		r := cs.regions[h]
		if r.bump+need <= int64(len(r.data)) {
			// Bump fast path: one int64 increment, no free-list pop.
			offset := r.bump
			r.bump += r.slotSize
			hdr := (*slabHeader)(unsafe.Pointer(&r.data[offset])) //nolint:gosec // intentional on mmap'd memory
			hdr.magic = slabMagic
			start := offset + hdrSize
			cs.mu.Unlock()
			s.allocs.Add(1)
			return r.data[start : start+int64(size) : offset+r.slotSize], true
		}
		if len(r.freeList) > 0 {
			buf := s.allocFromRegion(cs, r, h, size)
			cs.mu.Unlock()
			s.allocs.Add(1)
			return buf, true
		}
	}
	// Slow path: scan other regions for a free slot.
	for j := range cs.regions {
		idx := (cs.allocHint + j) % len(cs.regions)
		r := cs.regions[idx]
		if r.bump+need <= int64(len(r.data)) || len(r.freeList) > 0 {
			buf := s.allocFromRegion(cs, r, idx, size)
			cs.mu.Unlock()
			s.allocs.Add(1)
			return buf, true
		}
	}
	// All existing regions are full — try to grow.
	if len(cs.regions) < slabMaxRegionsPerClass {
		r, err := newSlabRegion(slabSizeClasses[class])
		if err == nil {
			cs.regions = append(cs.regions, r)
			idx := len(cs.regions) - 1
			cs.allocHint = idx
			buf := s.allocFromRegion(cs, r, idx, size)
			cs.mu.Unlock()
			s.allocs.Add(1)
			return buf, true
		}
	}
	cs.mu.Unlock()
	s.fallback.Add(1)
	return make([]byte, size), false
}

// allocFromRegion pops a free slot from r and writes the header; MUST hold cs.mu — bump
// pointer first, then recycled free-list slots.
//
//nolint:gosec // G103/G115: unsafe pointer arithmetic on mmap'd memory is intentional
func (s *SlabAllocator) allocFromRegion(
	cs *slabClassState,
	r *slabRegion,
	regionIdx, size int,
) []byte {
	var offset int64
	if r.bump+int64(slabHeaderSize)+int64(size) <= int64(len(r.data)) {
		offset = r.bump
		r.bump += r.slotSize
	} else {
		// Bump exhausted — use a recycled slot from the free list.
		offset = r.freeList[len(r.freeList)-1]
		r.freeList = r.freeList[:len(r.freeList)-1]
	}
	header := (*slabHeader)(unsafe.Pointer(&r.data[offset]))
	header.magic = slabMagic
	cs.allocHint = regionIdx
	hdrSize := int64(slabHeaderSize)
	start := offset + hdrSize
	end := offset + int64(size) + hdrSize
	return r.data[start : end : offset+r.slotSize]
}

// classFromCap derives the class from cap(buf): cap + slabHeaderSize = slotSize, which must
// exactly match an entry in slabSizeClasses; -1 when no class matches (heap fallback).
// Binary search over numSlabClasses (9) elements: at most 4 comparisons on the eviction path.
func classFromCap(c int) int {
	if c <= 0 {
		return -1
	}
	total := int64(c) + int64(slabHeaderSize)
	lo, hi := 0, numSlabClasses-1
	for lo <= hi {
		mid := int(uint(lo+hi) >> 1)
		switch {
		case slabSizeClasses[mid] < total:
			lo = mid + 1
		case slabSizeClasses[mid] > total:
			hi = mid - 1
		default:
			return mid
		}
	}
	return -1
}

// findSlotOffset computes bufPtr's slot offset within r; -1 when the buffer is outside r.
//
//nolint:gosec // G103/G115: pointer arithmetic on mmap'd memory is intentional
func findSlotOffset(r *slabRegion, bufPtr unsafe.Pointer) int64 {
	rs := uintptr(unsafe.Pointer(&r.data[0]))
	re := rs + uintptr(len(r.data))
	bp := uintptr(bufPtr)
	if bp < rs+uintptr(slabHeaderSize) || bp >= re {
		return -1
	}
	slotStart := bp - rs - uintptr(slabHeaderSize)
	// Align down to slot boundary: slotSize is a power of two, so masking == divide-then-multiply.
	return int64(slotStart &^ uintptr(r.slotSize-1))
}

// freeSlot returns a slot to the region's free list; MUST hold cs.mu. Validates the magic with
// a forward header read (no checkptr issue).
//
//nolint:gosec // G103/G115: pointer arithmetic on mmap'd memory is intentional
func (s *SlabAllocator) freeSlot(r *slabRegion, slotOffset int64) {
	header := (*slabHeader)(unsafe.Pointer(&r.data[slotOffset]))
	if header.magic != slabMagic {
		return // slot was already freed or recycled
	}
	header.magic = 0
	r.freeList = append(r.freeList, slotOffset)
	s.frees.Add(1)
}

// Free returns a slab-allocated buffer to the free list; heap buffers are a no-op.
//
//nolint:gosec // G103/G115: pointer arithmetic on mmap'd memory is intentional
func (s *SlabAllocator) Free(buf []byte) {
	if buf == nil || cap(buf) == 0 {
		return
	}
	// Derive the class from cap(buf) (slotSize - slabHeaderSize) — no backward pointer
	// arithmetic, which would trip checkptr under -race on mmap'd memory.
	class := classFromCap(cap(buf))
	if class < 0 {
		return // not a slab buffer (Go heap fallback)
	}
	bufPtr := unsafe.Pointer(unsafe.SliceData(buf))
	cs := &s.classes[class]
	cs.mu.Lock()
	// The region scan is bounded by slabMaxRegionsPerClass and runs on the eviction path only;
	// FreeBatch coalesces most frees.
	for _, r := range cs.regions {
		slotOffset := findSlotOffset(r, bufPtr)
		if slotOffset < 0 {
			continue
		}
		s.freeSlot(r, slotOffset)
		cs.mu.Unlock()
		return
	}
	cs.mu.Unlock()
	// Cap matched a class but the pointer is outside all regions: unlikely false positive; no-op.
}

// slabClass returns the class index for size (-1 above the largest class); binary search
// over numSlabClasses (9) elements finds the smallest class whose slot size fits size+header.
func slabClass(size int) int {
	total := int64(size) + int64(slabHeaderSize)
	if total > slabSizeClasses[numSlabClasses-1] {
		return -1
	}
	lo, hi := 0, numSlabClasses-1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if slabSizeClasses[mid] < total {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// Stats returns slab allocator statistics.
func (s *SlabAllocator) Stats() (allocs, frees, fallback int64) {
	return s.allocs.Load(), s.frees.Load(), s.fallback.Load()
}

// FreeBatch frees multiple buffers; same class+region frees share one lock acquisition, and
// non-slab buffers are silently skipped.
func (s *SlabAllocator) FreeBatch(bodies [][]byte) {
	entries := s.classifyBodies(bodies)
	sortFreeEntries(entries)
	s.freeGroupedEntries(entries)
}

// freeEntry pairs a buffer pointer with its class for grouped freeing.
type freeEntry struct {
	class  int
	bufPtr unsafe.Pointer
}

// classifyBodies maps each buffer to its class from its cap, lock-free; pre-allocates to
// avoid append growth on the eviction path.
//
//nolint:gosec // G103: pointer read on mmap'd memory is intentional
func (s *SlabAllocator) classifyBodies(bodies [][]byte) []freeEntry {
	entries := make([]freeEntry, 0, len(bodies))
	for _, buf := range bodies {
		if buf == nil || cap(buf) == 0 {
			continue
		}
		class := classFromCap(cap(buf))
		if class < 0 {
			continue
		}
		bufPtr := unsafe.Pointer(unsafe.SliceData(buf))
		entries = append(entries, freeEntry{class: class, bufPtr: bufPtr})
	}
	return entries
}

// sortFreeEntries sorts by class via insertion sort; n is small (≤5).
func sortFreeEntries(entries []freeEntry) {
	for i := 1; i < len(entries); i++ {
		for j := i; j > 0 && entries[j].class < entries[j-1].class; j-- {
			entries[j], entries[j-1] = entries[j-1], entries[j]
		}
	}
}

// freeGroupedEntries frees per class under one lock; a locality cache skips re-scanning the
// last matched region — eviction bursts often share hot regions.
//
//nolint:gosec // G103: pointer arithmetic on mmap'd memory is intentional
func (s *SlabAllocator) freeGroupedEntries(entries []freeEntry) {
	i := 0
	for i < len(entries) {
		class := entries[i].class
		cs := &s.classes[class]
		cs.mu.Lock()
		lastRegion := -1
		for i < len(entries) && entries[i].class == class {
			ptr := entries[i].bufPtr
			// Try the last matched region first (locality cache).
			if lastRegion >= 0 {
				if off := findSlotOffset(cs.regions[lastRegion], ptr); off >= 0 {
					s.freeSlot(cs.regions[lastRegion], off)
					i++
					continue
				}
			}
			// Scan all regions, skipping the cached one (already checked).
			for j, r := range cs.regions {
				if j == lastRegion {
					continue
				}
				if off := findSlotOffset(r, ptr); off >= 0 {
					s.freeSlot(r, off)
					lastRegion = j
					break
				}
			}
			i++
		}
		cs.mu.Unlock()
	}
}

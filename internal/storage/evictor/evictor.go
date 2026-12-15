// Package evictor defines the shared data structures and interface for per-tier eviction
// policies. Entry is the linked-list node the hot and warm tiers embed with their per-key
// metadata; visited is atomic.Bool so the hit-path fast path can read it under the shard read
// lock without racing the eviction path's write-lock writes. List is the interface concrete
// policies (sieve.List, cachaner.List) implement — the hit-path fast path bypasses it (reads
// Entry.Visited() directly); dispatch happens only on the slow path and eviction path. Unstable.
package evictor

import (
	"sync"
	"sync/atomic"
)

// Entry is a node in an eviction list, exported for the tiers to embed with their per-key
// metadata. visited is atomic.Bool (readable under RLock); ioBits is a plain uint32 packing a
// 3-bit freq counter for freq-aware policies (cachaner), write-lock only — it fills the padding
// slot after atomic.Bool, so Entry stays 40B with zero SIEVE overhead (16B key + 4+4 + 8 + 8).
type Entry[K comparable] struct {
	Key     K
	prev    *Entry[K]
	next    *Entry[K]
	visited atomic.Bool // safe to read under RLock; written under WLock
	ioBits  uint32      // freq packing (cachaner); zero under SIEVE; WLock-only
}

// Visited returns the visited bit; safe under the shard read lock.
func (e *Entry[K]) Visited() bool { return e.visited.Load() }

// MarkVisited sets the visited bit; safe under a read lock (atomic store).
func (e *Entry[K]) MarkVisited() { e.visited.Store(true) }

// ClearVisited clears the visited bit (SIEVE second chance); caller MUST hold the write lock.
func (e *Entry[K]) ClearVisited() { e.visited.Store(false) }

// Reset clears all fields for pool reuse without stale state; caller MUST hold the write lock.
func (e *Entry[K]) Reset() {
	e.Key = *new(K)
	e.visited.Store(false)
	e.ioBits = 0
	e.prev = nil
	e.next = nil
}

// IOBits returns the packed freq field; write-lock only (plain uint32). Exported for testing.
func (e *Entry[K]) IOBits() uint32 { return e.ioBits }

// SetIOBits stores val; caller MUST hold the shard write lock.
func (e *Entry[K]) SetIOBits(val uint32) { e.ioBits = val }

// Prev returns the previous entry in the list (nil at the head).
func (e *Entry[K]) Prev() *Entry[K] { return e.prev }

// Next returns the next entry in the list (nil at the tail).
func (e *Entry[K]) Next() *Entry[K] { return e.next }

// SetPrev sets the previous-entry pointer; used by List implementations under the write lock.
func (e *Entry[K]) SetPrev(p *Entry[K]) { e.prev = p }

// SetNext sets the next-entry pointer; used by List implementations under the write lock.
func (e *Entry[K]) SetNext(n *Entry[K]) { e.next = n }

// List is the eviction-policy interface (sieve.List, cachaner.List); tiers dispatch insertion,
// access recording, and eviction through it — the hit-path fast path reads Entry.Visited()
// directly instead of dispatching.
type List[K comparable] interface {
	// Access records an access to key: existing entries get visited set (freq incremented for
	// freq-aware policies); new keys insert at the head. Returns the entry and whether newly inserted.
	Access(key K, lookup func(K) *Entry[K]) (*Entry[K], bool)

	// EvictBounded removes and returns an evicted key, scanning at most maxProbes entries; zero
	// key + false when empty or nothing evictable within the budget.
	EvictBounded(maxProbes int) (K, bool)

	// Remove explicitly removes an entry (Delete/reaper/ban, not eviction).
	Remove(e *Entry[K])

	// Len returns the number of entries.
	Len() int

	// Clear removes all entries, returning them to the pool.
	Clear()
}

// NewEntryPool returns a pool of fresh Entry[K] values, recycling them across insert/remove
// cycles to avoid per-Access allocation.
func NewEntryPool[K comparable]() *EntryPool[K] {
	return &EntryPool[K]{
		pool: sync.Pool{
			New: func() any { return new(Entry[K]) },
		},
	}
}

// EntryPool is a typed wrapper around sync.Pool for Entry[K] values.
type EntryPool[K comparable] struct {
	pool sync.Pool
}

// Get returns a reset Entry from the pool.
func (p *EntryPool[K]) Get() *Entry[K] {
	e := p.pool.Get().(*Entry[K])
	e.Reset()
	return e
}

// Put returns e to the pool. Callers MUST NOT reference e after Put.
func (p *EntryPool[K]) Put(e *Entry[K]) {
	p.pool.Put(e)
}

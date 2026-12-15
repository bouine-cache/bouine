// Package sieve implements the SIEVE cache eviction policy: near-LRU-K, O(1) amortized with
// O(maxSweepProbes) worst case, over a doubly-linked list with a single visited bit and a hand
// pointer — visited entries get a second chance (bit cleared), unvisited ones are evicted. Only
// SIEVE lives here; both tiers use it via evictor.List (pluggable framework: ADR-0031).
// Reference: "SIEVE is Simpler than LRU: an Efficient Turn-Key Eviction Algorithm for Web
// Caches" (Zhang et al., NSDI 2024).
package sieve

import (
	"github.com/bouine-cache/bouine/internal/storage/evictor"
)

// List is a SIEVE eviction list; NOT goroutine-safe — the caller (per-shard hot tier or warm
// tier) holds the lock for mutations. Visited() reads are safe under the shard read lock.
type List[K comparable] struct {
	head *evictor.Entry[K]
	tail *evictor.Entry[K]
	hand *evictor.Entry[K]
	pool *evictor.EntryPool[K]
	len  int
}

// NewList creates an empty SIEVE list.
func NewList[K comparable]() *List[K] {
	return &List[K]{pool: evictor.NewEntryPool[K]()}
}

// Clear removes all entries to the pool, resetting the list in place (compaction reuse).
func (l *List[K]) Clear() {
	for l.head != nil {
		e := l.head
		l.head = e.Next()
		l.pool.Put(e)
	}
	l.head = nil
	l.tail = nil
	l.hand = nil
	l.len = 0
}

// Len returns the number of entries.
func (l *List[K]) Len() int { return l.len }

// Access records an access: existing entries get visited set; new keys insert at the head.
// Returns the entry and whether it was newly inserted.
func (l *List[K]) Access(key K, lookup func(K) *evictor.Entry[K]) (*evictor.Entry[K], bool) {
	if e := lookup(key); e != nil {
		e.MarkVisited()
		return e, false
	}
	e := l.pool.Get()
	e.Key = key
	l.pushHead(e)
	return e, true
}

// EvictBounded removes and returns an evicted key, scanning at most maxProbes entries (write
// lock held as for Evict). A capped sweep may return (zero, false) with evictable entries
// elsewhere — callers treat that as a budget overshoot (hot tier) or ErrOverBudget (warm tier).
// The hand advances and clears visited during the sweep, so the next call resumes near its
// position and typically finds a victim within a few probes.
func (l *List[K]) EvictBounded(maxProbes int) (K, bool) {
	if l.len == 0 || maxProbes <= 0 {
		var zero K
		return zero, false
	}

	if l.hand == nil {
		l.hand = l.tail
	}

	for range maxProbes {
		cur := l.hand
		if cur == nil {
			l.hand = l.tail
			cur = l.hand
			if cur == nil {
				var zero K
				return zero, false
			}
		}

		if !cur.Visited() {
			l.hand = cur.Prev()
			l.remove(cur)
			key := cur.Key
			l.pool.Put(cur)
			return key, true
		}

		cur.ClearVisited()
		l.hand = cur.Prev()
		if l.hand == nil {
			l.hand = l.tail
		}
	}

	var zero K
	return zero, false
}

// Remove explicitly removes an entry (Delete operations, not eviction).
func (l *List[K]) Remove(e *evictor.Entry[K]) {
	if e == nil {
		return
	}
	if l.hand == e {
		l.hand = e.Prev()
	}
	l.remove(e)
	l.pool.Put(e)
}

func (l *List[K]) pushHead(e *evictor.Entry[K]) {
	e.SetPrev(nil)
	e.SetNext(l.head)
	if l.head != nil {
		l.head.SetPrev(e)
	}
	l.head = e
	if l.tail == nil {
		l.tail = e
	}
	l.len++
}

func (l *List[K]) remove(e *evictor.Entry[K]) {
	if e.Prev() != nil {
		e.Prev().SetNext(e.Next())
	} else {
		l.head = e.Next()
	}
	if e.Next() != nil {
		e.Next().SetPrev(e.Prev())
	} else {
		l.tail = e.Prev()
	}
	e.SetPrev(nil)
	e.SetNext(nil)
	l.len--
}

// Package cachaner implements the cachaner eviction policy — SIEVE with a 3-bit saturating
// frequency counter packed into evictor.Entry's ioBits (unused under plain SIEVE), giving hot
// objects up to 7 second chances per sweep pass vs SIEVE's 1.
//
// freq (bits 0-2, saturating at 7) increments on each slow-path Access. Eviction sweep:
// visited=true → clear visited, skip (SIEVE's free pass); visited=false, freq>0 → freq--, skip;
// visited=false, freq=0 → evict. The RLock fast path checks Visited() exactly like SIEVE (no
// ioBits read); freq is touched only under the write lock, so no atomics. Framework: ADR-0031.
package cachaner

import (
	"github.com/bouine-cache/bouine/internal/storage/evictor"
)

// ioBits layout: bits 0-2 = freq (0-7), upper bits always zero — so ioBits *is* freq as a raw
// uint32 and inc/dec use plain arithmetic (+1/-1), avoiding mask-truncate-pack on every access.
const (
	freqMask uint32 = 0x7
	maxFreq  uint8  = 7
)

// List is a cachaner eviction list; NOT goroutine-safe — the caller holds the lock.
type List[K comparable] struct {
	head *evictor.Entry[K]
	tail *evictor.Entry[K]
	hand *evictor.Entry[K]
	pool *evictor.EntryPool[K]
	len  int
}

// NewList creates an empty cachaner list.
func NewList[K comparable]() *List[K] {
	return &List[K]{
		pool: evictor.NewEntryPool[K](),
	}
}

// Clear removes all entries from the list, returning them to the pool.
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

// Access records an access: existing entries increment freq (saturating at 7) and set visited;
// new keys insert at the head with freq=0.
func (l *List[K]) Access(key K, lookup func(K) *evictor.Entry[K]) (*evictor.Entry[K], bool) {
	if e := lookup(key); e != nil {
		l.incrementFreq(e)
		e.MarkVisited()
		return e, false
	}
	e := l.pool.Get()
	e.Key = key
	l.pushHead(e)
	return e, true
}

// Evict removes and returns an evicted key. The budget is len*(maxFreq+2): one sweep to clear
// visited bits, up to maxFreq to exhaust freq chances, one to find a cold entry — O(maxFreq*len)
// worst case vs SIEVE's O(2*len).
func (l *List[K]) Evict() (K, bool) {
	return l.EvictBounded(l.len * (int(maxFreq) + 2))
}

// EvictBounded removes and returns an evicted key, scanning at most maxProbes (write lock held).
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

		if cur.Visited() {
			// Accessed since last sweep — give a free pass (same as SIEVE).
			cur.ClearVisited()
			l.hand = cur.Prev()
			if l.hand == nil {
				l.hand = l.tail
			}
			continue
		}

		bits := cur.IOBits()
		if bits > 0 {
			// Extra second chance from freq; bits is freq (upper bits zero), so a plain decrement is safe.
			cur.SetIOBits(bits - 1)
			l.hand = cur.Prev()
			if l.hand == nil {
				l.hand = l.tail
			}
			continue
		}

		// Cold entry (freq=0, not visited) — evict it.
		l.hand = cur.Prev()
		l.remove(cur)
		key := cur.Key
		l.pool.Put(cur)
		return key, true
	}

	var zero K
	return zero, false
}

// Remove explicitly removes an entry (Delete/reaper/ban, not eviction).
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

// Defer moves an entry to the head unchanged (no pool return) — policies skipping an entry
// and giving it another chance use this.
func (l *List[K]) Defer(e *evictor.Entry[K]) {
	if e == nil {
		return
	}
	if l.hand == e {
		l.hand = e.Prev()
	}
	l.remove(e)
	l.pushHead(e)
}

// incrementFreq increments freq, saturating at maxFreq (write lock; plain uint32, no atomics).
// Upper bits are zero, so bits+1 cannot carry while bits < 7 — the early return guarantees it.
func (l *List[K]) incrementFreq(e *evictor.Entry[K]) {
	bits := e.IOBits()
	if bits >= uint32(maxFreq) {
		return
	}
	e.SetIOBits(bits + 1)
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

// unpackFreq extracts the 3-bit freq value from ioBits. Used by tests
// to verify freq state without reaching into the raw field.
func unpackFreq(bits uint32) uint8 {
	return uint8(bits & freqMask) //nolint:gosec // G115: 3-bit value, max 7
}

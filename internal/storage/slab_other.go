//go:build !linux

package storage

import "sync/atomic"

// SlabAllocator is a no-op off Linux: Alloc returns nil, Free does nothing (GC handles it).
type SlabAllocator struct {
	allocs   atomic.Int64
	frees    atomic.Int64
	fallback atomic.Int64
}

// NewSlabAllocator creates a no-op slab allocator off Linux.
func NewSlabAllocator() (*SlabAllocator, error) {
	return &SlabAllocator{}, nil
}

// Close is a no-op off Linux.
func (s *SlabAllocator) Close() error { return nil }

// enabled reports whether Alloc hands out slab memory; false off Linux, where Alloc is a no-op.
func (s *SlabAllocator) enabled() bool { return false }

// Alloc returns nothing off Linux (nil, false): the caller keeps the original body without a
// pointless copy.
func (s *SlabAllocator) Alloc(_ int) ([]byte, bool) {
	return nil, false
}

// Free is a no-op off Linux.
func (s *SlabAllocator) Free(_ []byte) {}

// FreeBatch is a no-op off Linux.
func (s *SlabAllocator) FreeBatch(_ [][]byte) {}

// Stats returns zero stats off Linux.
func (s *SlabAllocator) Stats() (allocs, frees, fallback int64) {
	return s.allocs.Load(), s.frees.Load(), s.fallback.Load()
}

// slabHeaderSize mirrors the Linux slab header (slab_linux.go) so
// platform-shared tests typecheck off Linux; the value is only ever
// asserted in Linux-gated test bodies (the tests skip off Linux).
const slabHeaderSize = 8

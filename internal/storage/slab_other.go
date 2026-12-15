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

// Alloc returns nil off Linux — the caller keeps the original body without a pointless copy.
func (s *SlabAllocator) Alloc(_ int) []byte {
	return nil
}

// Free is a no-op off Linux.
func (s *SlabAllocator) Free(_ []byte) {}

// FreeBatch is a no-op off Linux.
func (s *SlabAllocator) FreeBatch(_ [][]byte) {}

// Stats returns zero stats off Linux.
func (s *SlabAllocator) Stats() (allocs, frees, fallback int64) {
	return s.allocs.Load(), s.frees.Load(), s.fallback.Load()
}

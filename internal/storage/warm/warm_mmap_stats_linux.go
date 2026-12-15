//go:build linux

package warm

import (
	"unsafe"

	"golang.org/x/sys/unix"
)

// MmapStats returns total resident bytes across mapped segments and the net resident-page
// increase since the last call — net new residency, NOT page faults (steady-state refault cycles
// are invisible; only a growing working set shows). Poll periodically for the mmap gauges;
// safe with Get (holds s.mu.RLock). Zeros when nothing is mapped.
func (s *Store) MmapStats() (residentBytes int64, residentPageDelta int64) {
	pageSize := int64(unix.Getpagesize())
	s.mu.RLock()
	defer s.mu.RUnlock()
	var totalResidentPages int64
	for _, seg := range s.segs {
		ref := seg.mmap.Load()
		if ref == nil || len(ref.data) == 0 {
			continue
		}
		numPages := (len(ref.data) + int(pageSize) - 1) / int(pageSize)
		vec := make([]byte, numPages)
		//nolint:gosec // mincore requires a pointer to the mmap'd region; ref.data is a valid mmap slice
		_, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&ref.data[0])), uintptr(len(ref.data)), uintptr(unsafe.Pointer(&vec[0])))
		if errno != 0 {
			continue
		}
		for _, b := range vec {
			if b&0x01 != 0 {
				totalResidentPages++
			}
		}
	}
	residentBytes = totalResidentPages * pageSize
	prev := s.mmapPrevResidentPages.Swap(totalResidentPages)
	if totalResidentPages > prev {
		residentPageDelta = totalResidentPages - prev
	}
	return residentBytes, residentPageDelta
}

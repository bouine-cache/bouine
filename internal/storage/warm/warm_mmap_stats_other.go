//go:build !linux

package warm

// MmapStats returns zeros off Linux (no mmap reads); see warm_mmap_stats_linux.go.
func (s *Store) MmapStats() (residentBytes int64, residentPageDelta int64) {
	return 0, 0
}

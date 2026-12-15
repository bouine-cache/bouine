//go:build !linux

package warm

// tryMmap is a no-op off Linux; seg.mmap stays nil and reads fall back to pread.
func (seg *Segment) tryMmap() {}

// munmap is a no-op off Linux.
func (seg *Segment) munmap() {}

// munmapAll is a no-op off Linux; iterates to keep the code path consistent.
func munmapAll(segs []*Segment) {
	for _, seg := range segs {
		seg.munmap()
	}
}

// readRecordAtMmap returns nil, nil off Linux — callers fall back to pread.
func readRecordAtMmap(seg *Segment, offset int64, size int64) (*Record, error) {
	return nil, nil
}

// ensureMmapOpened is a no-op off Linux.
func (seg *Segment) ensureMmapOpened(isActive bool) {}

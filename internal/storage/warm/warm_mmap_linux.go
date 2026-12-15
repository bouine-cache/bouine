//go:build linux

package warm

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"golang.org/x/sys/unix"

	"github.com/bouine-cache/bouine/internal/platform"
	"github.com/bouine-cache/bouine/pkg/api"
)

// tryMmap maps the sealed segment read-only (MAP_SHARED, MADV_RANDOM) for zero-syscall reads;
// on failure seg.mmap stays nil and reads fall back to pread. seg.mu serializes concurrent
// callers — the double-check after Lock prevents duplicate mappings.
func (seg *Segment) tryMmap() {
	if seg.mmap.Load() != nil {
		return
	}
	seg.mu.Lock()
	defer seg.mu.Unlock()
	if seg.mmap.Load() != nil || seg.size <= 0 || seg.f == nil {
		return
	}
	data, err := unix.Mmap(int(seg.f.Fd()), 0, int(seg.size),
		unix.PROT_READ, unix.MAP_SHARED|platform.MmapPopulate) //nolint:gosec // fd is a small non-negative integer
	if err != nil {
		return
	}
	_ = unix.Madvise(data, unix.MADV_RANDOM)
	seg.mmap.Store(&mmapRef{data: data})
}

// munmap removes the mapping; caller MUST hold s.mu.Lock (blocks readers and tryMmap).
// Swap(nil) retrieves the old mapping for munmap while clearing the pointer.
func (seg *Segment) munmap() {
	ref := seg.mmap.Swap(nil)
	if ref == nil {
		return
	}
	_ = unix.Munmap(ref.data)
}

// munmapAll removes all mappings (Compact, Close); caller MUST hold s.mu.Lock().
func munmapAll(segs []*Segment) {
	for _, seg := range segs {
		seg.munmap()
	}
}

// readRecordAtMmap reads a record from the mapping; nil,nil when unmapped (caller falls back
// to pread). The body is copied out — Compact may munmap once s.mu.RLock is released. mmap.Load()
// is race-free, *mmapRef is immutable, and the memory is valid while the caller holds RLock.
func readRecordAtMmap(seg *Segment, offset int64, size int64) (*Record, error) {
	ref := seg.mmap.Load()
	if ref == nil || size <= 0 {
		return nil, nil
	}
	mmapData := ref.data
	if offset+size > int64(len(mmapData)) {
		return nil, ErrTornRecord
	}
	if size < int64(HeaderLen+FooterLen) {
		return nil, ErrTornRecord
	}
	data := mmapData[offset : offset+size]

	magic := binary.LittleEndian.Uint32(data[0:4])
	var key api.Key
	copy(key[:], data[4:20])
	bodyLen := binary.LittleEndian.Uint32(data[20:24])

	if uint64(bodyLen) > uint64(len(data))-uint64(HeaderLen+FooterLen) {
		return nil, ErrTornRecord
	}

	body := make([]byte, bodyLen)
	copy(body, data[HeaderLen:HeaderLen+bodyLen])

	storedCRC := binary.LittleEndian.Uint32(data[len(data)-FooterLen:])
	if crc32.Checksum(data[:len(data)-FooterLen], crcTable) != storedCRC {
		return nil, fmt.Errorf("warm: CRC mismatch at seg %d offset %d", seg.ID, offset)
	}

	return &Record{
		Key:    key,
		Body:   body,
		IsTomb: magic == magicDead,
		Offset: offset,
		SegID:  seg.ID,
	}, nil
}

// ensureMmapOpened lazily maps inactive segments not mmap'd at creation (compaction/replay);
// caller holds s.mu and has already done seg.readers.Add(1) so the fd survives fdCache eviction.
func (seg *Segment) ensureMmapOpened(isActive bool) {
	if isActive || seg.mmap.Load() != nil {
		return
	}
	_ = seg.ensureOpen()
	seg.tryMmap()
}

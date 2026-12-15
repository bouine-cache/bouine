// Package warm implements the L1 warm-tier disk storage: cache objects in append-only segmented
// files (default 64 MiB each), read via mmap during scans and written with regular file I/O, with
// a CRC32C footer per record. Record layout (little-endian):
//
//	[4]  magic      0x424F5549 ("BOUI")
//	[16] key        api.Key (128-bit)
//	[4]  body_len   uint32
//	[N]  body       []byte
//	[4]  crc32c     checksum of (magic + key + body_len + body)
//
// Tombstones are records with body_len=0 and magic 0x44454144 ("DEAD"); compaction rewrites live
// records into a new segment, skipping tombstones and superseded keys. Concurrency: s.mu guards
// the segment list, s.idxMu the index. Compact holds s.mu.Lock throughout — a concurrent
// Put/Delete creating segments or entries the swap would drop is data loss (issue #280).
// CompactSegment (#499) scans non-active segments under RLock and holds Lock only for the
// millisecond-scale swap, so Get/Put/Delete run during the scan.
package warm

import (
	"container/list"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/platform"
	"github.com/bouine-cache/bouine/internal/storage/cachaner"
	"github.com/bouine-cache/bouine/internal/storage/evictor"
	"github.com/bouine-cache/bouine/internal/storage/sieve"
	"github.com/bouine-cache/bouine/pkg/api"
)

const (
	magicLive uint32 = 0x424F5549 // "BOUI"
	magicDead uint32 = 0x44454144 // "DEAD"
	// HeaderLen is the record header size in bytes (magic 4 + key 16 + body_len 4); wire format.
	HeaderLen = 4 + 16 + 4
	// FooterLen is the record footer size in bytes (crc32c), exported alongside HeaderLen.
	FooterLen = 4
	segExt    = ".seg"
	// maxWarmEvictSkips bounds protected entries SIEVE may skip hunting for a victim — O(1)
	// worst case under idxMu even when most entries are protected. Mirrors the hot tier.
	maxWarmEvictSkips = 16
	// maxSweepProbes caps SIEVE entries scanned per Evict (all-visited lists would sweep O(N));
	// ~256 chases worst case. ADR 0026.
	maxSweepProbes = 256
)

// EstimatedWarmLocHeapBytes is the approximate Go heap cost per warm index entry (warmLoc ~40B
// + map ~58B + evictor.Entry 40B ≈ 138B, rounded to 160). Also inlined in config/loader.go
// (ResolveWarmMaxEntries) to avoid a circular import.
const EstimatedWarmLocHeapBytes = 160

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// pwritevFn is the scatter-gather write used by writeRecordAt; tests override it to simulate
// short writes and I/O errors. Package-level mutable state (AGENTS.md §2.3 exception), tests only.
var pwritevFn = platform.Pwritev

// recordHdrPool pools the fixed 24-byte header buffer for readRecordAt — read, parsed, and
// discarded on every warm read; without pooling it's a per-call alloc on the peer-fetch path
// (issue #187, fix #4).
var recordHdrPool = sync.Pool{
	New: func() any {
		buf := make([]byte, HeaderLen)
		return &buf
	},
}

// recordFootPool pools the fixed 4-byte footer buffer; same rationale as recordHdrPool.
var recordFootPool = sync.Pool{
	New: func() any {
		buf := make([]byte, FooterLen)
		return &buf
	},
}

// ErrTornRecord marks a partial trailing record (torn write): treat the index entry as stale
// (drop it, return a miss) rather than a hard error, mirroring wal.Replay's partial handling.
var ErrTornRecord = errors.New("warm: torn trailing record")

// ErrOverBudget marks an append that would exceed MaxBytes: callers evict, trigger compaction,
// or skip the warm write (the acceleration tier already holds the object).
var ErrOverBudget = errors.New("warm: over maxBytes budget")

// errSegFull is returned when the active segment is full: the caller releases s.mu.RLock,
// creates a segment via newSegment (s.mu.Lock), re-acquires RLock, and retries.
var errSegFull = errors.New("warm: active segment full")

// Record is a single warm-tier entry read from a segment.
type Record struct {
	Body   []byte
	Offset int64
	SegID  int
	Key    api.Key
	IsTomb bool
}

// mmapRef wraps the mmap'd []byte for atomic.Pointer storage; immutable after creation.
type mmapRef struct {
	//nolint:unused // accessed only in warm_mmap_linux.go (build-tag split)
	data []byte
}

// Segment is an append-only file on disk.
type Segment struct {
	f *os.File
	// mmap is a persistent MAP_SHARED mapping for zero-syscall point reads on sealed segments;
	// atomic.Pointer for race-free RLock access. Valid after fd close (POSIX); only Compact and
	// Close munmap (under s.mu.Lock, which excludes RLock holders). nil on non-Linux, before
	// init, or while the segment is active.
	mmap     atomic.Pointer[mmapRef]
	Path     string
	size     int64
	maxBytes int64
	ID       int
	mu       sync.Mutex
	opened   atomic.Bool
	// readers counts in-flight reads on this fd; fdCache checks it before eviction — non-zero
	// means the fd cannot be closed safely.
	readers atomic.Int32
}

// ensureOpen opens the segment if needed; caller holds s.mu so Compact can't swap mid-open.
func (seg *Segment) ensureOpen() error {
	if seg.opened.Load() {
		return nil
	}
	seg.mu.Lock()
	defer seg.mu.Unlock()
	return seg.openLocked()
}

// openLocked opens the segment file if not already open; the caller MUST hold seg.mu.
func (seg *Segment) openLocked() error {
	if seg.f != nil {
		return nil
	}
	f, err := os.OpenFile(seg.Path, os.O_RDWR, 0o600) //nolint:gosec // operator-configured path
	if err != nil {
		return fmt.Errorf("warm: open %s: %w", seg.Path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("warm: stat %s: %w", seg.Path, err)
	}
	_ = platform.FadviseRandom(int(f.Fd()), 0, 0) //nolint:gosec // fd from os.OpenFile; hint kernel for random-access reads
	seg.f = f
	seg.size = info.Size()
	seg.opened.Store(true)
	return nil
}

// closeIfIdle closes the fd when no readers are in flight (true when closed or nil); false when
// a reader raced the check — the fd stays open and re-enters the cache on the next touch.
func (seg *Segment) closeIfIdle() bool {
	seg.mu.Lock()
	defer seg.mu.Unlock()
	if seg.f == nil {
		return true
	}
	if seg.readers.Load() > 0 {
		return false
	}
	_ = seg.f.Close()
	seg.f = nil
	seg.opened.Store(false)
	return true
}

// Close closes the segment file if open; safe on unopened segments.
func (seg *Segment) Close() error {
	seg.mu.Lock()
	defer seg.mu.Unlock()
	if seg.f == nil {
		return nil
	}
	err := seg.f.Close()
	seg.f = nil
	seg.opened.Store(false)
	return err
}

// fdCache is a bounded LRU of open segment fds, preventing unbounded FD growth. Eviction skips
// in-flight readers (moved to the LRU front); a reader racing the check leaves the fd open,
// re-added on the next touch. Own mutex, so eviction doesn't block segment lookups.
type fdCache struct {
	entries  map[int]*list.Element
	lru      *list.List
	capacity int
	mu       sync.Mutex
}

// newFDCache creates an FD cache; capacity <= 0 means unlimited (no eviction).
func newFDCache(capacity int) *fdCache {
	if capacity < 0 {
		capacity = 0
	}
	return &fdCache{
		capacity: capacity,
		entries:  make(map[int]*list.Element),
		lru:      list.New(),
	}
}

// touch moves seg to the LRU front (adding it if absent) and evicts LRU entries with zero
// readers until under capacity or none evictable. Call after ensureOpen succeeds.
func (c *fdCache) touch(seg *Segment) {
	if c == nil || c.capacity == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[seg.ID]; ok {
		c.lru.MoveToFront(el)
		return
	}
	el := c.lru.PushFront(seg)
	c.entries[seg.ID] = el
	moved := 0
	for c.lru.Len() > c.capacity {
		if moved >= c.lru.Len() {
			break // all entries have active readers
		}
		back := c.lru.Back()
		if back == nil {
			break
		}
		candidate := back.Value.(*Segment)
		if candidate.readers.Load() > 0 {
			c.lru.MoveToFront(back)
			moved++
			continue
		}
		c.lru.Remove(back)
		delete(c.entries, candidate.ID)
		moved = 0
		// closeIfIdle rechecks readers under seg.mu; a racing reader leaves the fd open,
		// out of the cache until the next touch re-adds it.
		if !candidate.closeIfIdle() {
			continue
		}
	}
}

// clear removes all entries without closing them; Compact and Close handle closing.
func (c *fdCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[int]*list.Element)
	c.lru = list.New()
}

// remove drops a segment from the cache without closing its fd.
func (c *fdCache) remove(segID int) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[segID]; ok {
		c.lru.Remove(el)
		delete(c.entries, segID)
	}
}

// Len returns the number of entries in the cache.
func (c *fdCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Len()
}

// warmLoc is the index entry: size is the on-disk record size (Delete subtracts it without
// re-reading), entry is the SIEVE node (visited set atomically by Get under idxMu.RLock), and
// protected marks faster-tier-backed entries — Evict skips them to avoid immediate re-sync.
type warmLoc struct {
	entry     *evictor.Entry[api.Key]
	offset    int64
	size      int64
	segID     int
	protected bool
}

// Store is the warm-tier disk store.
type Store struct {
	// evictList is the SIEVE list: visited set atomically under RLock, Put inserts, Evict sweeps.
	evictList evictor.List[api.Key]
	segByID   map[int]*Segment // O(1) segment lookup by ID, kept in sync with segs
	index     map[api.Key]warmLoc
	// OnEvict fires with the evicted key after evictOne removes the index entry and writes the
	// tombstone; the acceleration tier clears hasBackup on the hot entry. CONSTRAINT: no blocking
	// or I/O — it runs UNDER idxMu (and seg.mu) to close the race where a concurrent Put re-inserts
	// and re-backs the key, only for a late OnEvict to strand the warm entry protected.
	OnEvict func(key api.Key)
	// metrics receives warm Prometheus collectors; nil without a registry (tests, single-node).
	metrics *Metrics
	// fdCache bounds open segment fds; nil when SegmentCacheSize is -1 (unlimited). ensureOpen
	// touches it so the cache can evict when over capacity.
	fdCache *fdCache
	dir     string
	// evictionAlgorithm records the policy so compact can rebuild the right list type (evictList
	// is replaced during compaction).
	evictionAlgorithm config.EvictionAlgorithm
	// compactKeysBuf reuses the compaction key buffer (single goroutine, no sync); grows to the
	// steady-state key count, avoiding ~32MB per compaction at 2M keys.
	compactKeysBuf []api.Key
	segs           []*Segment
	stats          warmStats
	// mmapPrevResidentPages is the previous MmapStats poll's resident pages; the delta is reported
	// as new page faults. Linux-only.
	//nolint:unused // used only in warm_mmap_stats_linux.go
	mmapPrevResidentPages atomic.Int64
	maxDiskBytes          int64
	preallocate           int64
	segMax                int64
	// protectedCount tracks protected entries atomically (O(1) ProtectedCount): incremented by
	// Protect, decremented by Unprotect, Delete, and Put-overwrite of a protected entry (the
	// overwrite resets protected=false; callers re-Protect if needed).
	protectedCount atomic.Int64
	minFreeDisk    int64
	maxEntries     int64
	maxBytes       int64
	mu             sync.RWMutex
	idxMu          sync.RWMutex
	nextID         atomic.Int32
}

// newEvictList builds the warm eviction list from Config: SIEVE default, cachaner when selected
// (mirrors the hot tier's dispatch).
func newEvictList(cfg Config) evictor.List[api.Key] {
	if cfg.WarmEvictionAlgorithm == config.EvictionCachaner {
		return cachaner.NewList[api.Key]()
	}
	return sieve.NewList[api.Key]()
}

// rebuildSegByID rebuilds the segByID index from segs; caller holds s.mu.Lock.
func (s *Store) rebuildSegByID() {
	if len(s.segs) == 0 {
		s.segByID = nil
		return
	}
	if s.segByID == nil {
		s.segByID = make(map[int]*Segment, len(s.segs))
	} else {
		clear(s.segByID)
	}
	for _, seg := range s.segs {
		s.segByID[seg.ID] = seg
	}
}

type warmStats struct {
	entries        atomic.Int64
	bytes          atomic.Int64
	staleSelfHeals atomic.Int64
}

// Config configures the warm store.
type Config struct {
	// Metrics receives warm Prometheus collectors; nil disables collection (no registry).
	Metrics *Metrics
	Dir     string
	// WarmEvictionAlgorithm selects the warm policy (see config.EvictionAlgorithm); "" = SIEVE.
	WarmEvictionAlgorithm config.EvictionAlgorithm
	MaxBytes              int64
	SegMax                int64 // per-segment max, default 64 MiB
	// SegmentCacheSize caps concurrently open segment fds: 0 = auto (min(segCount, 256)),
	// -1 = unlimited. Eviction closes the LRU fd with zero in-flight readers.
	SegmentCacheSize int
	// MaxEntries caps the index size in entries (0 = unlimited). Derived from GOMEMLIMIT to
	// bound the index heap; over the cap Put rejects with ErrOverBudget and promotion skips.
	MaxEntries int64
	// MaxDiskBytes caps total segment disk usage (DiskOverBudget → compaction); 0 = unlimited.
	MaxDiskBytes int64
	// MinFreeDisk is the free-space floor for the warm fs (DiskOverBudget below it); 0 = off.
	MinFreeDisk int64
	// Preallocate pre-creates segment files totaling this size at startup — the store then runs
	// as a circular buffer. 0 = create on demand.
	Preallocate int64
}

// NewStore creates or opens a warm store in dir.
func NewStore(cfg Config) (*Store, error) {
	if cfg.Dir == "" {
		return nil, errors.New("warm: dir is required")
	}
	if cfg.SegMax <= 0 {
		cfg.SegMax = 64 << 20
	}
	if err := os.MkdirAll(cfg.Dir, 0o750); err != nil {
		return nil, fmt.Errorf("warm: mkdir %s: %w", cfg.Dir, err)
	}

	s := &Store{
		dir:               cfg.Dir,
		maxBytes:          cfg.MaxBytes,
		maxEntries:        cfg.MaxEntries,
		maxDiskBytes:      cfg.MaxDiskBytes,
		minFreeDisk:       cfg.MinFreeDisk,
		preallocate:       cfg.Preallocate,
		segMax:            cfg.SegMax,
		index:             make(map[api.Key]warmLoc),
		evictList:         newEvictList(cfg),
		evictionAlgorithm: cfg.WarmEvictionAlgorithm,
		metrics:           cfg.Metrics,
	}
	if cfg.SegmentCacheSize != -1 {
		cacheSize := cfg.SegmentCacheSize
		if cacheSize == 0 {
			cacheSize = 256 // auto default, clamped to segCount after openExisting
		}
		s.fdCache = newFDCache(cacheSize)
	}
	if err := s.openExisting(); err != nil {
		return nil, err
	}
	// Pre-create segment files so the store runs as a circular buffer instead of growing.
	if s.preallocate > 0 && len(s.segs) == 0 {
		if err := s.preallocateSegments(); err != nil {
			return nil, fmt.Errorf("warm: preallocate: %w", err)
		}
	}
	// Clamp the FD cache to the actual segment count.
	if s.fdCache != nil && s.fdCache.capacity > len(s.segs) && len(s.segs) > 0 {
		s.fdCache.capacity = len(s.segs)
	}
	if s.metrics != nil {
		s.metrics.SetMaxBytes(cfg.MaxBytes)
	}
	return s, nil
}

func (s *Store) openExisting() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("warm: readdir: %w", err)
	}
	var ids []int
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		// Clean up stale .tmp files from aborted compaction runs.
		if strings.HasSuffix(e.Name(), segExt+".tmp") {
			_ = os.Remove(filepath.Join(s.dir, e.Name()))
			continue
		}
		if !strings.HasSuffix(e.Name(), segExt) {
			continue
		}
		var id int
		if _, err := fmt.Sscanf(e.Name(), "%d"+segExt, &id); err != nil {
			continue
		}
		ids = append(ids, id)
	}
	sort.Ints(ids)
	for _, id := range ids {
		path := filepath.Join(s.dir, segName(id))
		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("warm: stat %s: %w", path, err)
		}
		seg := &Segment{
			ID:       id,
			Path:     path,
			size:     info.Size(),
			maxBytes: s.segMax,
		}
		s.segs = append(s.segs, seg)
		if int32(id) >= s.nextID.Load() { //nolint:gosec // segment IDs bounded
			s.nextID.Store(int32(id + 1)) //nolint:gosec // bounded
		}
	}
	s.rebuildSegByID()
	return nil
}

// preallocateSegments creates segment files totaling the preallocate size (each truncated to
// segMax) so the store cannot grow beyond it; when all are full, activeSeg reuses the oldest
// sealed segment (circular buffer).
func (s *Store) preallocateSegments() error {
	numSegs := int(s.preallocate / s.segMax)
	if numSegs <= 0 {
		numSegs = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for range numSegs {
		id := int(s.nextID.Add(1)) - 1
		segPath := filepath.Join(s.dir, segName(id))
		f, err := os.OpenFile(segPath, os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // operator-configured warm dir
		if err != nil {
			return fmt.Errorf("create segment %d: %w", id, err)
		}
		if err := f.Truncate(s.segMax); err != nil {
			_ = f.Close()
			return fmt.Errorf("truncate segment %d: %w", id, err)
		}
		_ = f.Close()
		seg := &Segment{
			ID:   id,
			f:    nil, // opened on first access
			size: 0,
		}
		seg.mu = sync.Mutex{}
		s.segs = append(s.segs, seg)
	}
	s.rebuildSegByID()
	return nil
}

// ensureBudgetLocked checks recSize against the budgets, evicting if needed: nil when it fits,
// errSegFull when the caller should create a segment, ErrOverBudget when it can never fit.
func (s *Store) ensureBudgetLocked(recSize int64) error {
	if s.maxBytes <= 0 && s.maxEntries <= 0 {
		return nil
	}
	if s.fitsBudgets(recSize) {
		return nil
	}
	evictErr := s.evictToFitBatchLocked(recSize)
	if evictErr != nil && !errors.Is(evictErr, errSegFull) {
		s.metrics.IncOverBudget()
		return fmt.Errorf("warm: put %d bytes: %w", recSize, ErrOverBudget)
	}
	return evictErr
}

// Put appends a live record for key and updates the index. Both budgets are enforced — live
// bytes (stats.bytes, not diskBytes: tombstones inflate disk, only compaction shrinks files) and
// entry count (index heap bound); over either, evict first, then reject with ErrOverBudget.
// s.mu.RLock is held throughout so Compact can't swap mid-write (#280); a full segment releases
// RLock for one newSegment (double-checked under Lock: N racers create one segment) and retries.
func (s *Store) Put(key api.Key, body []byte) (segID int, offset int64, err error) {
	recSize := int64(HeaderLen + len(body) + FooterLen)

	s.mu.RLock()
	defer s.mu.RUnlock()

	for {
		// Enforce both budgets (zero = unlimited); over budget, evict before rejecting.
		if budgetErr := s.ensureBudgetLocked(recSize); budgetErr != nil {
			if errors.Is(budgetErr, errSegFull) {
				// Active segment full: create a new one and retry.
				s.mu.RUnlock()
				if _, nErr := s.newSegment(); nErr != nil {
					s.mu.RLock()
					return 0, 0, nErr
				}
				s.mu.RLock()
				continue
			}
			return 0, 0, budgetErr
		}

		seg, segErr := s.activeSegRLocked()
		if segErr != nil {
			if errors.Is(segErr, errSegFull) {
				// Release RLock for newSegment's Lock, then re-acquire and retry.
				s.mu.RUnlock()
				if _, nErr := s.newSegment(); nErr != nil {
					s.mu.RLock() // re-acquire so deferred unlock doesn't panic
					return 0, 0, nErr
				}
				s.mu.RLock()
				continue
			}
			return 0, 0, segErr
		}

		seg.mu.Lock()
		if seg.f == nil {
			if err := seg.openLocked(); err != nil {
				seg.mu.Unlock()
				return 0, 0, err
			}
		}

		off := seg.size
		if err := writeRecordAt(seg.f, off, magicLive, key, body); err != nil {
			seg.mu.Unlock()
			return 0, 0, fmt.Errorf("warm: write: %w", err)
		}
		seg.size += recSize
		seg.mu.Unlock()

		s.idxMu.Lock()
		// Subtract the old entry's bytes on overwrite so stats.bytes counts only live records.
		if old, ok := s.index[key]; ok {
			if old.size > 0 {
				s.stats.bytes.Add(-old.size)
			}
			// Overwrite resets protected=false; TieredStore.Put re-Protects afterwards if needed.
			if old.protected {
				s.protectedCount.Add(-1)
			}
		} else {
			s.stats.entries.Add(1)
		}
		s.stats.bytes.Add(recSize)
		// SIEVE: reuse the existing entry on overwrite (visited), else insert at head.
		e, _ := s.evictList.Access(key, func(k api.Key) *evictor.Entry[api.Key] {
			if loc, ok := s.index[k]; ok {
				return loc.entry
			}
			return nil
		})
		s.index[key] = warmLoc{segID: seg.ID, offset: off, size: recSize, entry: e}
		s.idxMu.Unlock()

		return seg.ID, off, nil
	}
}

// Delete writes a tombstone and removes the index entry, returning the tombstone's segment ID
// (callers sync it before appending to the WAL). Holds s.mu.RLock like Put (#280).
func (s *Store) Delete(key api.Key) (segID int, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for {
		seg, segErr := s.activeSegRLocked()
		if segErr != nil {
			if errors.Is(segErr, errSegFull) {
				s.mu.RUnlock()
				if _, nErr := s.newSegment(); nErr != nil {
					s.mu.RLock()
					return 0, nErr
				}
				s.mu.RLock()
				continue
			}
			return 0, segErr
		}

		seg.mu.Lock()
		if seg.f == nil {
			if err := seg.openLocked(); err != nil {
				seg.mu.Unlock()
				return 0, err
			}
		}

		off := seg.size
		if err := writeRecordAt(seg.f, off, magicDead, key, nil); err != nil {
			seg.mu.Unlock()
			return 0, fmt.Errorf("warm: tombstone: %w", err)
		}
		recSize := int64(HeaderLen + FooterLen)
		seg.size += recSize
		seg.mu.Unlock()

		// The index entry holds the record size — subtract it without re-reading from disk.
		s.idxMu.Lock()
		loc, existed := s.index[key]
		if existed {
			if loc.protected {
				s.protectedCount.Add(-1)
			}
			if loc.entry != nil {
				s.evictList.Remove(loc.entry)
			}
			delete(s.index, key)
			s.stats.entries.Add(-1)
			if loc.size > 0 {
				s.stats.bytes.Add(-loc.size)
			}
		}
		s.idxMu.Unlock()
		return seg.ID, nil
	}
}

// Get returns the raw body for key, or nil on a miss. Lock order: s.mu.RLock (full read,
// blocks Compact) → idxMu.RLock → seg.mu → idxMu.RLock (mark SIEVE visited — atomic, no
// upgrade). The segID+offset re-check avoids marking a stale entry reused during the TOCTOU window.
func (s *Store) Get(key api.Key) ([]byte, error) {
	body, loc, err := s.readRecord(key)
	if err != nil || body == nil {
		return nil, err
	}

	// Visited is atomic, settable under RLock; re-check identity (segID + offset) to avoid marking
	// a stale entry. s.mu is no longer held — only idxMu and the evict list are touched.
	s.idxMu.RLock()
	defer s.idxMu.RUnlock()
	if cur, ok := s.index[key]; ok && cur.segID == loc.segID && cur.offset == loc.offset && cur.entry != nil {
		cur.entry.MarkVisited()
	}

	return body, nil
}

// Peek returns the body like Get but side-effect-free (no SIEVE visit); probe surface (#816).
func (s *Store) Peek(key api.Key) ([]byte, error) {
	body, _, err := s.readRecord(key)
	return body, err
}

// readRecord locates and reads the record without side effects: nil body on miss, tombstone,
// stale index entry, or torn record (each self-heals to a miss like Get). Returns the location
// so Get can re-check identity before marking visited; s.mu.RLock is held for the full read.
func (s *Store) readRecord(key api.Key) ([]byte, warmLoc, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	s.idxMu.RLock()
	loc, ok := s.index[key]
	s.idxMu.RUnlock()
	if !ok {
		return nil, warmLoc{}, nil
	}

	// O(1) segment lookup by ID via the segByID index.
	var seg *Segment
	if s.segByID != nil {
		seg = s.segByID[loc.segID]
	} else {
		for _, ss := range s.segs {
			if ss.ID == loc.segID {
				seg = ss
				break
			}
		}
	}
	if seg == nil {
		// Segment gone from s.segs — a Put landed after Compact swapped the set (#193): the
		// record is gone and the entry stale. Self-heal like the torn-record path: drop the
		// entry, treat as a miss, so the caller refetches instead of spamming WARN.
		s.dropStaleIndex(key, loc)
		return nil, warmLoc{}, nil
	}

	// readers.Add(1) before ensureOpen so fdCache eviction can't close the fd mid-read; also
	// needed by ensureMmapOpened, which uses seg.f.Fd().
	seg.readers.Add(1)
	defer seg.readers.Add(-1)
	if err := seg.ensureOpen(); err != nil {
		return nil, warmLoc{}, fmt.Errorf("warm: open segment %d: %w", seg.ID, err)
	}
	// Lazy mmap init for segments from compaction/startup replay; the active segment is never
	// mapped (it is written via pwritev; mremap-on-growth would be complex and unnecessary).
	isActive := len(s.segs) > 0 && s.segs[len(s.segs)-1].ID == seg.ID
	seg.ensureMmapOpened(isActive)
	s.fdCache.touch(seg)
	rec, err := readRecordAt(seg, loc.offset, loc.size)
	if err != nil {
		if errors.Is(err, ErrTornRecord) {
			s.dropStaleIndex(key, loc)
			return nil, warmLoc{}, nil
		}
		return nil, warmLoc{}, err
	}
	if rec.IsTomb {
		return nil, warmLoc{}, nil
	}
	return rec.Body, loc, nil
}

// SetIndex adds/replaces an index entry during WAL replay; size=0 (v1 entries) — RecomputeStats
// backfills it by scanning. v2 entries use SetIndexWithSize to skip the scan.
func (s *Store) SetIndex(key api.Key, segID int, offset int64) {
	s.idxMu.Lock()
	defer s.idxMu.Unlock()
	e, _ := s.evictList.Access(key, func(k api.Key) *evictor.Entry[api.Key] {
		if loc, ok := s.index[k]; ok {
			return loc.entry
		}
		return nil
	})
	s.index[key] = warmLoc{segID: segID, offset: offset, entry: e}
}

// SetIndexWithSize also sets the record size (v2 replay) so RecomputeStats is skipped.
func (s *Store) SetIndexWithSize(key api.Key, segID int, offset, size int64) {
	s.idxMu.Lock()
	defer s.idxMu.Unlock()
	e, _ := s.evictList.Access(key, func(k api.Key) *evictor.Entry[api.Key] {
		if loc, ok := s.index[k]; ok {
			return loc.entry
		}
		return nil
	})
	s.index[key] = warmLoc{segID: segID, offset: offset, size: size, entry: e}
}

// IndexLen reads the actual map size — Stats() counters lag WAL replay, where SetIndex
// populates the map without touching them.
func (s *Store) IndexLen() int {
	s.idxMu.RLock()
	defer s.idxMu.RUnlock()
	return len(s.index)
}

// Lookup returns the segment ID and offset for a key (WAL rewrite after compaction).
func (s *Store) Lookup(key api.Key) (segID int, offset int64, ok bool) {
	s.idxMu.RLock()
	loc, exists := s.index[key]
	s.idxMu.RUnlock()
	if !exists {
		return 0, 0, false
	}
	return loc.segID, loc.offset, true
}

// LookupWithSize also returns the record size, for v2 WAL rewrite entries.
func (s *Store) LookupWithSize(key api.Key) (segID int, offset, size int64, ok bool) {
	s.idxMu.RLock()
	loc, exists := s.index[key]
	s.idxMu.RUnlock()
	if !exists {
		return 0, 0, 0, false
	}
	return loc.segID, loc.offset, loc.size, true
}

// DelIndex removes an index entry during WAL replay; does NOT touch stats counters — run
// RecomputeStats after replay. Outside replay it causes stats drift.
func (s *Store) DelIndex(key api.Key) {
	s.idxMu.Lock()
	if loc, ok := s.index[key]; ok {
		if loc.protected {
			s.protectedCount.Add(-1)
		}
		if loc.entry != nil {
			s.evictList.Remove(loc.entry)
		}
		delete(s.index, key)
	}
	s.idxMu.Unlock()
}

// RecomputeStats recounts live entries/bytes by scanning segments (after v1 replay or missing
// sizes) and backfills warmLoc.size for future Deletes; on scan error nothing is updated (no
// partial data). Per-key RLock lookups instead of an index copy avoid the O(N) allocation.
func (s *Store) RecomputeStats() error {
	sizeUpdates := make(map[api.Key]int64)
	var entries, bytes int64
	if err := s.Scan(func(r Record) error {
		if r.IsTomb {
			return nil
		}
		s.idxMu.RLock()
		loc, ok := s.index[r.Key]
		s.idxMu.RUnlock()
		if !ok || loc.segID != r.SegID || loc.offset != r.Offset {
			return nil
		}
		recSize := int64(HeaderLen + len(r.Body) + FooterLen)
		entries++
		bytes += recSize
		if loc.size == 0 {
			sizeUpdates[r.Key] = recSize
		}
		return nil
	}); err != nil {
		return fmt.Errorf("warm: recompute stats: %w", err)
	}
	s.stats.entries.Store(entries)
	s.stats.bytes.Store(bytes)

	// Backfill size into entries created by SetIndex (size=0) so future Deletes subtract right.
	if len(sizeUpdates) > 0 {
		s.idxMu.Lock()
		for key, sz := range sizeUpdates {
			if loc, ok := s.index[key]; ok && loc.size == 0 {
				loc.size = sz
				s.index[key] = loc
			}
		}
		s.idxMu.Unlock()
	}
	return nil
}

// RecomputeStatsFromIndex computes counters from the in-memory index — after v2 replay where
// all entries carry size — avoiding the multi-second segment scan (seconds → milliseconds at
// millions of keys). size=0 entries count as zero bytes: only use when allHaveSize.
func (s *Store) RecomputeStatsFromIndex() {
	s.idxMu.RLock()
	var entries, bytes int64
	for _, loc := range s.index {
		entries++
		bytes += loc.size
	}
	s.idxMu.RUnlock()
	s.stats.entries.Store(entries)
	s.stats.bytes.Store(bytes)
}

// ReadRecord reads a record at an offset in a segment. s.mu.RLock is held across the lookup
// and read so Compact can't close fds mid-read; pread means no shared-offset mutex is needed.
func (s *Store) ReadRecord(segID int, offset int64) (*Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var seg *Segment
	for _, ss := range s.segs {
		if ss.ID == segID {
			seg = ss
			break
		}
	}
	if seg == nil {
		return nil, fmt.Errorf("warm: segment %d not found", segID)
	}

	seg.readers.Add(1)
	defer seg.readers.Add(-1)
	if err := seg.ensureOpen(); err != nil {
		return nil, fmt.Errorf("warm: open segment %d: %w", segID, err)
	}
	s.fdCache.touch(seg)
	rec, err := readRecordAt(seg, offset, 0) // size unknown for ReadRecord API
	if err != nil {
		if errors.Is(err, ErrTornRecord) {
			return nil, nil
		}
		return nil, err
	}
	return rec, nil
}

// Scan reads all live records from all segments; index rebuilds after crash recovery.
func (s *Store) Scan(fn func(Record) error) error {
	s.mu.RLock()
	segs := make([]*Segment, len(s.segs))
	copy(segs, s.segs)
	s.mu.RUnlock()

	for _, seg := range segs {
		seg.readers.Add(1)
		if err := seg.ensureOpen(); err != nil {
			seg.readers.Add(-1)
			return err
		}
		s.fdCache.touch(seg)
		seg.mu.Lock()
		err := scanSegment(seg.f, seg.ID, fn)
		seg.mu.Unlock()
		seg.readers.Add(-1)
		if err != nil {
			return err
		}
	}
	return nil
}

// Stats returns warm-tier counters.
func (s *Store) Stats() (entries, bytes int64) {
	return s.stats.entries.Load(), s.stats.bytes.Load()
}

// SelfHeals counts stale index entries dropped by the Get self-heal paths (segment-not-found,
// torn record) — the only signal for segment-management bugs or disk faults (they become misses).
func (s *Store) SelfHeals() int64 {
	return s.stats.staleSelfHeals.Load()
}

// dropStaleIndex removes the entry iff it still points at the stale location — a compare-and-
// delete, so a concurrent Put's valid entry survives a self-heal that read a stale one (the
// TOCTOU window between Get's idxMu.RUnlock and Lock). Only segID+offset are compared:
// visited/protected may have changed benignly; identity is fully (segID, offset).
func (s *Store) dropStaleIndex(key api.Key, stale warmLoc) {
	s.idxMu.Lock()
	if cur, ok := s.index[key]; ok && cur.segID == stale.segID && cur.offset == stale.offset {
		if cur.protected {
			s.protectedCount.Add(-1)
		}
		if cur.entry != nil {
			s.evictList.Remove(cur.entry)
		}
		delete(s.index, key)
		s.stats.entries.Add(-1)
		if cur.size > 0 {
			s.stats.bytes.Add(-cur.size)
		}
		s.stats.staleSelfHeals.Add(1)
	}
	s.idxMu.Unlock()
}

// Keys returns all index keys, unsorted (used for the hot+warm union in TieredStore.Keys).
func (s *Store) Keys() []api.Key {
	s.idxMu.RLock()
	defer s.idxMu.RUnlock()
	keys := make([]api.Key, 0, len(s.index))
	for k := range s.index {
		keys = append(keys, k)
	}
	return keys
}

// Protect marks an entry as also living in a faster tier; Evict skips it. Always paired with
// hot.SetBacked (see tiered.go). Lifecycle: hot SIEVE-eviction → Unprotect (demote, stay live)
// or Delete; hot reaper/ban/Delete/overwrite → Delete (tombstone) for freshness/ban correctness.
// A protected entry is always backed by a live hot entry — nothing is stranded.
func (s *Store) Protect(key api.Key) {
	s.idxMu.Lock()
	if loc, ok := s.index[key]; ok {
		if !loc.protected {
			loc.protected = true
			s.index[key] = loc
			s.protectedCount.Add(1)
		}
	}
	s.idxMu.Unlock()
}

// Unprotect clears the protected flag so warm SIEVE can evict the (still live) entry under
// pressure — the hot tier's SIEVE-eviction demotion path (Fix A, #484). No tombstone: the record
// stays live until warm SIEVE evicts it and writes its own (drained to the WAL then). Idempotent;
// must NOT run under a hot shard write lock (lock ordering — tiered.go's drain path).
func (s *Store) Unprotect(key api.Key) {
	s.idxMu.Lock()
	if loc, ok := s.index[key]; ok && loc.protected {
		loc.protected = false
		s.index[key] = loc
		s.protectedCount.Add(-1)
	}
	s.idxMu.Unlock()
}

// ProtectedCount returns protected entries via an atomic (O(1)); observability plus the §4.1
// regression test (no stranded entries after Fix A).
func (s *Store) ProtectedCount() int {
	return int(s.protectedCount.Load())
}

// Protected reports whether key's entry is protected; probe surface (#816).
func (s *Store) Protected(key api.Key) bool {
	s.idxMu.RLock()
	defer s.idxMu.RUnlock()
	loc, ok := s.index[key]
	return ok && loc.protected
}

// writeTombstoneLocked writes a tombstone to the active segment (seg.mu and idxMu held); on
// failure the SIEVE and index entries are restored so the victim is not lost.
func (s *Store) writeTombstoneLocked(seg *Segment, key api.Key, loc warmLoc) error {
	off := seg.size
	if err := writeRecordAt(seg.f, off, magicDead, key, nil); err != nil {
		s.restoreSIEVEEntry(key, loc)
		return err
	}
	seg.size += int64(HeaderLen + FooterLen)
	return nil
}

// evictOneLocked evicts one entry with seg.mu and idxMu held; (0, false) when no victim exists
// or the tombstone write fails.
func (s *Store) evictOneLocked(seg *Segment) (api.Key, bool) {
	if s.evictList.Len() == 0 {
		return api.Key{}, false
	}

	victimKey, victimLoc, found := s.pickEvictVictim()
	if !found {
		return api.Key{}, false
	}

	// Both locks held, so a concurrent Put can't interleave a live record between this tombstone
	// and the index removal — on-disk order is tombstone-then-future-live, which the rebuild
	// honors. On failure, restore the SIEVE and index entries.
	if err := s.writeTombstoneLocked(seg, victimKey, victimLoc); err != nil {
		return api.Key{}, false
	}

	// Remove from index and stats; the SIEVE entry is already back in the pool.
	delete(s.index, victimKey)
	s.stats.entries.Add(-1)
	if victimLoc.size > 0 {
		s.stats.bytes.Add(-victimLoc.size)
	}
	// OnEvict fires under both locks: a concurrent Put re-inserting and re-backing the key before
	// ClearBacked runs would strand the warm entry protected. ClearBacked is O(1) lock-only.
	if callback := s.OnEvict; callback != nil {
		callback(victimKey)
	}
	s.metrics.IncEvictions()
	return victimKey, true
}

// evictOne picks a non-protected victim via SIEVE, tombstones it, drops it from the index, and
// fires OnEvict. Protected entries get a second chance (head, visited=true); bounded by
// maxWarmEvictSkips — O(1) worst case under idxMu even when most entries are protected. Lock
// order matches Put/Delete (activeSeg → seg.mu → idxMu), held across the tombstone, removal,
// and callback (closes the re-back race). Batch: evictToFitBatchLocked. RLock held (#280).
func (s *Store) evictOne() (api.Key, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	seg, err := s.activeSegRLocked()
	if err != nil {
		return api.Key{}, false
	}

	seg.mu.Lock()
	defer seg.mu.Unlock()
	s.idxMu.Lock()
	defer s.idxMu.Unlock()

	return s.evictOneLocked(seg)
}

// fitsBudgets reports whether recSize plus one entry fits both budgets (zero = unlimited).
func (s *Store) fitsBudgets(recSize int64) bool {
	bytesOK := s.maxBytes <= 0 || s.stats.bytes.Load()+recSize <= s.maxBytes
	entriesOK := s.maxEntries <= 0 || s.stats.entries.Load()+1 <= s.maxEntries
	return bytesOK && entriesOK
}

// evictToFitBatchLocked is the core eviction loop: the caller holds s.mu.RLock (blocks
// Compact); it uses activeSegRLocked to avoid a re-entrant RLock. errSegFull tells Put to
// release, create a segment, and retry.
func (s *Store) evictToFitBatchLocked(recSize int64) error {
	if s.maxBytes <= 0 && s.maxEntries <= 0 {
		return nil
	}
	if s.maxBytes > 0 && recSize > s.maxBytes {
		return ErrOverBudget
	}

	// Fast path: already fits both budgets.
	if s.fitsBudgets(recSize) {
		return nil
	}

	seg, err := s.activeSegRLocked()
	if err != nil {
		return err
	}

	seg.mu.Lock()
	defer seg.mu.Unlock()
	if seg.f == nil {
		if err := seg.openLocked(); err != nil {
			return err
		}
	}
	s.idxMu.Lock()
	defer s.idxMu.Unlock()

	for {
		if s.fitsBudgets(recSize) {
			return nil
		}
		if _, ok := s.evictOneLocked(seg); !ok {
			return ErrOverBudget
		}
	}
}

// pickEvictVictim sweeps SIEVE (bounded) for a non-protected victim; protected entries re-insert
// at the head with visited=true. idxMu must be held.
func (s *Store) pickEvictVictim() (key api.Key, loc warmLoc, found bool) {
	for range maxWarmEvictSkips {
		cand, ok := s.evictList.EvictBounded(maxSweepProbes)
		if !ok {
			return api.Key{}, warmLoc{}, false
		}
		candLoc, exists := s.index[cand]
		if !exists {
			// Defensive: an orphaned SIEVE entry is unreachable under idxMu; skip — a bug here
			// degrades eviction efficiency, not correctness.
			continue
		}
		if candLoc.protected {
			// Second chance: re-insert at head, visited=true; a future sweep reconsiders.
			e, _ := s.evictList.Access(cand, func(api.Key) *evictor.Entry[api.Key] { return nil })
			e.MarkVisited()
			candLoc.entry = e
			s.index[cand] = candLoc
			continue
		}
		return cand, candLoc, true
	}
	return api.Key{}, warmLoc{}, false
}

// restoreSIEVEEntry re-inserts a victim after a failed tombstone write (idxMu held): fresh entry
// at the head, visited=false — the next Get re-marks it.
func (s *Store) restoreSIEVEEntry(key api.Key, loc warmLoc) {
	e, _ := s.evictList.Access(key, func(api.Key) *evictor.Entry[api.Key] { return nil })
	loc.entry = e
	s.index[key] = loc
}

// Sync flushes all open segments (Close, checkpoints). Hot-path callers use SyncSegment to
// avoid syncing unrelated segments.
func (s *Store) Sync() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var firstErr error
	for _, seg := range s.segs {
		seg.mu.Lock()
		if seg.f != nil {
			if err := seg.f.Sync(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		seg.mu.Unlock()
	}
	return firstErr
}

// SyncSegment flushes one segment. Callers appending to the WAL must sync this before the WAL
// entry — segment data durable before the pointer to it.
func (s *Store) SyncSegment(segID int) error {
	s.mu.RLock()
	var seg *Segment
	for _, ss := range s.segs {
		if ss.ID == segID {
			seg = ss
			break
		}
	}
	s.mu.RUnlock()
	if seg == nil {
		return fmt.Errorf("warm: sync: segment %d not found", segID)
	}
	if err := seg.ensureOpen(); err != nil {
		return err
	}
	s.fdCache.touch(seg)
	seg.mu.Lock()
	defer seg.mu.Unlock()
	if seg.f == nil {
		if err := seg.openLocked(); err != nil {
			return err
		}
	}
	return seg.f.Sync()
}

// Close writes a final index snapshot, then syncs and closes all segments.
func (s *Store) Close() error {
	var firstErr error
	if err := s.WriteSnapshot(); err != nil {
		firstErr = fmt.Errorf("warm: snapshot on close: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Munmap before closing fds — POSIX allows the reverse, but explicit lifecycle is
	// race-detector-clean.
	munmapAll(s.segs)
	s.fdCache.clear()
	for _, seg := range s.segs {
		seg.mu.Lock()
		if seg.f != nil {
			if err := seg.f.Sync(); err != nil && firstErr == nil {
				firstErr = err
			}
			if err := seg.f.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			seg.f = nil
			seg.opened.Store(false)
		}
		seg.mu.Unlock()
	}
	s.segs = nil
	s.segByID = nil
	return firstErr
}

// diskBytes sums on-disk segment sizes (live + tombstones + superseded). Put gates on
// stats.bytes, not this — only compaction shrinks files; NeedsCompaction and tests use it.
func (s *Store) diskBytes() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var total int64
	for _, seg := range s.segs {
		seg.mu.Lock()
		total += seg.size
		seg.mu.Unlock()
	}
	return total
}

// DiskBytes returns total on-disk segment size (bouine_warm_disk_bytes gauge), unlike the live
// bytes from Stats().
func (s *Store) DiskBytes() int64 {
	return s.diskBytes()
}

// MaxBytes returns the configured budget; 0 = unlimited (bouine_warm_max_bytes gauge).
func (s *Store) MaxBytes() int64 {
	return s.maxBytes
}

// OverBudget reports whether the index reached maxBytes or maxEntries — the warm sync loop
// checks before promoting to avoid wasted I/O (#205). Advisory: counters are read lock-free, so
// a concurrent eviction may drop counts before the Put; Put re-checks under the index lock, so a
// false positive only delays promotion by a cycle.
func (s *Store) OverBudget() bool {
	if s.maxBytes > 0 && s.stats.bytes.Load() >= s.maxBytes {
		return true
	}
	if s.maxEntries > 0 && s.stats.entries.Load() >= s.maxEntries {
		return true
	}
	return false
}

// OverBudgetBytes returns the logical-byte overshoot (bouine_warm_over_budget_bytes gauge);
// 0 at or under budget, or when unlimited.
func (s *Store) OverBudgetBytes() int64 {
	if s.maxBytes <= 0 {
		return 0
	}
	over := s.stats.bytes.Load() - s.maxBytes
	if over < 0 {
		return 0
	}
	return over
}

// DiskOverBudget reports physical disk over max_disk_bytes or free space under min_free_disk
// (unlike OverBudget's logical bytes) — triggers immediate compaction in compactLoop.
func (s *Store) DiskOverBudget() bool {
	if s.maxDiskBytes > 0 && s.diskBytes() > s.maxDiskBytes {
		return true
	}
	if s.minFreeDisk > 0 {
		var stat unix.Statfs_t
		if err := unix.Statfs(s.dir, &stat); err == nil {
			freeBytes := int64(stat.Bavail) * int64(stat.Bsize) //nolint:gosec // filesystem sizes fit int64 on all supported platforms
			if freeBytes < s.minFreeDisk {
				return true
			}
		}
	}
	return false
}

// activeSegRLocked returns the active segment assuming s.mu.RLock is held; errSegFull when
// full — release, newSegment (Lock), re-acquire, retry (avoids re-entrant RLock→Lock deadlock).
func (s *Store) activeSegRLocked() (*Segment, error) {
	if len(s.segs) > 0 {
		last := s.segs[len(s.segs)-1]
		last.mu.Lock()
		full := last.size >= last.maxBytes
		last.mu.Unlock()
		if !full {
			if err := last.ensureOpen(); err != nil {
				return nil, err
			}
			s.fdCache.touch(last)
			return last, nil
		}
	}
	return nil, errSegFull
}

func (s *Store) newSegment() (*Segment, error) { //nolint:unparam // result used in some callers
	s.mu.Lock()
	defer s.mu.Unlock()

	// Double-check after lock upgrade.
	if len(s.segs) > 0 {
		last := s.segs[len(s.segs)-1]
		last.mu.Lock()
		full := last.size >= last.maxBytes
		last.mu.Unlock()
		if !full {
			if err := last.ensureOpen(); err != nil {
				return nil, err
			}
			s.fdCache.touch(last)
			return last, nil
		}
	}

	id := int(s.nextID.Add(1) - 1)
	seg, err := openSegment(filepath.Join(s.dir, segName(id)), id, s.segMax)
	if err != nil {
		return nil, err
	}
	// Mmap the now-sealed segment for zero-syscall reads; its fd may have been fdCache-evicted —
	// reopen first. Failure leaves mmap nil and Get's lazy init retries.
	if len(s.segs) > 0 {
		old := s.segs[len(s.segs)-1]
		_ = old.ensureOpen()
		old.tryMmap()
	}
	s.segs = append(s.segs, seg)
	s.rebuildSegByID()
	s.fdCache.touch(seg)
	return seg, nil
}

func openSegment(path string, id int, maxBytes int64) (*Segment, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // operator-configured path
	if err != nil {
		return nil, fmt.Errorf("warm: open %s: %w", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("warm: stat %s: %w", path, err)
	}
	seg := &Segment{
		ID:       id,
		Path:     path,
		f:        f,
		size:     info.Size(),
		maxBytes: maxBytes,
	}
	seg.opened.Store(true)
	return seg, nil
}

func segName(id int) string {
	return fmt.Sprintf("%06d%s", id, segExt)
}

func writeRecordAt(f *os.File, offset int64, magic uint32, key api.Key, body []byte) error {
	hdrPtr := recordHdrPool.Get().(*[]byte)
	hdr := *hdrPtr
	defer recordHdrPool.Put(hdrPtr)
	binary.LittleEndian.PutUint32(hdr[0:4], magic)
	copy(hdr[4:20], key[:])
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(body))) //nolint:gosec // body capped by segment size

	crc := crc32.Update(0, crcTable, hdr)
	if len(body) > 0 {
		crc = crc32.Update(crc, crcTable, body)
	}
	footPtr := recordFootPool.Get().(*[]byte)
	foot := *footPtr
	defer recordFootPool.Put(footPtr)
	binary.LittleEndian.PutUint32(foot, crc)

	var iov [3][]byte
	iov[0] = hdr
	nbuf := 1
	if len(body) > 0 {
		iov[nbuf] = body
		nbuf++
	}
	iov[nbuf] = foot
	nbuf++
	expected := len(hdr) + len(body) + len(foot)
	n, err := pwritevFn(int(f.Fd()), iov[:nbuf], offset) //nolint:gosec // fd from os.OpenFile; small non-negative integer
	if err == nil && n == expected {
		return nil
	}
	// n > 0: pwritev made partial or full progress. A short write leaves a torn record — a
	// data-integrity risk — so complete the remaining expected-n bytes via sequential WriteAt.
	// (n == expected with err != nil can only be test-injected; writeRemaining then no-ops.)
	// Once fully on disk return nil: the caller advances seg.size regardless — an error after a
	// completed write would make the next Put overwrite the completed record.
	if n > 0 {
		return writeRemaining(f.WriteAt, offset+int64(n), iov[:nbuf], n)
	}
	// n <= 0: ErrPwritevUnsupported (non-Linux fallback), a real error (nothing committed), or a
	// (0, nil) anomaly — write the full record sequentially; success means on-disk (return nil).
	return writeRemaining(f.WriteAt, offset, iov[:nbuf], 0)
}

// writeRemaining writes the buffers a prior Pwritev did not consume: skips fully-written
// buffers, partial-writes the first partial one, then writes the rest sequentially. writeAt is
// injected so tests can simulate short writes, errors, and the (0, nil) guard.
func writeRemaining(writeAt func([]byte, int64) (int, error), baseOffset int64, iov [][]byte, alreadyWritten int) error {
	off := baseOffset
	remaining := alreadyWritten
	for _, buf := range iov {
		if remaining >= len(buf) {
			// This buffer was fully written by Pwritev; skip it.
			remaining -= len(buf)
			continue
		}
		// Write the unwritten tail of this buffer, then all of the rest.
		w := buf[remaining:]
		remaining = 0
		// Retry short writes until the buffer is on disk — the integrity path must leave no gaps;
		// a (0, nil) return would spin forever, so guard it.
		for len(w) > 0 {
			nw, werr := writeAt(w, off)
			if werr != nil {
				return werr
			}
			if nw == 0 {
				return fmt.Errorf("warm: writeRemaining: WriteAt returned 0 bytes without error at offset %d", off)
			}
			off += int64(nw)
			w = w[nw:]
		}
	}
	return nil
}

func readRecordAt(seg *Segment, offset int64, size int64) (*Record, error) {
	// Fastest: mmap read (zero syscalls) for sealed segments; nil,nil means fall through to pread.
	if rec, err := readRecordAtMmap(seg, offset, size); rec != nil || err != nil {
		return rec, err
	}
	// Fast: single pread when the index knows the total size (v2 entries) — 3 syscalls → 1.
	if size > 0 {
		return readRecordAtSingle(seg.f, seg.ID, offset, size)
	}
	// Fallback: 3-pread path for entries where size is unknown (v1 WAL).
	return readRecordAtLegacy(seg.f, seg.ID, offset)
}

// readRecordAtSingle reads a whole record in one pread using the indexed size; the body aliases
// the buffer (28B/record temporary overhead) — do NOT copy it out.
func readRecordAtSingle(f *os.File, segID int, offset int64, size int64) (*Record, error) {
	if size < int64(HeaderLen+FooterLen) {
		return nil, ErrTornRecord
	}
	buf := make([]byte, size)
	if _, err := f.ReadAt(buf, offset); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, ErrTornRecord
		}
		return nil, fmt.Errorf("warm: read record at %d: %w", offset, err)
	}

	magic := binary.LittleEndian.Uint32(buf[0:4])
	var key api.Key
	copy(key[:], buf[4:20])
	bodyLen := binary.LittleEndian.Uint32(buf[20:24])

	// Validate bodyLen against the buffer — corrupt or stale index entries must not slice OOR.
	if uint64(bodyLen) > uint64(len(buf))-uint64(HeaderLen+FooterLen) {
		return nil, ErrTornRecord
	}
	body := buf[HeaderLen : HeaderLen+bodyLen] // aliases buf, no separate alloc

	storedCRC := binary.LittleEndian.Uint32(buf[len(buf)-FooterLen:])
	if crc32.Checksum(buf[:len(buf)-FooterLen], crcTable) != storedCRC {
		return nil, fmt.Errorf("warm: CRC mismatch at seg %d offset %d", segID, offset)
	}

	return &Record{
		Key:    key,
		Body:   body,
		IsTomb: magic == magicDead,
		Offset: offset,
		SegID:  segID,
	}, nil
}

// readRecordAtLegacy is the 3-pread fallback (header, body, footer) for size-less entries.
func readRecordAtLegacy(f *os.File, segID int, offset int64) (*Record, error) {
	hdrPtr := recordHdrPool.Get().(*[]byte)
	hdr := *hdrPtr
	defer recordHdrPool.Put(hdrPtr)
	if _, err := f.ReadAt(hdr, offset); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, ErrTornRecord
		}
		return nil, fmt.Errorf("warm: read header at %d: %w", offset, err)
	}

	magic := binary.LittleEndian.Uint32(hdr[0:4])
	var key api.Key
	copy(key[:], hdr[4:20])
	bodyLen := binary.LittleEndian.Uint32(hdr[20:24])

	var body []byte
	if bodyLen > 0 {
		body = make([]byte, bodyLen)
		if _, err := f.ReadAt(body, offset+HeaderLen); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, ErrTornRecord
			}
			return nil, fmt.Errorf("warm: read body at %d: %w", offset, err)
		}
	}

	footPtr := recordFootPool.Get().(*[]byte)
	footBuf := *footPtr
	defer recordFootPool.Put(footPtr)
	if _, err := f.ReadAt(footBuf, offset+HeaderLen+int64(bodyLen)); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, ErrTornRecord
		}
		return nil, fmt.Errorf("warm: read footer at %d: %w", offset, err)
	}
	storedCRC := binary.LittleEndian.Uint32(footBuf)

	crc := crc32.New(crcTable)
	_, _ = crc.Write(hdr)
	if len(body) > 0 {
		_, _ = crc.Write(body)
	}
	if crc.Sum32() != storedCRC {
		return nil, fmt.Errorf("warm: CRC mismatch at seg %d offset %d", segID, offset)
	}

	return &Record{
		Key:    key,
		Body:   body,
		IsTomb: magic == magicDead,
		Offset: offset,
		SegID:  segID,
	}, nil
}

func scanSegment(f *os.File, segID int, fn func(Record) error) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	if size == 0 {
		return nil
	}

	// mmap the segment for sequential scan — memory traversal at ~10-20 GiB/s vs ~130 MiB/s
	// with per-record preads.
	data, err := unix.Mmap(int(f.Fd()), 0, int(size), unix.PROT_READ, unix.MAP_SHARED|platform.MmapPopulate) //nolint:gosec // fd is a small non-negative integer
	if err != nil {
		// Fall back to ReadAt if mmap fails (e.g. unsupported FS).
		return scanSegmentReadAt(f, segID, size, fn)
	}
	defer func() { _ = unix.Munmap(data) }()
	// Sequential access hint: aggressive read-ahead, drop pages behind the scan.
	_ = platform.MadviseSequential(data)

	offset := 0
	for offset < len(data) {
		if offset+HeaderLen > len(data) {
			return nil // torn trailing header
		}
		magic := binary.LittleEndian.Uint32(data[offset : offset+4])
		var key api.Key
		copy(key[:], data[offset+4:offset+20])
		bodyLen := int(binary.LittleEndian.Uint32(data[offset+20 : offset+24]))

		recEnd := offset + HeaderLen + bodyLen + FooterLen
		if recEnd > len(data) {
			return nil // torn trailing record
		}

		// CRC over the mmap data directly — no copy for the checksum.
		storedCRC := binary.LittleEndian.Uint32(data[offset+HeaderLen+bodyLen : recEnd])
		crc := crc32.New(crcTable)
		_, _ = crc.Write(data[offset : offset+HeaderLen])
		if bodyLen > 0 {
			_, _ = crc.Write(data[offset+HeaderLen : offset+HeaderLen+bodyLen])
		}
		if crc.Sum32() != storedCRC {
			return fmt.Errorf("warm: CRC mismatch at seg %d offset %d", segID, offset)
		}

		// Copy the body out: callbacks may retain it (Compact writes it onward), and the mmap
		// is unmapped when scanSegment returns.
		var body []byte
		if bodyLen > 0 {
			body = make([]byte, bodyLen)
			copy(body, data[offset+HeaderLen:offset+HeaderLen+bodyLen])
		}

		rec := Record{
			Key:    key,
			Body:   body,
			IsTomb: magic == magicDead,
			Offset: int64(offset),
			SegID:  segID,
		}
		if err := fn(rec); err != nil {
			return err
		}
		offset = recEnd
	}
	return nil
}

// scanSegmentReadAt is the ReadAt fallback when mmap is unavailable or fails.
func scanSegmentReadAt(f *os.File, segID int, size int64, fn func(Record) error) error {
	offset := int64(0)
	for offset < size {
		rec, err := readRecordAtLegacy(f, segID, offset)
		if err != nil {
			if errors.Is(err, ErrTornRecord) {
				return nil
			}
			return err
		}
		if err := fn(*rec); err != nil {
			return err
		}
		offset += int64(HeaderLen + len(rec.Body) + FooterLen)
	}
	return nil
}

// CompactionThreshold is the dead/tombstoned-byte fraction that triggers compaction (0.3).
const CompactionThreshold = 0.3

// NeedsCompaction reports whether the store has enough waste to warrant a compaction pass.
func (s *Store) NeedsCompaction() bool {
	entries, total := s.Stats()
	if total == 0 || entries == 0 {
		return false
	}
	// Rough proxy: live bytes < 70% of total segment bytes means compaction is beneficial.
	disk := s.diskBytes()
	if disk == 0 {
		return false
	}
	liveFraction := float64(total) / float64(disk)
	return liveFraction < (1 - CompactionThreshold)
}

// Compact rewrites all live records to a fresh segment, dropping tombstones and overwritten
// keys, then deletes the old segments. Holds s.mu.Lock for its entire duration — without it a
// concurrent Put could create a segment or index entry the swap silently drops (data loss,
// #280), and the swap removes every *.seg file in the directory. Records stream per-segment
// (collect under the segment lock, write after release): peak heap O(one segment).
//
//nolint:funlen // munmapAll adds 1 statement over the limit; extracting would harm readability
func (s *Store) Compact() error {
	s.metrics.IncCompactionTriggered()
	compactStart := time.Now()

	// Full-method lock (sync.RWMutex is not re-entrant, so compactSegments takes the segment
	// slice directly instead of acquiring s.mu.RLock).
	s.mu.Lock()
	defer s.mu.Unlock()

	s.idxMu.RLock()
	idxSnap := make(map[api.Key]warmLoc, len(s.index))
	for k, v := range s.index {
		idxSnap[k] = v
	}
	s.idxMu.RUnlock()

	dir := s.dir
	compactDir := filepath.Join(dir, ".compact")
	_ = os.RemoveAll(compactDir) // stale dir from a previous failed run
	tmp, err := NewStore(Config{Dir: compactDir, MaxBytes: 0, SegMax: s.segMax})
	if err != nil {
		return fmt.Errorf("compact: create temp store: %w", err)
	}
	newIndex, orderedKeys, written, err := s.compactSegments(tmp, s.segs, idxSnap, compactDir, s.compactKeysBuf)
	if err != nil {
		return err
	}
	if written == 0 {
		_ = tmp.Close()
		_ = os.RemoveAll(compactDir)
		s.metrics.ObserveCompactionDuration(time.Since(compactStart))
		return nil
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("compact: close temp: %w", err)
	}

	// O(N), but under s.mu.Lock so the index cannot change concurrently.
	freshEvictList, liveBytes := s.rebuildEvictList(newIndex, orderedKeys)

	// Munmap old segments before the swap replaces the files; compute old disk bytes first for
	// the reclaimed-bytes metric.
	oldDiskBytes := segsDiskBytes(s.segs)
	munmapAll(s.segs)

	s.fdCache.clear()

	if err := swapSegmentFiles(dir, compactDir); err != nil {
		return err
	}

	fresh, err := NewStore(Config{Dir: dir, MaxBytes: s.maxBytes, SegMax: s.segMax})
	if err != nil {
		return fmt.Errorf("compact: reopen: %w", err)
	}

	for _, seg := range s.segs {
		_ = seg.Close()
	}
	s.segs = fresh.segs
	s.segByID = fresh.segByID

	// s.mu.Lock is held, but idxMu.Lock is still needed to serialize with Get. Recompute
	// protectedCount under idxMu — Protect/Unprotect only take idxMu and can race otherwise.
	s.idxMu.Lock()
	s.index = newIndex
	s.evictList = freshEvictList
	// Recompute protectedCount from newIndex under idxMu — Protect
	// and Unprotect only acquire idxMu (not s.mu), so they can race
	// with a Store outside the lock. Holding idxMu here serializes
	// the recompute against any concurrent Protect/Unprotect that
	// slipped in via a non-Put path (e.g. TieredStore callbacks).
	var protected int64
	for _, loc := range newIndex {
		if loc.protected {
			protected++
		}
	}
	s.protectedCount.Store(protected)
	s.idxMu.Unlock()

	s.stats.entries.Store(int64(len(newIndex)))
	s.stats.bytes.Store(liveBytes)
	s.compactKeysBuf = orderedKeys

	// Record compaction duration and reclaimed bytes.
	newDiskBytes := segsDiskBytes(s.segs)
	if reclaimed := oldDiskBytes - newDiskBytes; reclaimed > 0 {
		s.metrics.AddCompactionBytesReclaimed(reclaimed)
	}
	s.metrics.ObserveCompactionDuration(time.Since(compactStart))
	return nil
}

// rebuildEvictList rebuilds the eviction list over newIndex in append order (wiring entries into
// the locations) and returns it with the total live bytes.
func (s *Store) rebuildEvictList(newIndex map[api.Key]warmLoc, orderedKeys []api.Key) (evictor.List[api.Key], int64) {
	freshEvictList := newEvictList(Config{WarmEvictionAlgorithm: s.evictionAlgorithm})
	for _, key := range orderedKeys {
		e, _ := freshEvictList.Access(key, func(api.Key) *evictor.Entry[api.Key] { return nil })
		loc := newIndex[key]
		loc.entry = e
		newIndex[key] = loc
	}
	var liveBytes int64
	for _, loc := range newIndex {
		liveBytes += loc.size
	}
	return freshEvictList, liveBytes
}

// segsDiskBytes sums the on-disk sizes of the segments, briefly locking each for a consistent read.
func segsDiskBytes(segs []*Segment) int64 {
	var total int64
	for _, seg := range segs {
		seg.mu.Lock()
		total += seg.size
		seg.mu.Unlock()
	}
	return total
}

// swapSegmentFiles removes old segment files from dir, moves compacted ones in, then removes
// the compact dir. Removing open files is safe on Unix — the inode lives until the last fd
// closes, so callers can defer closing old handles until after the swap.
func swapSegmentFiles(dir, compactDir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("compact: readdir %s: %w", dir, err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), segExt) {
			continue
		}
		if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
			return fmt.Errorf("compact: remove old segment %s: %w", e.Name(), err)
		}
	}

	compactEntries, err := os.ReadDir(compactDir)
	if err != nil {
		return fmt.Errorf("compact: readdir compact: %w", err)
	}
	for _, e := range compactEntries {
		if e.IsDir() {
			continue
		}
		if err := os.Rename(filepath.Join(compactDir, e.Name()), filepath.Join(dir, e.Name())); err != nil {
			return fmt.Errorf("compact: move compacted segment %s: %w", e.Name(), err)
		}
	}
	_ = os.RemoveAll(compactDir)
	return nil
}

type pendingRec struct {
	body []byte
	key  api.Key
}

// compactSegments scans each source segment for live records and writes them to tmp, returning
// the new index, keys in append order, and the count; segment locks are held only during the
// scan. keysBuf (caller-provided, reset on entry) avoids a per-compaction allocation. The
// caller MUST hold s.mu.Lock — segs is passed in to avoid a re-entrant RLock.
func (s *Store) compactSegments(tmp *Store, segs []*Segment, idxSnap map[api.Key]warmLoc, compactDir string, keysBuf []api.Key) (map[api.Key]warmLoc, []api.Key, int, error) {
	orderedKeys := keysBuf[:0]
	newIndex := make(map[api.Key]warmLoc, len(idxSnap))
	written := 0
	for _, seg := range segs {
		seg.mu.Lock()
		var pending []pendingRec
		scanErr := scanSegment(seg.f, seg.ID, func(r Record) error {
			if r.IsTomb {
				return nil
			}
			loc, ok := idxSnap[r.Key]
			if !ok || loc.segID != r.SegID || loc.offset != r.Offset {
				return nil
			}
			pending = append(pending, pendingRec{key: r.Key, body: r.Body})
			return nil
		})
		seg.mu.Unlock()
		if scanErr != nil {
			_ = tmp.Close()
			_ = os.RemoveAll(compactDir)
			return nil, nil, 0, fmt.Errorf("compact: scan: %w", scanErr)
		}
		for _, p := range pending {
			segID, offset, wErr := tmp.Put(p.key, p.body)
			if wErr != nil {
				_ = tmp.Close()
				_ = os.RemoveAll(compactDir)
				return nil, nil, 0, fmt.Errorf("compact: write: %w", wErr)
			}
			recSize := int64(HeaderLen + len(p.body) + FooterLen)
			// Preserve protected from the pre-compaction index; the SIEVE pointer is set during
			// the rebuild (the list is rebuilt from orderedKeys).
			old := idxSnap[p.key]
			newIndex[p.key] = warmLoc{
				segID:     segID,
				offset:    offset,
				size:      recSize,
				protected: old.protected,
			}
			orderedKeys = append(orderedKeys, p.key)
			written++
		}
	}
	return newIndex, orderedKeys, written, nil
}

// ErrSegmentNotFound is returned by CompactSegment when the target is missing or active (Put
// writes to the active segment, so it cannot be compacted individually).
var ErrSegmentNotFound = errors.New("warm: segment not found or is active")

// compactRec is a temp-segment record the swap phase uses to update the index.
type compactRec struct {
	key    api.Key
	segID  int
	offset int64
	size   int64
}

// CompactSegment compacts a single non-active segment; ErrSegmentNotFound for active/missing.
func (s *Store) CompactSegment(segID int) error {
	s.metrics.IncCompactionTriggered()
	compactStart := time.Now()

	s.mu.RLock()
	target, idxSnap, err := s.locateCompactTargetRLocked(segID)
	if err != nil {
		s.mu.RUnlock()
		return err
	}

	if err := target.ensureOpen(); err != nil {
		s.mu.RUnlock()
		return fmt.Errorf("compact segment: open: %w", err)
	}
	s.fdCache.touch(target)

	target.mu.Lock()
	var pending []pendingRec
	scanErr := scanSegment(target.f, target.ID, func(r Record) error {
		if r.IsTomb {
			return nil
		}
		loc, ok := idxSnap[r.Key]
		if !ok || loc.segID != r.SegID || loc.offset != r.Offset {
			return nil
		}
		pending = append(pending, pendingRec{key: r.Key, body: r.Body})
		return nil
	})
	oldSegSize := target.size
	target.mu.Unlock()
	s.mu.RUnlock()
	if scanErr != nil {
		return fmt.Errorf("compact segment %d: scan: %w", segID, scanErr)
	}

	newSegID, recs, err := s.writeCompactTemp(segID, pending)
	if err != nil {
		return err
	}

	if err := s.swapCompactSegment(segID, newSegID, recs); err != nil {
		return err
	}

	// Record compaction duration and reclaimed bytes.
	var newSegSize int64
	for _, r := range recs {
		newSegSize += r.size
	}
	if reclaimed := oldSegSize - newSegSize; reclaimed > 0 {
		s.metrics.AddCompactionBytesReclaimed(reclaimed)
	}
	s.metrics.ObserveCompactionDuration(time.Since(compactStart))
	return nil
}

// locateCompactTargetRLocked returns the non-active segment with the given segID and a snapshot of
// its index entries; the caller must hold s.mu.RLock.
func (s *Store) locateCompactTargetRLocked(segID int) (*Segment, map[api.Key]warmLoc, error) {
	var target *Segment
	for _, seg := range s.segs {
		if seg.ID == segID {
			target = seg
			break
		}
	}
	if target == nil {
		return nil, nil, ErrSegmentNotFound
	}
	if len(s.segs) > 0 && s.segs[len(s.segs)-1].ID == segID {
		return nil, nil, ErrSegmentNotFound
	}

	s.idxMu.RLock()
	idxSnap := make(map[api.Key]warmLoc)
	for k, v := range s.index {
		if v.segID == segID {
			idxSnap[k] = v
		}
	}
	s.idxMu.RUnlock()
	return target, idxSnap, nil
}

// writeCompactTemp writes live records to a temp segment file; returns the new segID + metadata
// for the swap phase.
func (s *Store) writeCompactTemp(segID int, pending []pendingRec) (int, []compactRec, error) {
	newSegID := int(s.nextID.Add(1) - 1)
	tmpPath := filepath.Join(s.dir, segName(newSegID)+".tmp")
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600) //nolint:gosec // operator-configured path
	if err != nil {
		return 0, nil, fmt.Errorf("compact segment %d: create temp: %w", segID, err)
	}

	var recs []compactRec
	var off int64
	for _, p := range pending {
		recSize := int64(HeaderLen + len(p.body) + FooterLen)
		if err := writeRecordAt(tmpFile, off, magicLive, p.key, p.body); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			return 0, nil, fmt.Errorf("compact segment %d: write: %w", segID, err)
		}
		recs = append(recs, compactRec{
			key:    p.key,
			segID:  newSegID,
			offset: off,
			size:   recSize,
		})
		off += recSize
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return 0, nil, fmt.Errorf("compact segment %d: sync: %w", segID, err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return 0, nil, fmt.Errorf("compact segment %d: close temp: %w", segID, err)
	}
	return newSegID, recs, nil
}

// swapCompactSegment atomically replaces the old segment under s.mu.Lock and updates index
// entries still pointing at the old segID.
func (s *Store) swapCompactSegment(segID, newSegID int, recs []compactRec) error {
	tmpPath := filepath.Join(s.dir, segName(newSegID)+".tmp")

	s.mu.Lock()
	defer s.mu.Unlock()

	segIdx := -1
	for i, seg := range s.segs {
		if seg.ID == segID {
			segIdx = i
			break
		}
	}
	if segIdx < 0 {
		_ = os.Remove(tmpPath)
		return ErrSegmentNotFound
	}
	if segIdx == len(s.segs)-1 {
		_ = os.Remove(tmpPath)
		return ErrSegmentNotFound
	}

	finalPath := filepath.Join(s.dir, segName(newSegID))
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("compact segment %d: rename: %w", segID, err)
	}

	newSeg, err := openSegment(finalPath, newSegID, s.segMax)
	if err != nil {
		_ = os.Remove(finalPath)
		return fmt.Errorf("compact segment %d: open new: %w", segID, err)
	}
	newSeg.tryMmap()

	oldSeg := s.segs[segIdx]
	oldSeg.munmap()
	s.fdCache.remove(oldSeg.ID)
	_ = oldSeg.Close()
	_ = os.Remove(oldSeg.Path)

	s.segs[segIdx] = newSeg
	s.rebuildSegByID()
	s.fdCache.touch(newSeg)

	s.idxMu.Lock()
	defer s.idxMu.Unlock()
	for _, nr := range recs {
		cur, ok := s.index[nr.key]
		if !ok || cur.segID != segID {
			// Overwritten or deleted since the scan — leave the
			// orphaned record as dead space for the next compaction.
			continue
		}
		cur.segID = nr.segID
		cur.offset = nr.offset
		cur.size = nr.size
		s.index[nr.key] = cur
	}
	return nil
}

// SegmentCount returns the number of segments including the active one.
func (s *Store) SegmentCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.segs)
}

// NeedsSegmentCompaction returns the first non-active segment over the dead-byte threshold.
func (s *Store) NeedsSegmentCompaction() (int, bool) {
	s.mu.RLock()
	if len(s.segs) <= 1 {
		s.mu.RUnlock()
		return 0, false
	}
	segs := make([]*Segment, len(s.segs))
	copy(segs, s.segs)
	s.mu.RUnlock()

	s.idxMu.RLock()
	livePerSeg := make(map[int]int64)
	for _, loc := range s.index {
		livePerSeg[loc.segID] += loc.size
	}
	s.idxMu.RUnlock()

	// Check each non-active segment.
	for i := range len(segs) - 1 {
		seg := segs[i]
		seg.mu.Lock()
		segSize := seg.size
		seg.mu.Unlock()
		if segSize == 0 {
			continue
		}
		live := livePerSeg[seg.ID]
		deadRatio := 1.0 - float64(live)/float64(segSize)
		if deadRatio >= CompactionThreshold {
			return seg.ID, true
		}
	}
	return 0, false
}

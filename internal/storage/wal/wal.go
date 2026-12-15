// Package wal implements an append-only write-ahead log for the storage index — which keys
// live in which warm-tier segment at which offset, so the index can be rebuilt after a crash
// without scanning segments. v3 uses 128-bit keys with no v1/v2 decode path (clean break;
// existing WAL files are deleted on upgrade). Record layout (little-endian):
//
// v3 base (33 bytes, op=1 PUT / op=2 DELETE):
//
//	[1]  op        PUT=1, DELETE=2
//	[16] key       api.Key (128-bit)
//	[4]  seg_id    int32 (PUT only; 0 for DELETE)
//	[8]  offset    int64 (PUT only; 0 for DELETE)
//	[4]  crc32c    checksum of the preceding 29 bytes
//
// v3 +size (41 bytes, op=3 PUT only):
//
//	[1]  op        PUT_V2=3
//	[16] key       api.Key (128-bit)
//	[4]  seg_id    int32
//	[8]  offset    int64
//	[8]  size      int64 (on-disk record size: HeaderLen + body + FooterLen)
//	[4]  crc32c    checksum of the preceding 37 bytes
//
// +size records persist the record size so WAL replay skips RecomputeStats; replay auto-detects
// the two widths by the op byte (no format header). The WAL is truncated after a checkpoint.
//
// Async mode: OpenAsync starts walSyncLoop, which batches channel-enqueued entries and writes
// them to the O_DSYNC/O_SYNC descriptor once per syncInterval (default 100 ms) — eliminating the
// serialization of holding l.mu across f.Sync() per Append (issue #220). Enqueue/EnqueueBatch
// are non-blocking, drop-on-full; rebuildIndexFromScan is the durability backstop. Open stays
// synchronous for tests and rewriteWAL tmp files.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
)

const (
	opPut    byte = 1
	opDelete byte = 2
	opPutV2  byte = 3                      // PUT with record size (+size variant)
	recLen        = 1 + 16 + 4 + 8 + 4     // 33 bytes (v3 base: 128-bit key)
	recLenV2      = 1 + 16 + 4 + 8 + 8 + 4 // 41 bytes (v3 +size: adds 8-byte size)
	crcLen        = 29                     // bytes covered by CRC in v3 base
	crcLenV2      = 37                     // bytes covered by CRC in v3 +size

	// syncChSize bounds the async entry channel (matches tombstoneQueue/warmEvictQueue patterns);
	// ~200 entries/cycle at 2000 req/s and 100 ms sync — well within 4096.
	syncChSize = 4096

	// DefaultSyncInterval is the async fsync batching interval (ADR-0024).
	DefaultSyncInterval = 100 * time.Millisecond
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// entryBufPool pools 41-byte encode buffers for the Enqueue path; base entries use the first
// 33 bytes as a sub-slice. Reslicing to full capacity on Get keeps +size writes panic-free.
var entryBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, recLenV2)
		return &buf
	},
}

// Entry is a single WAL record.
type Entry struct {
	Op     byte
	Key    api.Key
	SegID  int32
	Offset int64
	Size   int64 // +size variant only: on-disk record size (0 for base entries)
}

// Log is an append-only WAL opened with O_DSYNC (Linux) or O_SYNC (others) — every Write()
// is durable without explicit fsync. Sync mode (Open) is durable per write; async (OpenAsync)
// batches Enqueue'd entries once per syncInterval.
type Log struct {
	f *os.File
	// Async-mode fields. nil/zero when opened with Open (sync mode).
	syncCh  chan []byte        // buffered 4096; carries encoded entries
	flushCh chan chan struct{} // per-caller done channels for Sync()
	stopCh  chan struct{}
	// metrics holds Prometheus collectors; nil when unregistered (tests, sync-only).
	metrics *Metrics
	path    string
	// writeBuf coalesces one drain batch into a single Write; owned by the sync loop, grown
	// under mu to syncChSize*recLenV2 (~168 KiB) and reused. Zero-length in sync mode.
	writeBuf     []byte
	syncWg       sync.WaitGroup
	syncInterval time.Duration
	dropped      atomic.Int64
	lastSync     atomic.Int64 // Unix nanoseconds; 0 = never synced
	mu           sync.Mutex
}

// Open opens or creates a synchronous-mode WAL; writes are durable via O_DSYNC/O_SYNC.
func Open(path string) (*Log, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND|syncFlag, 0o600) //nolint:gosec // operator-configured path
	if err != nil {
		return nil, fmt.Errorf("wal: open %s: %w", path, err)
	}
	return &Log{f: f, path: path}, nil
}

// OpenAsync opens an async-mode WAL and starts walSyncLoop: batched writes to the O_DSYNC/O_SYNC
// descriptor (each Write durable); the loop updates lastSyncTime and handles flush requests.
// syncInterval <= 0 selects sync mode — Enqueue falls back to Append, no loop started.
func OpenAsync(path string, syncInterval time.Duration) (*Log, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND|syncFlag, 0o600) //nolint:gosec // operator-configured path
	if err != nil {
		return nil, fmt.Errorf("wal: open %s: %w", path, err)
	}
	l := &Log{
		f:            f,
		path:         path,
		syncInterval: syncInterval,
	}
	if syncInterval <= 0 {
		// Synchronous mode: no sync loop, Enqueue falls back to Append.
		return l, nil
	}
	l.syncCh = make(chan []byte, syncChSize)
	l.flushCh = make(chan chan struct{}, 1)
	l.stopCh = make(chan struct{})
	l.syncWg.Add(1)
	go l.walSyncLoop()
	return l, nil
}

// encodeEntry encodes an Entry into a pooled buffer — 41 bytes for +size (opPutV2), a 33-byte
// sub-slice for base. The pool stores 41-byte buffers; reslicing to full capacity on Get keeps
// +size writes panic-free even after a base sub-slice was returned.
func encodeEntry(e Entry) []byte {
	bufp := entryBufPool.Get().(*[]byte)
	buf := (*bufp)[:cap(*bufp)] // reslice to full capacity (always recLenV2)
	buf[0] = e.Op
	copy(buf[1:17], e.Key[:])
	binary.LittleEndian.PutUint32(buf[17:21], uint32(e.SegID))  //nolint:gosec // seg IDs are small
	binary.LittleEndian.PutUint64(buf[21:29], uint64(e.Offset)) //nolint:gosec // offsets are positive
	if e.Op == opPutV2 {
		binary.LittleEndian.PutUint64(buf[29:37], uint64(e.Size)) //nolint:gosec // size is positive
		crc := crc32.Checksum(buf[:crcLenV2], crcTable)
		binary.LittleEndian.PutUint32(buf[37:41], crc)
		return buf[:recLenV2]
	}
	crc := crc32.Checksum(buf[:crcLen], crcTable)
	binary.LittleEndian.PutUint32(buf[29:33], crc)
	return buf[:recLen]
}

// Append writes one entry to the WAL, durable via O_DSYNC/O_SYNC (no explicit fsync). Use for
// synchronous logs (opened with Open); handles both record widths.
func (l *Log) Append(e Entry) error {
	buf := encodeEntry(e)
	defer entryBufPool.Put(&buf)

	l.mu.Lock()
	defer l.mu.Unlock()

	if _, err := l.f.Write(buf); err != nil {
		return fmt.Errorf("wal: write: %w", err)
	}
	return nil
}

// Enqueue encodes and enqueues one entry for async fsync; non-blocking — a full channel drops
// the entry (counter incremented); rebuildIndexFromScan is the durability backstop. Sync-only
// log (syncCh == nil): falls back to synchronous Append.
func (l *Log) Enqueue(e Entry) error {
	if l.syncCh == nil {
		return l.Append(e)
	}
	buf := encodeEntry(e)
	l.metrics.IncWriteTotal(1)
	select {
	case l.syncCh <- buf:
	default:
		l.dropped.Add(1)
		entryBufPool.Put(&buf)
	}
	return nil
}

// EnqueueBatch enqueues entries individually with non-blocking sends; a channel that fills
// mid-batch drops the remainder (counted) and returns their buffers. Sync-only log: AppendBatch.
func (l *Log) EnqueueBatch(entries []Entry) {
	if l.syncCh == nil {
		_ = l.AppendBatch(entries)
		return
	}
	for _, e := range entries {
		buf := encodeEntry(e)
		l.metrics.IncWriteTotal(1)
		select {
		case l.syncCh <- buf:
		default:
			l.dropped.Add(1)
			entryBufPool.Put(&buf)
		}
	}
}

// walSyncLoop drains the sync channel, writes pending entries under l.mu, and fsyncs once per
// cycle. Triggers: tick.C (periodic batching), flushCh (immediate flush from Sync(), carrying a
// per-caller done channel), stopCh (Close: drain, close pending flush channels, then exit).
func (l *Log) walSyncLoop() {
	defer l.syncWg.Done()
	ticker := time.NewTicker(l.syncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			l.drainAndSync(nil)
		case done := <-l.flushCh:
			l.drainAndSync(done)
		case <-l.stopCh:
			l.drainAndSync(nil)
			// Close flush requests that arrived during shutdown so Sync() callers don't deadlock.
			for {
				select {
				case done := <-l.flushCh:
					close(done)
				default:
					return
				}
			}
		}
	}
}

// drainAndSync drains syncCh and writes everything in one batched Write under l.mu — one
// synchronous syscall per cycle instead of one per entry (per-entry writes made Close-time
// drains stall on saturated disks). A non-nil done is closed after the flush (or an empty drain).
func (l *Log) drainAndSync(done chan struct{}) {
	var batch [][]byte
	for {
		select {
		case buf := <-l.syncCh:
			batch = append(batch, buf)
		default:
			goto write
		}
	}
write:
	if len(batch) == 0 {
		if done != nil {
			close(done)
		}
		return
	}
	writeStart := time.Now()
	l.mu.Lock()
	l.writeBuf = l.writeBuf[:0]
	for _, buf := range batch {
		l.writeBuf = append(l.writeBuf, buf...)
		entryBufPool.Put(&buf)
	}
	_, writeErr := l.f.Write(l.writeBuf)
	if writeErr == nil {
		l.lastSync.Store(time.Now().UnixNano())
	} else {
		// os.File.Write is all-or-nothing on error — count the whole batch as dropped.
		l.dropped.Add(int64(len(batch)))
	}
	l.mu.Unlock()
	l.metrics.ObserveWriteDuration(time.Since(writeStart))
	if done != nil {
		close(done)
	}
}

// Sync triggers an immediate drain and waits for the sync loop to complete it. Writes are
// already durable via O_DSYNC/O_SYNC — Sync() ensures enqueued entries are written and updates
// lastSyncTime. Concurrent-safe (serialized by flushCh); returns nil once Close is in progress.
// Sync-only log: no-op (Append writes are already durable).
func (l *Log) Sync() error {
	if l.syncCh == nil {
		return nil
	}
	done := make(chan struct{})
	select {
	case l.flushCh <- done:
	case <-l.stopCh:
		return nil
	}
	select {
	case <-done:
		return nil
	case <-l.stopCh:
		return nil
	}
}

// SetMetrics injects collectors before the first Enqueue; nil is safe (no-op methods).
func (l *Log) SetMetrics(m *Metrics) {
	l.metrics = m
}

// QueueDepth returns entries buffered in the async channel; 0 for sync-only logs.
func (l *Log) QueueDepth() int {
	if l.syncCh == nil {
		return 0
	}
	return len(l.syncCh)
}

// DroppedEntries returns entries dropped on a full channel, resetting the counter (delta owned
// by the caller); use for Prometheus export.
func (l *Log) DroppedEntries() int64 {
	return l.dropped.Swap(0)
}

// LastSyncTime returns the last successful sync; zero if the loop never completed a cycle.
func (l *Log) LastSyncTime() time.Time {
	ns := l.lastSync.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// Replay reads all valid entries and calls fn for each; corrupt trailing records (partial
// writes from a crash) are silently skipped. Widths auto-detected by the op byte (opPutV2 = 41).
func Replay(path string, fn func(Entry) error) error {
	f, err := os.Open(path) //nolint:gosec // operator-configured path
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("wal: open for replay %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	buf := make([]byte, recLenV2) // max record size
	for {
		if _, err := io.ReadFull(f, buf[:recLen]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return fmt.Errorf("wal: read: %w", err)
		}

		if buf[0] == opPutV2 {
			// +size record: read 8 more bytes for the size field.
			if _, err := io.ReadFull(f, buf[recLen:]); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					return nil
				}
				return fmt.Errorf("wal: read v2: %w", err)
			}
			crc := crc32.Checksum(buf[:crcLenV2], crcTable)
			stored := binary.LittleEndian.Uint32(buf[37:41])
			if crc != stored {
				return nil
			}
			var key api.Key
			copy(key[:], buf[1:17])
			e := Entry{
				Op:     opPutV2,
				Key:    key,
				SegID:  int32(binary.LittleEndian.Uint32(buf[17:21])), //nolint:gosec // bounded by segment count
				Offset: int64(binary.LittleEndian.Uint64(buf[21:29])), //nolint:gosec // file offsets
				Size:   int64(binary.LittleEndian.Uint64(buf[29:37])), //nolint:gosec // record sizes
			}
			if err := fn(e); err != nil {
				return err
			}
		} else {
			// base record: 33 bytes already read.
			crc := crc32.Checksum(buf[:crcLen], crcTable)
			stored := binary.LittleEndian.Uint32(buf[29:33])
			if crc != stored {
				return nil
			}
			var key api.Key
			copy(key[:], buf[1:17])
			e := Entry{
				Op:     buf[0],
				Key:    key,
				SegID:  int32(binary.LittleEndian.Uint32(buf[17:21])), //nolint:gosec // bounded by segment count
				Offset: int64(binary.LittleEndian.Uint64(buf[21:29])), //nolint:gosec // file offsets
			}
			if err := fn(e); err != nil {
				return err
			}
		}
	}
}

// AppendBatch writes entries and syncs once — for batches without per-entry durability. On a
// partial failure entries 0..N-1 may already be in the file buffer; callers needing all-or-
// nothing must use a temp file + rename. Per-entry durability: Append.
func (l *Log) AppendBatch(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range entries {
		buf := encodeEntry(e)
		if _, err := l.f.Write(buf); err != nil {
			entryBufPool.Put(&buf)
			return fmt.Errorf("wal: batch write: %w", err)
		}
		entryBufPool.Put(&buf)
	}
	return nil
}

// Truncate discards the WAL contents (called after a checkpoint).
func (l *Log) Truncate() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.f.Truncate(0); err != nil {
		return fmt.Errorf("wal: truncate: %w", err)
	}
	if _, err := l.f.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("wal: seek: %w", err)
	}
	return l.f.Sync()
}

// Close stops the sync loop (draining + final fsync), then closes the WAL file.
func (l *Log) Close() error {
	if l.syncCh != nil {
		// Stop the sync loop: close stopCh, wait for drain + final fsync.
		close(l.stopCh)
		l.syncWg.Wait()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.f.Close()
}

// IsPut returns true if the entry is a PUT (base or +size).
func (e Entry) IsPut() bool { return e.Op == opPut || e.Op == opPutV2 }

// IsDelete returns true if the entry is a DELETE.
func (e Entry) IsDelete() bool { return e.Op == opDelete }

// HasSize reports whether the entry carries a record size; Size==0 entries need RecomputeStats.
func (e Entry) HasSize() bool { return e.Op == opPutV2 }

// PutEntry creates a base PUT entry (no size); replay backfills size via RecomputeStats.
func PutEntry(key api.Key, segID int32, offset int64) Entry {
	return Entry{Op: opPut, Key: key, SegID: segID, Offset: offset}
}

// PutEntryWithSize creates a +size PUT entry so replay can set index size directly (no scan).
func PutEntryWithSize(key api.Key, segID int32, offset, size int64) Entry {
	return Entry{Op: opPutV2, Key: key, SegID: segID, Offset: offset, Size: size}
}

// DeleteEntry creates a DELETE WAL entry.
func DeleteEntry(key api.Key) Entry {
	return Entry{Op: opDelete, Key: key}
}

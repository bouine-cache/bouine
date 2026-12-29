package storage

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/storage/cachaner"
	"github.com/bouine-cache/bouine/internal/storage/evictor"
	"github.com/bouine-cache/bouine/internal/storage/sieve"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// inlineEvictCap bounds inline evictions in Put under the shard write lock; remaining overshoot
// goes to the background sweeper (Phase 2b), bounding worst-case lock hold time.
const inlineEvictCap = 4

// defaultReaperInterval is how often the TTL reaper scans; overridable via HotConfig.
const defaultReaperInterval = 30 * time.Second

// reaperShardBudget caps the write-lock hold time on one shard per reaper pass.
const reaperShardBudget = 10 * time.Millisecond

// HotStore is the sharded in-memory (L0) tier implementing Store with SIEVE eviction; Put evicts
// at most inlineEvictCap inline, then signals the sweeper — overshoot: one Put's object. Stable.
type HotStore struct {
	logger observability.Logger
	// done is closed by Close() to stop all background goroutines.
	done chan struct{}
	// evictSignal receives shards needing post-inline-cap eviction; buffered, sends coalesce.
	evictSignal chan int
	// onEvict fires for backed entries removed by non-SIEVE paths; tombstone the backup copy.
	onEvict func(key api.Key)
	// onEntryRemoved fires when ANY entry leaves the shard (SIEVE, reaper, ban, Delete, overwrite),
	// with the object for admin reverse indexes; under the shard lock — enqueue only, never block.
	onEntryRemoved func(key api.Key, obj *api.Object)
	// surrIdx is the surrogate→keys reverse index for admin KeysBySurrogate, maintained inline on
	// Put/removal; nil disables indexing and lookups always scan.
	surrIdx *surrogateIndex
	// onEvictDemoted fires instead of onEvict on SIEVE eviction: Unprotect the warm copy (#484).
	onEvictDemoted func(key api.Key)
	// mayReap gates reaping expired KeepGrace entries (ADR-0051); nil reaps everything.
	mayReap func(obj *api.Object) bool
	// slab allocates body bytes from mmap'd regions (less GC pressure); nil means Go heap.
	slab   *SlabAllocator
	shards []shard
	// bans is the lazy ban list state; objects stored AFTER a ban's CreatedAt are exempt
	// (RFC 9111 §4.4) and the TTL reaper prunes expired bans each tick.
	bans banListState
	wg   sync.WaitGroup

	// lastBanScan is when the last eager ban scan completed (UnixNano, atomic so Ban stays
	// lock-free); Ban coalesces scans within banScanCoalesceWindow so a storm costs one scan.
	lastBanScan atomic.Int64
	maxBytes    int64
	mask        uint64
	// slabAll marks every stored body as slab memory (hotEntry.bodySlab). Only
	// NewHotStoreSimulatedSlab sets it, off Linux, where the allocator hands out nothing.
	slabAll        bool
	reaperInterval time.Duration
	banTTL         time.Duration
}

// activeBan is a compiled, time-stamped ban predicate, shared by pointer between the list, the
// pattern index, and (surrogate-only bans) the lock-free set, so a refresh updates every view.
type activeBan struct {
	pred banPredicate
	// created is the ban's TTL anchor; written and read only under banListState.mu.
	created time.Time
	// pattern records the comparable pattern fields (CreatedAt excluded) used to dedup re-issued
	// bans: re-registering refreshes in place instead of growing the list.
	pattern banPattern
	// exemptNanos is the exemption instant as UnixNano (noExemption = zero time): objects stored
	// after it are not subject (RFC 9111 §4.4). Atomic — the surrogate set reads it lock-free.
	exemptNanos atomic.Int64
	// surrogate marks a surrogate-key-only ban (surrogate set, not the snapshot). Immutable.
	surrogate bool
}

// noExemption encodes zero exemption; MinInt64, not 0, so epoch exemptions stay representable.
const noExemption = math.MinInt64

// exemptAfter returns the exemption instant (zero = no exemption: all objects subject).
func (b *activeBan) exemptAfter() time.Time {
	n := b.exemptNanos.Load()
	if n == noExemption {
		return time.Time{}
	}
	return time.Unix(0, n)
}

// setExemptAfter publishes a new exemption instant.
func (b *activeBan) setExemptAfter(t time.Time) {
	if t.IsZero() {
		b.exemptNanos.Store(noExemption)
		return
	}
	b.exemptNanos.Store(t.UnixNano())
}

// banPattern holds the comparable pattern fields of a BanExpr; equal patterns are the same ban.
type banPattern struct {
	hostRegex    string
	pathRegex    string
	surrogateKey string
}

// patternOf extracts the comparable identity of expr.
func patternOf(expr api.BanExpr) banPattern {
	return banPattern{
		hostRegex:    expr.HostRegex,
		pathRegex:    expr.PathRegex,
		surrogateKey: expr.SurrogateKey,
	}
}

// DefaultBanTTL bounds lazy-ban lifetime (bouine policy, not RFC; ADR-0045) — older bans can
// match nothing live. Exported for the hot-config knob surface. Unstable.
const DefaultBanTTL = 24 * time.Hour

// banListCap bounds the lazy ban list; the oldest bans drop first (least likely to match anything
// still cached). Registration and the hit-path check are O(1) amortized — it bounds retention.
const banListCap = 4096

// banScanCoalesceWindow bounds Ban's eager rescans (the expensive O(entries) half). Within the
// window a prior scan suffices; missed entries are caught lazily or by the reaper.
const banScanCoalesceWindow = 50 * time.Millisecond

// shard is one partition of the hot tier. The struct is padded to 128 bytes
// (two 64-byte cache lines) so that per-shard atomic counters on adjacent
// shards never share a cache line — false sharing between shards would
// reintroduce the same contention the per-shard counters exist to eliminate.
// The first cache line holds the lock and map state; the second holds the
// statistics counters, keeping lock acquisition and stats increments on
// separate lines.
type shard struct {
	entries     map[api.Key]*hotEntry
	evict       evictor.List[api.Key]
	bytes       int64
	backedCount int64 // entries with a backup (cheap to evict)
	mu          sync.RWMutex

	// Per-shard statistics. These were previously global atomics on HotStore,
	// causing every core to contend on the same cache line on every Get.
	// Moving them here means goroutines operating on different shards never
	// share a cache line for stats updates.
	hits       atomic.Int64
	misses     atomic.Int64
	evictions  atomic.Int64
	graceHolds atomic.Int64
	graceSkips atomic.Int64

	// Pad to 128 bytes (2 cache lines). The fields above total 104 bytes;
	// 24 bytes of padding ensure the next shard starts on a fresh cache line.
	_ [24]byte
}

type hotEntry struct {
	obj   *api.Object
	entry *evictor.Entry[api.Key]
	// hasBackup: the object also exists in a slower tier; eviction prefers these (recoverable).
	hasBackup bool
	// bodySlab: obj.Body is slab memory, which eviction recycles under readers, so Get copies it
	// out. A body the slab could not place stays on the Go heap and is served as it is.
	bodySlab bool
	// windowHits is a per-TTL-window access count on every Get (unlike Object.Hits, which only
	// counts the SIEVE slow path); reset on Put; feeds the refresh popularity gate.
	windowHits atomic.Int64
}

// hotEntryPool reuses hotEntry structs across Put/Delete cycles. Reset on acquire; not returned
// when windowHits is non-zero (Delete clears it, but defensive).
var hotEntryPool = sync.Pool{
	New: func() any { return new(hotEntry) },
}

// newEvictList builds the per-shard eviction list from HotConfig: SIEVE default; cachaner (3-bit
// freq counter, up to 7 second chances) when EvictionCachaner. The warm tier has a twin dispatch.
func newEvictList(cfg HotConfig) evictor.List[api.Key] {
	if cfg.HotEvictionAlgorithm == config.EvictionCachaner {
		return cachaner.NewList[api.Key]()
	}
	return sieve.NewList[api.Key]()
}

// evictionLog is a deferred log record collected under the shard lock, flushed after release.
// Only unbacked evictions are recorded — backed ones are benign and already counted by metrics.
type evictionLog struct {
	varyKey string
	reason  string
	size    int64
	key     api.Key
}

func (h *HotStore) flushEvictionLogs(logs []evictionLog) {
	for _, e := range logs {
		attrs := []any{
			"reason", e.reason,
			"size_bytes", e.size,
			"key", e.key,
		}
		if e.varyKey != "" {
			attrs = append(attrs, "vary_key", e.varyKey)
		}
		h.logger.Warn("evicted from hot store", attrs...)
	}
}

func recordEviction(logs *[]evictionLog, key api.Key, entry *hotEntry, reason string) {
	if entry == nil || entry.obj == nil || entry.hasBackup {
		return
	}
	*logs = append(*logs, evictionLog{
		key:     key,
		reason:  reason,
		size:    objSize(entry.obj),
		varyKey: entry.obj.VaryKey,
	})
}

// evictReason classifies notifyEvict callers; OnEvict is suppressed for SIEVE paths (Fix A, #484).
type evictReason int

const (
	evictReasonSIEVE  evictReason = iota // inline Put, background sweeper
	evictReasonReaper                    // reapShard — TTL expiry
	evictReasonBan                       // evictBanned, banShard
	evictReasonDelete                    // Delete, Put overwrite-replace
)

// HotConfig configures the hot store.
type HotConfig struct {
	// Logger receives eviction records; defaults to a SampledLogger wrapping slog.Default().
	Logger observability.Logger
	// OnEvict fires for backed entries removed by non-SIEVE paths; tombstone the backup copy.
	OnEvict func(key api.Key)
	// OnEvictDemoted fires instead of OnEvict on SIEVE eviction: Unprotect the warm copy (#484).
	OnEvictDemoted func(key api.Key)
	// OnEntryRemoved fires for ANY entry leaving the shard, with the object, for reverse indexes.
	OnEntryRemoved func(key api.Key, obj *api.Object)
	// MayReap gates reaping expired KeepGrace entries (ADR-0051); nil reaps everything.
	MayReap func(obj *api.Object) bool
	// HotEvictionAlgorithm selects the hot policy (see config.EvictionAlgorithm); "" = SIEVE.
	HotEvictionAlgorithm config.EvictionAlgorithm
	// MaxBytes is the total memory budget across all shards.
	MaxBytes int64
	// NumShards overrides the shard count; zero means min(NumCPU, 64).
	NumShards int
	// ReaperInterval sets the TTL reaper period; 0 = default 30s, negative = lazy expiry only.
	ReaperInterval time.Duration
	// BanTTL bounds lazy-ban lifetime; zero = 24h default (see DefaultBanTTL, ADR-0045).
	BanTTL time.Duration
	// Slab enables the mmap'd slab allocator for bodies (less GC pressure) on Linux; elsewhere,
	// and by default, bodies stay on the Go heap.
	Slab bool
}

// NewHotStore creates the sharded in-memory store and starts the sweeper.
func NewHotStore(cfg HotConfig) *HotStore {
	return newHotStore(cfg, false)
}

// NewHotStoreSimulatedSlab is NewHotStore with Slab set, for tests and gate benchmarks of the hit
// path a slab store takes. Off Linux, where the slab allocator hands out nothing, it installs that
// no-op allocator and marks every stored body as slab memory, so Get copies bodies out into clones
// exactly as it does for slab-allocated bodies on Linux. On Linux it is NewHotStore with Slab set.
func NewHotStoreSimulatedSlab(cfg HotConfig) *HotStore {
	cfg.Slab = true
	return newHotStore(cfg, true)
}

func newHotStore(cfg HotConfig, simulateSlab bool) *HotStore {
	cfg.Logger = observability.ResolveLogger(cfg.Logger)
	n := cfg.NumShards
	if n <= 0 {
		n = runtime.NumCPU()
		if n > 64 {
			n = 64
		}
	}
	// Round up to power of two for fast modulo.
	n = nextPow2(n)

	shards := make([]shard, n)
	for i := range shards {
		shards[i].entries = make(map[api.Key]*hotEntry)
		shards[i].evict = newEvictList(cfg)
	}
	reaperInterval := defaultReaperInterval
	if cfg.ReaperInterval > 0 {
		reaperInterval = cfg.ReaperInterval
	}
	banTTL := DefaultBanTTL
	if cfg.BanTTL > 0 {
		banTTL = cfg.BanTTL
	}
	h := &HotStore{
		shards:         shards,
		mask:           uint64(n - 1), //nolint:gosec // n is always a positive power of two
		maxBytes:       cfg.MaxBytes,
		evictSignal:    make(chan int, n),
		reaperInterval: reaperInterval,
		banTTL:         banTTL,
		mayReap:        cfg.MayReap,
		done:           make(chan struct{}),
		logger:         cfg.Logger,
		onEvict:        cfg.OnEvict,
		onEvictDemoted: cfg.OnEvictDemoted,
		surrIdx:        newSurrogateIndex(),
	}
	// Maintain the built-in reverse index inline via onEntryRemoved; compose with caller callbacks.
	removeFromIdx := func(key api.Key, obj *api.Object) {
		h.surrIdx.remove(key, obj)
	}
	if cfg.OnEntryRemoved != nil {
		caller := cfg.OnEntryRemoved
		h.onEntryRemoved = func(key api.Key, obj *api.Object) {
			removeFromIdx(key, obj)
			caller(key, obj)
		}
	} else {
		h.onEntryRemoved = removeFromIdx
	}
	h.bans.ttl = banTTL
	if cfg.Slab {
		slab, err := NewSlabAllocator()
		switch {
		case err != nil:
			cfg.Logger.Warn("slab allocator init failed, falling back to Go heap", "error", err)
		case slab.enabled():
			// Get copies out the bodies this allocator places, because eviction recycles slab
			// memory (hotEntry.bodySlab). A no-op allocator places nothing and stays uninstalled.
			h.slab = slab
		case simulateSlab:
			h.slab = slab
			h.slabAll = true
		}
	}
	h.wg.Add(2)
	go h.sweeper()
	if cfg.ReaperInterval >= 0 {
		go h.reaperLoop()
	} else {
		// Balance the Add(2) above when reaping is disabled.
		h.wg.Done()
	}
	return h
}

func (h *HotStore) shard(key api.Key) *shard {
	return &h.shards[key.Hash64()&h.mask]
}

// Get looks up key; a miss returns nil + empty source, not an error. Bans are checked lazily.
// Fast path (visited set): read lock only; slow path upgrades to a write lock to set the bit.
func (h *HotStore) Get(_ context.Context, key api.Key) (*api.Object, api.Source, error) {
	s := h.shard(key)

	// Fast path: read lock; a visited entry needs no write.
	s.mu.RLock()
	e := s.entries[key]
	if e != nil && e.entry.Visited() {
		e.windowHits.Add(1)
		stored := e.obj
		ret := h.detachBody(e)
		s.mu.RUnlock()
		if h.matchesActiveBan(ret) {
			h.evictBanned(s, key, stored)
			s.misses.Add(1)
			return nil, "", nil
		}
		s.hits.Add(1)
		return ret, api.SourceHot, nil
	}
	s.mu.RUnlock()

	if e == nil {
		s.misses.Add(1)
		return nil, "", nil
	}

	// Slow path: upgrade to write lock; re-check (may have been evicted between RUnlock and Lock).
	s.mu.Lock()
	e = s.entries[key]
	var stored *api.Object
	if e != nil {
		s.evict.Access(key, func(k api.Key) *evictor.Entry[api.Key] {
			return e.entry
		})
		// Atomic increment: the warm-tier encoder reads Hits outside the shard lock (#218); the
		// lock serializes writers, the atomic store pairs with the encoder's atomic load.
		atomic.AddUint64(&e.obj.Hits, 1)
		e.windowHits.Add(1)
		stored = e.obj
	}
	var ret *api.Object
	if stored != nil {
		ret = h.detachBody(e)
	}
	s.mu.Unlock()

	if ret == nil {
		s.misses.Add(1)
		return nil, "", nil
	}
	if h.matchesActiveBan(ret) {
		h.evictBanned(s, key, stored)
		s.misses.Add(1)
		return nil, "", nil
	}
	s.hits.Add(1)
	return ret, api.SourceHot, nil
}

// GetWithBody is Get for a caller that serves the body apart from the object. Such a caller gets
// the stored object itself on every hit, never a clone, so the head it composes from the object
// can be cached on the object instead of being rebuilt per hit. body is the body to serve when
// the stored one is slab memory, which eviction recycles: obj.Body must not be read then. It is a
// copy in a pooled buffer, which the caller hands back with ReleaseBody once the bytes have been
// written or copied elsewhere. body is nil when obj.Body can be served as it is.
//
// The visited-entry branch repeats the one in Get so that Get keeps its shape;
// TestHotStore_GetWithBody_Parity holds the two to the same result.
func (h *HotStore) GetWithBody(ctx context.Context, key api.Key) (obj *api.Object, body *[]byte, src api.Source, _ error) {
	s := h.shard(key)

	s.mu.RLock()
	e := s.entries[key]
	if e == nil || !e.entry.Visited() {
		// An entry not visited yet takes Get's write-locked path, which returns a body clone.
		s.mu.RUnlock()
		obj, src, err := h.Get(ctx, key)
		return obj, nil, src, err
	}
	e.windowHits.Add(1)
	stored := e.obj
	body = h.copiedBody(e)
	s.mu.RUnlock()
	if h.matchesActiveBan(stored) {
		h.evictBanned(s, key, stored)
		s.misses.Add(1)
		return nil, nil, "", nil
	}
	s.hits.Add(1)
	return stored, body, api.SourceHot, nil
}

// detachBody returns an object whose body outlives the entry: the stored object itself, which
// eviction never invalidates, unless the body is slab memory that eviction recycles; then a clone
// over a heap copy. MUST hold a read lock.
func (h *HotStore) detachBody(e *hotEntry) *api.Object {
	if body := h.detachedBody(e); body != nil {
		return e.obj.CloneForReturn(body)
	}
	return e.obj
}

// detachedBody returns a heap copy of the entry's body when it is slab memory that eviction
// recycles, and nil when the stored body can be served as it is. MUST hold a read lock.
func (h *HotStore) detachedBody(e *hotEntry) []byte {
	if !e.bodySlab || len(e.obj.Body) == 0 {
		return nil
	}
	heapBody := make([]byte, len(e.obj.Body))
	copy(heapBody, e.obj.Body)
	return heapBody
}

// copiedBody is detachedBody for a body that will be served and dropped, never kept: the copy
// comes from a pool (ReleaseBody), so a hit on it allocates nothing. MUST hold a read lock.
func (h *HotStore) copiedBody(e *hotEntry) *[]byte {
	if !e.bodySlab || len(e.obj.Body) == 0 {
		return nil
	}
	return copyBody(e.obj.Body)
}

// notifyEvict fires the OnEvict callback for a backed entry being evicted, under the shard write
// lock — the callback MUST NOT block or do I/O. slabFrees collects bodies freed after unlock.
func (h *HotStore) notifyEvict(key api.Key, entry *hotEntry, slabFrees *[][]byte, reason evictReason) {
	if h.slab != nil && entry.obj != nil {
		*slabFrees = append(*slabFrees, entry.obj.Body)
	}
	// Reverse-index maintenance fires for every removal, before the hasBackup early-return, so
	// the index can never keep a dead key.
	if h.onEntryRemoved != nil {
		h.onEntryRemoved(key, entry.obj)
	}
	if !entry.hasBackup {
		return
	}
	// SIEVE evictions demote (Unprotect) the warm copy so it stays live and SIEVE-evictable; other
	// removals tombstone — see tiered.go's warmUnprotectQueue drain (#484).
	if reason == evictReasonSIEVE {
		if h.onEvictDemoted != nil {
			h.onEvictDemoted(key)
		}
		return
	}
	if h.onEvict != nil {
		h.onEvict(key)
	}
}

func (h *HotStore) flushSlabFrees(bodies [][]byte) {
	if h.slab == nil {
		return
	}
	h.slab.FreeBatch(bodies)
}

// evictBanned removes a ban-matching entry; re-checks the pointer so a replacement isn't evicted.
func (h *HotStore) evictBanned(s *shard, key api.Key, obj *api.Object) {
	var slabFrees [][]byte
	s.mu.Lock()
	if cur, ok := s.entries[key]; ok && cur.obj == obj {
		h.notifyEvict(key, cur, &slabFrees, evictReasonBan)
		s.bytes -= objSize(obj)
		s.evict.Remove(cur.entry)
		delete(s.entries, key)
		s.evictions.Add(1)
		cur.obj = nil
		cur.entry = nil
		cur.hasBackup = false
		cur.windowHits.Store(0)
		hotEntryPool.Put(cur)
	}
	s.mu.Unlock()
	h.flushSlabFrees(slabFrees)
}

// Put stores an object: up to inlineEvictCap inline evictions when over budget, then the
// sweeper; backed entries evict first. An already cache-owned, exact-size body? Use PutOwned.
func (h *HotStore) Put(_ context.Context, key api.Key, obj *api.Object) error {
	// Slab alloc before the shard lock (its per-region mutex must not extend lock hold time); a
	// failed Alloc falls back to a heap body. Always store a cache-owned clone: callers reuse
	// response buffers and hit writevs alias the stored body zero-copy.
	ownedBody, bodySlab := h.allocSlabBody(obj.Body)
	return h.putStored(key, obj.CloneForStorage(ownedBody), bodySlab)
}

// allocSlabBody copies body into slab memory and reports it as slab-backed (hotEntry.bodySlab);
// nil, false when the store has no live slab, the body is empty, or the slab could not place it.
func (h *HotStore) allocSlabBody(body []byte) ([]byte, bool) {
	if h.slab == nil || len(body) == 0 {
		return nil, false
	}
	buf, slab := h.slab.Alloc(len(body))
	if !slab {
		return nil, false
	}
	copy(buf, body)
	return buf, true
}

// PutOwned is Put for callers handing over obj.Body — cache-owned, exact-size, immutable after
// the call; aliasing it avoids a second clone (84.7% of inuse heap on the rc1 5krps profile).
// Headers are still deep-cloned; slab still copies; an Alloc failure keeps the transferred body.
func (h *HotStore) PutOwned(_ context.Context, key api.Key, obj *api.Object) error {
	ownedBody, bodySlab := h.allocSlabBody(obj.Body)
	if ownedBody == nil {
		ownedBody = obj.Body
	}
	return h.putStored(key, obj.CloneForStorage(ownedBody), bodySlab)
}

// PutRefresh stores a metadata refresh — a 304's freshened object whose body
// the origin confirmed unchanged: when the entry at key is still the exact
// object the caller read before the revalidation (anchor — not replaced,
// reaped, or evicted since), the entry's metadata swaps in place and its body
// is neither read nor copied nor re-allocated; the anchor's identity is the
// proof the 304's confirmation applies to the stored bytes. Anything else —
// a nil anchor, an absent or different entry — is the ordinary Put, storing
// safeBody's bytes when given: obj.Body may alias slab memory a concurrent
// eviction already recycled and must never be read on that path.
func (h *HotStore) PutRefresh(ctx context.Context, key api.Key, obj *api.Object, anchor *api.Object, safeBody []byte) error {
	if anchor == nil {
		return h.putRefreshFallback(ctx, key, obj, safeBody)
	}
	s := h.shard(key)
	shardIdx := int(key.Hash64() & h.mask) //nolint:gosec // mask < len(shards) ≤ 64, never overflows int
	perShardMax := h.maxBytes / int64(len(h.shards))

	s.mu.Lock()
	e, exists := s.entries[key]
	if !exists || e.obj != anchor {
		s.mu.Unlock()
		return h.putRefreshFallback(ctx, key, obj, safeBody)
	}
	// The anchor is the entry's own object, so its Body is the entry's body
	// — kept, never read. An empty stored body passes an empty slice so
	// CloneForStorage never falls back to copying obj.Body.
	body := e.obj.Body
	if body == nil {
		body = []byte{}
	}
	stored := obj.CloneForStorage(body)
	size := objSize(stored)
	s.bytes += size - objSize(e.obj)
	// The refreshed headers may carry different surrogate tags.
	if h.surrIdx != nil {
		h.surrIdx.remove(key, e.obj)
	}
	e.obj = stored
	if h.surrIdx != nil {
		h.surrIdx.add(stored, key)
	}
	// One sweep of protection on refresh, mirroring the insert path (#484).
	e.entry.MarkVisited()
	// The replace path starts a fresh window and a fresh backup schedule.
	e.windowHits.Store(0)
	if e.hasBackup {
		s.backedCount--
		e.hasBackup = false
		if h.onEvict != nil {
			// Tombstone the warm backup exactly like the replace path;
			// the slab body stays — the in-place swap frees nothing.
			h.onEvict(key)
		}
	}
	over := s.bytes > perShardMax
	s.mu.Unlock()
	if over {
		select {
		case h.evictSignal <- shardIdx:
		default:
		}
	}
	return nil
}

// putRefreshFallback stores the refresh the ordinary way: the full Put with
// safeBody's bytes (never obj.Body, which the in-place contract allows to be
// unreadable slab memory).
func (h *HotStore) putRefreshFallback(ctx context.Context, key api.Key, obj *api.Object, safeBody []byte) error {
	if safeBody == nil {
		return h.Put(ctx, key, obj)
	}
	return h.Put(ctx, key, obj.CloneForStorage(safeBody))
}

//nolint:funlen // 52 statements: eviction loop is inherently linear; extracting would harm readability
func (h *HotStore) putStored(key api.Key, stored *api.Object, bodySlab bool) error {
	size := objSize(stored)
	s := h.shard(key)
	shardIdx := int(key.Hash64() & h.mask) //nolint:gosec // mask < len(shards) ≤ 64, never overflows int
	perShardMax := h.maxBytes / int64(len(h.shards))

	var logs []evictionLog
	var slabFrees [][]byte
	s.mu.Lock()
	stillOver := false
	for range inlineEvictCap {
		if s.bytes+size <= perShardMax || s.evict.Len() == 0 {
			break
		}
		evKey, ok := s.evictPreferBacked()
		if !ok {
			break
		}
		if old, exists := s.entries[evKey]; exists {
			recordEviction(&logs, evKey, old, "inline_overshoot")
			h.notifyEvict(evKey, old, &slabFrees, evictReasonSIEVE)
			s.bytes -= objSize(old.obj)
			delete(s.entries, evKey)
			s.evictions.Add(1)
			old.obj = nil
			old.entry = nil
			old.hasBackup = false
			old.windowHits.Store(0)
			hotEntryPool.Put(old)
		}
	}
	if s.bytes+size > perShardMax {
		stillOver = true
	}

	if old, exists := s.entries[key]; exists {
		h.notifyEvict(key, old, &slabFrees, evictReasonDelete)
		s.bytes -= objSize(old.obj)
		s.evict.Remove(old.entry)
		// An overwrite replaces the surrogate tags: drop the old index entries first.
		if h.surrIdx != nil && old.obj != nil {
			h.surrIdx.remove(key, old.obj)
		}
		if old.hasBackup {
			s.backedCount--
		}
		old.obj = nil
		old.entry = nil
		old.hasBackup = false
		old.windowHits.Store(0)
		hotEntryPool.Put(old)
	}

	se, _ := s.evict.Access(key, func(k api.Key) *evictor.Entry[api.Key] {
		return nil // force insert
	})
	se.MarkVisited() // one sweep of protection on insert (#484)
	e := hotEntryPool.Get().(*hotEntry)
	e.obj = stored
	e.entry = se
	e.bodySlab = bodySlab || h.slabAll
	s.entries[key] = e
	s.bytes += size
	if h.surrIdx != nil {
		h.surrIdx.add(stored, key)
	}
	s.mu.Unlock()
	h.flushEvictionLogs(logs)
	h.flushSlabFrees(slabFrees)

	// Signal the sweeper if still over budget; non-blocking — a full channel means a signal pends.
	if stillOver {
		select {
		case h.evictSignal <- shardIdx:
		default:
		}
	}
	return nil
}

// reaperLoop periodically removes entries past TTL + SWR + SIE so dead entries never accumulate.
func (h *HotStore) reaperLoop() {
	defer h.wg.Done()
	ticker := time.NewTicker(h.reaperInterval)
	defer ticker.Stop()
	for {
		select {
		case <-h.done:
			return
		case <-ticker.C:
			h.reapExpired(time.Now())
		}
	}
}

// reapExpired scans all shards for expired entries; each shard locked ≤ reaperShardBudget.
func (h *HotStore) reapExpired(now time.Time) {
	h.bans.pruneExpired(now)
	for i := range h.shards {
		h.reapShard(i, now)
	}
}

// ReapForTest drives one reaper pass synchronously for wiring tests (#936); prod uses the ticker.
func (h *HotStore) ReapForTest(now time.Time) { h.reapExpired(now) }

func (h *HotStore) reapShard(idx int, now time.Time) {
	s := &h.shards[idx]
	var logs []evictionLog
	var slabFrees [][]byte
	s.mu.Lock()

	deadline := time.Now().Add(reaperShardBudget)
	for key, e := range s.entries {
		if time.Now().After(deadline) {
			break
		}
		expiry := e.obj.StoredAt.Add(e.obj.TTL + e.obj.StaleWhileRevalidate + e.obj.StaleIfError)
		if now.After(expiry) {
			// Grace-gated reaping (ADR-0051): a stayin_alive object is held while its origin pool
			// cannot refill a miss. Nil mayReap keeps the historical reap (a bare HotStore never pins
			// memory); capacity eviction is NOT gated — bounded resources always win.
			if e.obj.KeepGrace && h.mayReap != nil && !h.mayReap(e.obj) {
				s.graceHolds.Add(1)
				continue
			}
			recordEviction(&logs, key, e, "expired")
			h.notifyEvict(key, e, &slabFrees, evictReasonReaper)
			s.bytes -= objSize(e.obj)
			s.evict.Remove(e.entry)
			delete(s.entries, key)
			s.evictions.Add(1)
			e.obj = nil
			e.entry = nil
			e.hasBackup = false
			e.windowHits.Store(0)
			hotEntryPool.Put(e)
		}
	}
	s.mu.Unlock()
	h.flushEvictionLogs(logs)
	h.flushSlabFrees(slabFrees)
}

// sweeper drains overshoot evictions signalled by Put; terminates on Close().
func (h *HotStore) sweeper() {
	defer h.wg.Done()
	perShardMax := h.maxBytes / int64(len(h.shards))
	for {
		select {
		case <-h.done:
			return
		case idx := <-h.evictSignal:
			s := &h.shards[idx]
			var logs []evictionLog
			var slabFrees [][]byte
			s.mu.Lock()
			for s.bytes > perShardMax && s.evict.Len() > 0 {
				evKey, ok := s.evictPreferBacked()
				if !ok {
					break
				}
				if old, exists := s.entries[evKey]; exists {
					recordEviction(&logs, evKey, old, "sweeper_overshoot")
					h.notifyEvict(evKey, old, &slabFrees, evictReasonSIEVE)
					s.bytes -= objSize(old.obj)
					delete(s.entries, evKey)
					s.evictions.Add(1)
					old.obj = nil
					old.entry = nil
					old.hasBackup = false
					old.windowHits.Store(0)
					hotEntryPool.Put(old)
				}
			}
			s.mu.Unlock()
			h.flushEvictionLogs(logs)
			h.flushSlabFrees(slabFrees)
		}
	}
}

// Has reports whether key is present in the hot tier; no counters, SIEVE visit, or windowHits.
func (h *HotStore) Has(key api.Key) bool {
	s := h.shard(key)
	s.mu.RLock()
	_, ok := s.entries[key]
	s.mu.RUnlock()
	return ok
}

// Delete removes a key from the hot tier.
func (h *HotStore) Delete(_ context.Context, key api.Key) error {
	s := h.shard(key)
	var slabFrees [][]byte
	s.mu.Lock()
	if e, ok := s.entries[key]; ok {
		s.bytes -= objSize(e.obj)
		s.evict.Remove(e.entry)
		h.notifyEvict(key, e, &slabFrees, evictReasonDelete)
		delete(s.entries, key)
		e.obj = nil
		e.entry = nil
		e.hasBackup = false
		e.windowHits.Store(0)
		hotEntryPool.Put(e)
	}
	s.mu.Unlock()
	h.flushSlabFrees(slabFrees)
	return nil
}

// Ban eagerly scans the hot tier deleting matching entries, then registers the predicate in the
// lazy list so post-scan fills are caught on lookup (RFC 9111 §4.4, applied lazily). Scans
// coalesce within banScanCoalesceWindow; pure surrogate bans never scan (O(1) lazy enforcement).
func (h *HotStore) Ban(_ context.Context, expr api.BanExpr) (int, error) {
	pred, err := compileBanPredicate(expr)
	if err != nil {
		return 0, err
	}

	// Register FIRST so objects filled during and after the eager scan are also checked on next
	// lookup (RFC 9111 §4.4 invalidation, applied lazily).
	now := h.registerBan(expr, pred)

	// Pure surrogate-key bans never scan: the lock-free set enforces them in O(1) on every lookup
	// (evictBanned reclaims then, the reaper collects the rest), and the scan's shard write locks
	// stall the hit path during storms (~2.7 ms per scan over ~500K entries).
	if isSurrogateOnlyBan(expr) {
		return 0, nil
	}

	// Coalesce: at most one full-store walk per window; zero lastBanScan means no scan has run yet.
	nowNano := now.UnixNano()
	last := h.lastBanScan.Load()
	if last != 0 && nowNano-last < int64(banScanCoalesceWindow) {
		return 0, nil
	}

	var total atomic.Int64
	var g errgroup.Group
	g.SetLimit(min(len(h.shards), runtime.NumCPU()))
	for i := range h.shards {
		g.Go(func() error {
			n, err := h.banShard(i, pred)
			if err != nil {
				return err
			}
			total.Add(int64(n))
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return 0, err
	}
	// Anchor the window at scan completion, not registration — a slow scan must not eat the
	// window and re-amplify the storm it exists to prevent.
	h.lastBanScan.Store(time.Now().UnixNano())
	return int(total.Load()), nil
}

// isSurrogateOnlyBan reports whether expr is a pure surrogate ban (no host/path patterns) that
// the O(1) surrogate set enforces; multi-condition bans are not surrogate-only.
func isSurrogateOnlyBan(expr api.BanExpr) bool {
	return expr.SurrogateKey != "" && expr.HostRegex == "" && expr.PathRegex == ""
}

// registerBan registers (or refreshes) the predicate; returns the registration time.
func (h *HotStore) registerBan(expr api.BanExpr, pred banPredicate) time.Time {
	createdAt := expr.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	now := time.Now()
	h.bans.register(expr, pred, createdAt)
	return now
}

// banShard evicts all matching entries in one shard — one shard per worker, so no cross-shard
// lock ordering. The error return is plumbed through errgroup for future fallible ops.
func (h *HotStore) banShard(idx int, pred banPredicate) (int, error) { //nolint:unparam // error return reserved for future fallible ops
	s := &h.shards[idx]
	n := 0
	var slabFrees [][]byte
	s.mu.Lock()
	for key, e := range s.entries {
		if pred(e.obj) {
			h.notifyEvict(key, e, &slabFrees, evictReasonBan)
			s.bytes -= objSize(e.obj)
			s.evict.Remove(e.entry)
			delete(s.entries, key)
			s.evictions.Add(1)
			n++
			e.obj = nil
			e.entry = nil
			e.hasBackup = false
			e.windowHits.Store(0)
			hotEntryPool.Put(e)
		}
	}
	s.mu.Unlock()
	h.flushSlabFrees(slabFrees)
	return n, nil
}

// banPredicate reports whether an Object should be evicted by a ban expression.
type banPredicate func(*api.Object) bool

// compileBanPredicate pre-compiles the regexps and returns the closure. Literal fast-path: patterns
// with no metachars match by == instead of regexp — most bans are literals; the predicate
// runs per entry in scans and per hit in matchesActiveBan.
func compileBanPredicate(expr api.BanExpr) (banPredicate, error) {
	hostRE, hostLit, err := compileBanPattern(expr.HostRegex)
	if err != nil {
		return nil, fmt.Errorf("ban: invalid host_regex: %w", err)
	}
	pathRE, pathLit, err := compileBanPattern(expr.PathRegex)
	if err != nil {
		return nil, fmt.Errorf("ban: invalid path_regex: %w", err)
	}
	return func(obj *api.Object) bool {
		// Stored after the ban was issued: skip — one comparison exempts most post-ban traffic.
		if !expr.CreatedAt.IsZero() && obj.StoredAt.After(expr.CreatedAt) {
			return false
		}
		if hostRE != nil && !hostRE.MatchString(obj.Header.Get(header.XBouineHost)) {
			return false
		}
		if hostLit != "" && obj.Header.Get(header.XBouineHost) != hostLit {
			return false
		}
		if pathRE != nil && !pathRE.MatchString(obj.Header.Get(header.XBouinePath)) {
			return false
		}
		if pathLit != "" && obj.Header.Get(header.XBouinePath) != pathLit {
			return false
		}
		if expr.SurrogateKey != "" && !hasSurrogateKey(obj.SurrogateKeys, expr.SurrogateKey) {
			return false
		}
		return true
	}, nil
}

// hasSurrogateKey reports membership; surrogate lists are tiny (0-3), so a scan beats a map.
func hasSurrogateKey(keys []string, key string) bool {
	return slices.Contains(keys, key)
}

// compileBanPattern compiles one pattern: metachar-free → literal for == (re nil, lit non-empty);
// else the regexp; empty matches everything (both zero).
func compileBanPattern(pattern string) (re *regexp.Regexp, lit string, err error) {
	if pattern == "" {
		return nil, "", nil
	}
	if isBanLiteral(pattern) {
		return nil, pattern, nil
	}
	r, err := regexp.Compile(pattern)
	if err != nil {
		return nil, "", err
	}
	return r, "", nil
}

// isBanLiteral reports whether pattern is metacharacter-free (plain equality suffices).
func isBanLiteral(pattern string) bool {
	return !strings.ContainsAny(pattern, `\.+*?()|[]{}^$`)
}

// MatchesActiveBan is exported for TieredStore to check warm hits against the hot ban list.
func (h *HotStore) MatchesActiveBan(obj *api.Object) bool {
	return h.matchesActiveBan(obj)
}

// MatchingBans returns the active lazy bans obj is subject to, oldest-first (issue #814),
// read-only — the same list the hit path enforces. Unstable.
func (h *HotStore) MatchingBans(obj *api.Object) []BanDescriptor {
	return h.bans.descriptors(obj, time.Now())
}

// matchesActiveBan consults the snapshot + surrogate set; pruning happens in Ban and the reaper.
func (h *HotStore) matchesActiveBan(obj *api.Object) bool {
	return h.bans.matches(obj)
}

// Stats returns an atomic snapshot.
func (h *HotStore) Stats() api.Stats {
	var hotEntries, hotBytes int64
	var hits, misses, evictions, graceHolds, graceSkips int64
	for i := range h.shards {
		s := &h.shards[i]
		s.mu.RLock()
		hotEntries += int64(len(s.entries))
		hotBytes += s.bytes
		s.mu.RUnlock()
		// Atomic loads — no lock needed for the counters.
		hits += s.hits.Load()
		misses += s.misses.Load()
		evictions += s.evictions.Load()
		graceHolds += s.graceHolds.Load()
		graceSkips += s.graceSkips.Load()
	}
	return api.Stats{
		HotEntries:       hotEntries,
		HotBytes:         hotBytes,
		Hits:             hits,
		Misses:           misses,
		Evictions:        evictions,
		ReaperGraceHolds: graceHolds,
		GraceEvictSkips:  graceSkips,
	}
}

// WindowHits returns key's per-window hit count (0 when not in hot); feeds the refresh gate.
func (h *HotStore) WindowHits(key api.Key) int64 {
	s := h.shard(key)
	s.mu.RLock()
	e := s.entries[key]
	var n int64
	if e != nil {
		n = e.windowHits.Load()
	}
	s.mu.RUnlock()
	return n
}

// Close stops the background sweeper and waits for it to exit.
func (h *HotStore) Close(_ context.Context) error {
	close(h.done)
	h.wg.Wait()
	if h.slab != nil {
		_ = h.slab.Close()
	}
	return nil
}

// OverBudget reports whether the hot tier exceeds its budget; skips warm→hot promotion (#175).
func (h *HotStore) OverBudget() bool {
	return h.Stats().HotBytes > h.maxBytes
}

// SetBanTTL replaces the lazy-ban TTL at runtime (hot-config surface); zero restores the default.
func (h *HotStore) SetBanTTL(d time.Duration) {
	h.bans.setTTL(d)
}

// BanTTL reports the configured lazy-ban TTL; zero means the built-in default.
func (h *HotStore) BanTTL() time.Duration {
	return h.bans.currentTTL()
}

// SetBacked marks key as having a slower-tier backup (no-op when absent); backed evicts first.
func (h *HotStore) SetBacked(key api.Key) {
	s := h.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[key]; ok && !e.hasBackup {
		e.hasBackup = true
		s.backedCount++
	}
}

// ClearBacked unmarks the backup when the slower tier evicts the key (no longer cheap to evict).
func (h *HotStore) ClearBacked(key api.Key) {
	s := h.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.entries[key]; ok && e.hasBackup {
		e.hasBackup = false
		s.backedCount--
	}
}

// maxEvictSkips caps SIEVE evictions attempted while hunting for a backed entry.
const maxEvictSkips = 4

// maxSweepProbes caps SIEVE entries scanned per Evict — all-visited shards would make the sweep
// O(N); ~128 chases (~50µs) instead of 2N (~2ms at 1M entries). ADR 0026.
const maxSweepProbes = 128

// evictPreferBacked selects a victim, preferring backed entries (recoverable from disk); up to
// maxEvictSkips tries, re-inserting hot-only victims, then standard eviction. With no backed
// (hot-only, #947): prefers non-graced victims — bounded, so a fully-graced shard evicts.
func (s *shard) evictPreferBacked() (key api.Key, ok bool) {
	if s.backedCount == 0 {
		return s.evictPreferNonGraced()
	}
	for range maxEvictSkips {
		k, ok := s.evict.EvictBounded(maxSweepProbes)
		if !ok {
			return k, false
		}
		if he, exists := s.entries[k]; exists {
			if he.hasBackup {
				s.backedCount--
				return k, true
			}
			s.reinsertVictim(he)
		}
	}
	// Fall back to standard eviction after skips exhausted.
	return s.evict.EvictBounded(maxSweepProbes)
}

// evictPreferNonGraced is the no-backup fast path (hot-only shards, #947): skip KeepGrace victims
// up to maxEvictSkips, then plain SIEVE — a fully-graced shard still evicts.
func (s *shard) evictPreferNonGraced() (key api.Key, ok bool) {
	for range maxEvictSkips {
		k, ok := s.evict.EvictBounded(maxSweepProbes)
		if !ok {
			return k, false
		}
		he, exists := s.entries[k]
		if !exists {
			continue
		}
		if he.obj != nil && he.obj.KeepGrace {
			s.graceSkips.Add(1)
			s.reinsertVictim(he)
			continue
		}
		return k, true
	}
	// All probed victims were graced: fall back to standard eviction.
	return s.evict.EvictBounded(maxSweepProbes)
}

// reinsertVictim puts a probed entry back at the head with visited=true (full second chance).
// EvictBounded already unlinked it, so re-insert must go through Access — Defer assumes a linked
// entry and corrupts head/tail on an unlinked one.
func (s *shard) reinsertVictim(he *hotEntry) {
	he.entry, _ = s.evict.Access(he.obj.Key, func(api.Key) *evictor.Entry[api.Key] { return nil })
	he.entry.MarkVisited()
}

// Keys returns all hot-tier keys, unsorted; callers needing determinism must sort.
func (h *HotStore) Keys() []api.Key {
	var totalEntries int
	for i := range h.shards {
		s := &h.shards[i]
		s.mu.RLock()
		totalEntries += len(s.entries)
		s.mu.RUnlock()
	}
	keys := make([]api.Key, 0, totalEntries)
	for i := range h.shards {
		s := &h.shards[i]
		s.mu.RLock()
		for k := range s.entries {
			keys = append(keys, k)
		}
		s.mu.RUnlock()
	}
	return keys
}

// maxSurrogateIndexEntries caps the surrogate reverse index; over-cap tags are dropped and served
// by scan (admin-only cost, a few MB worst case).
const maxSurrogateIndexEntries = 64 << 10

// surrogateIndex maps surrogate keys to carrying cache keys, maintained on Put/Delete/evict and
// consulted only by admin KeysBySurrogate; over-cap tags tombstone to scan until drained.
type surrogateIndex struct {
	keys map[string]map[api.Key]struct{}
	// tombstoned holds over-cap tags served by scan until they drain below the cap.
	tombstoned map[string]struct{}
	mu         sync.RWMutex
}

func newSurrogateIndex() *surrogateIndex {
	return &surrogateIndex{
		keys:       make(map[string]map[api.Key]struct{}),
		tombstoned: make(map[string]struct{}),
	}
}

func (si *surrogateIndex) add(obj *api.Object, key api.Key) {
	if obj == nil || len(obj.SurrogateKeys) == 0 {
		return
	}
	si.mu.Lock()
	defer si.mu.Unlock()
	for _, sk := range obj.SurrogateKeys {
		set, ok := si.keys[sk]
		if !ok {
			set = make(map[api.Key]struct{})
			si.keys[sk] = set
		}
		if len(set) >= maxSurrogateIndexEntries {
			// Over cap: tombstone so lookup returns nil and callers scan — a capped partial
			// set would be wrongly authoritative.
			delete(si.keys, sk)
			si.tombstoned[sk] = struct{}{}
			continue
		}
		set[key] = struct{}{}
	}
}

func (si *surrogateIndex) remove(key api.Key, obj *api.Object) {
	if obj == nil || len(obj.SurrogateKeys) == 0 {
		return
	}
	si.mu.Lock()
	defer si.mu.Unlock()
	for _, sk := range obj.SurrogateKeys {
		set, ok := si.keys[sk]
		if !ok {
			continue
		}
		delete(set, key)
		if len(set) == 0 {
			delete(si.keys, sk)
			// A tombstoned tag whose set drained goes back to untracked (nil → scan).
			delete(si.tombstoned, sk)
		}
	}
}

// lookup returns up to maxKeys keys for sk, nil when untracked (callers scan); full = maybe more.
func (si *surrogateIndex) lookup(sk string, maxKeys int) []api.Key {
	si.mu.RLock()
	defer si.mu.RUnlock()
	set, ok := si.keys[sk]
	_, dead := si.tombstoned[sk]
	if !ok || dead {
		return nil
	}
	// Copy under the read lock: remove mutates the set under the write lock.
	out := make([]api.Key, 0, min(len(set), maxKeys))
	for k := range set {
		if len(out) >= maxKeys {
			break
		}
		out = append(out, k)
	}
	return out
}

// KeysBySurrogate returns up to maxKeys hot-tier keys carrying the tag: admin-only, side-effect-
// free, ctx-cancellable in the fallback scan. Indexed tags read O(matches); untracked ones scan
// shard-parallel. Full (== maxKeys) means "possibly more"; SurrogateKeys are immutable post-Put.
func (h *HotStore) KeysBySurrogate(ctx context.Context, surrogateKey string, maxKeys int) []api.Key {
	if maxKeys <= 0 {
		return nil
	}
	if h.surrIdx != nil {
		if keys := h.surrIdx.lookup(surrogateKey, maxKeys); keys != nil {
			return keys
		}
	}
	var mu sync.Mutex
	var out []api.Key
	// total is atomic: the per-shard loop reads it under only the shard read lock, where reading
	// len(out) would race the append under mu (-race).
	var total atomic.Int64
	var g errgroup.Group
	g.SetLimit(min(len(h.shards), runtime.NumCPU()))
	for i := range h.shards {
		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			var local []api.Key
			s := &h.shards[i]
			s.mu.RLock()
			for k, e := range s.entries {
				if int(total.Load())+len(local) >= maxKeys {
					break
				}
				if e.obj != nil && slices.Contains(e.obj.SurrogateKeys, surrogateKey) {
					local = append(local, k)
				}
			}
			s.mu.RUnlock()
			if len(local) > 0 {
				mu.Lock()
				out = append(out, local...)
				mu.Unlock()
				total.Add(int64(len(local)))
			}
			return nil
		})
	}
	_ = g.Wait()
	if len(out) > maxKeys {
		out = out[:maxKeys]
	}
	return out
}

// HotOnlyKeys returns up to limit unbacked hot-tier keys from offset % total, plus the total so
// callers advance without a second scan. O(N) scan off the hot path; unsorted.
func (h *HotStore) HotOnlyKeys(offset, limit int) ([]api.Key, int) {
	if limit <= 0 {
		return nil, 0
	}

	// First pass: count total hot-only entries across shards.
	var total int
	for i := range h.shards {
		s := &h.shards[i]
		s.mu.RLock()
		for _, e := range s.entries {
			if !e.hasBackup {
				total++
			}
		}
		s.mu.RUnlock()
	}
	if total == 0 {
		return nil, 0
	}

	// Normalize offset.
	offset %= total
	if offset < 0 {
		offset += total
	}

	// Second pass: collect up to limit keys, starting at offset.
	keys := make([]api.Key, 0, min(limit, total))
	skipped := 0
	needed := limit
	for i := range h.shards {
		if needed <= 0 {
			break
		}
		s := &h.shards[i]
		s.mu.RLock()
		for k, e := range s.entries {
			if e.hasBackup {
				continue
			}
			if skipped < offset {
				skipped++
				continue
			}
			keys = append(keys, k)
			needed--
			if needed <= 0 {
				break
			}
		}
		s.mu.RUnlock()
	}

	return keys, total
}

const (
	objectStructSize    int64 = 352 // unsafe.Sizeof(api.Object{}): 352 since PairedKey (ADR-0068); update when fields change.
	hotEntrySize        int64 = 32
	sieveEntrySize      int64 = 40 // unsafe.Sizeof(evictor.Entry[api.Key]{}): 16B key + 4B bool + 4B pad + 8B prev + 8B next
	mapPerEntryOverhead int64 = 32 // ~32 B/entry: 8-slot bucket 208 B at load 6.5, 16B keys; hmap header negligible at 1M+.
	// Map has two slice headers: entries ([]headerEntry) and values ([]string).
	headerEntriesSlice int64 = 24 // []headerEntry slice header
	headerValuesSlice  int64 = 24 // []string slice header
	headerEntrySize    int64 = 24 // headerEntry struct (key string header 16B + off int 8B)
	headerValueHeader  int64 = 16 // string header in values slice (ptr + len)
)

// ObjectCharge returns the bytes the hot store charges for obj: its
// body, its headers and the bookkeeping of one entry. The store enforces
// its byte budget and its shard budgets with this measure.
func ObjectCharge(obj *api.Object) int64 {
	return objSize(obj)
}

func objSize(obj *api.Object) int64 {
	size := int64(len(obj.Body)) +
		objectStructSize + hotEntrySize + sieveEntrySize + mapPerEntryOverhead

	// Map: two slice headers + per-entry overhead (headerEntry 24B + value header 16B) + value
	// bytes. Footprint counts orphaned Del slots.
	entries, valueSlots, valueBytes := obj.Header.Footprint()
	size += headerEntriesSlice + headerValuesSlice +
		headerEntrySize*int64(entries) +
		headerValueHeader*int64(valueSlots) +
		int64(valueBytes)

	size += int64(len(obj.VaryKey))
	size += int64(len(obj.ETag))
	size += int64(len(obj.CacheControl))
	size += int64(len(obj.VaryValue))
	for _, sk := range obj.SurrogateKeys {
		size += int64(len(sk))
	}

	return size
}

func nextPow2(v int) int {
	v--
	v |= v >> 1
	v |= v >> 2
	v |= v >> 4
	v |= v >> 8
	v |= v >> 16
	v++
	if v < 1 {
		return 1
	}
	return v
}

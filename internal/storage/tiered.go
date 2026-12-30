package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/storage/wal"
	"github.com/bouine-cache/bouine/internal/storage/warm"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// walStore is the subset of *wal.Log TieredStore calls, declared at the consumer per the layer
// rule in AGENTS.md §3.1; *wal.Log satisfies it.
type walStore interface {
	Enqueue(entry wal.Entry) error
	EnqueueBatch(entries []wal.Entry)
	Sync() error
	Truncate() error
	LastSyncTime() time.Time
	DroppedEntries() int64
	QueueDepth() int
	SetMetrics(m *wal.Metrics)
	Close() error
}

// TieredStore wraps a hot tier (RAM) and an optional warm tier (disk) into one Store; the WAL
// rebuilds the index after a crash. warm == nil is ephemeral. Stable.
type TieredStore struct {
	wal    walStore
	logger observability.Logger
	// tombstoneQueue receives backed keys evicted from hot; drained to warm + WAL. Buffered,
	// non-blocking — overflow drops the tombstone.
	tombstoneQueue chan api.Key
	warm           *warm.Store
	// warmUnprotectQueue receives keys SIEVE-evicted from hot (Fix A, #484), drained outside the
	// hot shard lock (avoids a hot.mu → warm.idxMu cycle, ADR-0032). Overflow falls back to
	// tombstoneQueue — reclaim beats stranding a protected copy; dropped_warm_unprotects counts these.
	warmUnprotectQueue chan api.Key
	hot                *HotStore
	// warmEvictQueue receives warm-tier evictions; drained to WAL delete entries so they survive
	// restart. hasBackup is cleared inline (no I/O). Overflow drops the WAL entry — the tombstone
	// is already on disk; the WAL is a fast-replay optimization.
	warmEvictQueue chan api.Key
	// done is closed by Close to stop the background goroutines.
	done chan struct{}
	// warmMetrics receives warm Prometheus collectors; nil when not registered.
	warmMetrics *warm.Metrics
	// walMetrics receives WAL Prometheus collectors; nil when not registered (tests).
	walMetrics *wal.Metrics
	// walPath is the WAL file path, stored for WAL rewrite after compaction.
	walPath string
	// drainWg tracks the tombstone drain goroutine for join-on-close.
	drainWg sync.WaitGroup
	// compactWg tracks the compaction goroutine for join-on-close.
	compactWg sync.WaitGroup
	// checkpointWg tracks the checkpoint goroutine for join-on-close.
	checkpointWg sync.WaitGroup
	// syncWg tracks the warm sync goroutine for join-on-close.
	syncWg sync.WaitGroup
	// droppedWarmUnprotects counts warm-unprotect entries dropped.
	droppedWarmUnprotects atomic.Int64
	// checkpointWALThreshold force-checkpoints above this WAL entry count; default 100K.
	checkpointWALThreshold int64
	// droppedTombstones counts tombstones dropped (queue full).
	droppedTombstones atomic.Int64
	// walSyncInterval is the async WAL fsync batch interval; <= 0 = synchronous (ADR-0024).
	walSyncInterval time.Duration
	// warmSyncCycleCount: every 10th cycle runs the fallback reconciliation scan.
	warmSyncCycleCount int
	// warmSyncOffset rotates through the hot key set across cycles.
	warmSyncOffset int
	// warmSyncBatchSize caps entries written per sync cycle.
	warmSyncBatchSize int
	// CompactStartupDelay delays the first compaction after startup.
	compactStartupDelay time.Duration
	// checkpointInterval: snapshot + WAL truncate cadence; default 5m, 0 disables.
	checkpointInterval time.Duration
	// droppedWarmEvicts counts warm-eviction WAL entries dropped.
	droppedWarmEvicts atomic.Int64
	// tombstoneDrainInterval is the drain goroutine's flush cadence; <= 0 disables it (draining
	// then happens only on the warm sync cycle).
	tombstoneDrainInterval time.Duration
	// walEntryCount tracks entries since the last checkpoint (threshold trigger).
	walEntryCount atomic.Int64
	// warmSyncInterval controls how often hot→warm background sync runs.
	warmSyncInterval time.Duration
	// bodyThreshold: objects with Body <= this stay hot-only.
	bodyThreshold int64
	// compactInterval is the configured compaction check interval.
	compactInterval time.Duration
	// compactCheckInterval is the fast per-segment/disk-budget check tick; default 30s, -1 disables.
	compactCheckInterval time.Duration
	walMu                sync.Mutex // guards wal field access during rewriteWAL vs concurrent Enqueue/EnqueueBatch
	// checkpointing is true during the WAL truncate window; WAL enqueues spin (see checkpoint).
	checkpointing atomic.Bool
}

// TieredConfig configures a TieredStore.
type TieredConfig struct {
	Logger observability.Logger
	Warm   *warm.Config // nil = no warm tier (ephemeral mode)
	// WarmMetrics holds warm Prometheus collectors (warm counters increment inline when set);
	// the caller polls Stats() and calls SetDiskBytes for the disk_bytes gauge.
	WarmMetrics *warm.Metrics
	// WALMetrics holds WAL Prometheus collectors (write duration, queue depth, count inline).
	WALMetrics *wal.Metrics
	WALDir     string // empty = no WAL
	Hot        HotConfig
	// WarmSyncBatchSize caps entries written to warm per sync cycle; default 5000.
	WarmSyncBatchSize int
	// WarmSyncInterval controls hot→warm background sync; 0 = default, -1 disables (set it
	// explicitly — e.g. 60s — if small objects must survive restarts).
	WarmSyncInterval time.Duration
	// BodyThreshold is the hot/warm admission boundary: bodies above it are also written to warm
	// so RAM eviction loses no data. Default 64 KiB.
	BodyThreshold int64
	// WALSyncInterval: async WAL fsync batch interval; default 100ms, -1 = sync mode (ADR-0024).
	WALSyncInterval time.Duration
	// CompactStartupDelay delays the first compaction — compaction competes with replay/join for
	// I/O at startup and can trip probes (CrashLoopBackOff). Default 5 minutes.
	CompactStartupDelay time.Duration
	// CheckpointInterval: snapshot + truncate cadence; default 5m, 0 disables periodic.
	CheckpointInterval time.Duration
	// CheckpointWALThreshold force-checkpoints above this entry count; default 100000.
	CheckpointWALThreshold int64
	// CompactInterval: compaction check cadence; default 30m, -1 disables periodic.
	CompactInterval time.Duration
	// CompactCheckInterval: fast tick for per-segment compaction and disk over-budget
	// detection; default 30s, -1 disables. Tests set it to milliseconds so the tick
	// path is covered without waiting out the production 30s.
	CompactCheckInterval time.Duration
	// TombstoneQueueSize buffers the tombstone and warm-evict channels; default 65536.
	TombstoneQueueSize int
	// TombstoneDrainInterval: drain goroutine cadence; default 1s, -1 disables (sync-cycle drain).
	TombstoneDrainInterval time.Duration
}

// NewTieredStore creates a tiered store; a non-empty WALDir replays the WAL on open.
//
//nolint:gocyclo,funlen // store initialization is inherently branchy and sequential
func NewTieredStore(cfg TieredConfig) (*TieredStore, error) {
	cfg.Logger = observability.ResolveLogger(cfg.Logger)
	if cfg.BodyThreshold <= 0 {
		cfg.BodyThreshold = 64 << 10
	}
	if cfg.WarmSyncBatchSize <= 0 {
		cfg.WarmSyncBatchSize = 5000
	}
	// 0 defaults to 60s (a zero-value Duration can't distinguish unset from explicit zero);
	// -1 explicitly disables.
	if cfg.WarmSyncInterval == 0 {
		cfg.WarmSyncInterval = 60 * time.Second
	}
	warmSyncInterval := cfg.WarmSyncInterval
	if warmSyncInterval < 0 {
		warmSyncInterval = 0 // -1 means disabled
	}

	walSyncInterval := cfg.WALSyncInterval
	if walSyncInterval == 0 {
		walSyncInterval = wal.DefaultSyncInterval
	}

	checkpointInterval := cfg.CheckpointInterval
	if checkpointInterval == 0 {
		checkpointInterval = 5 * time.Minute
	}
	checkpointWALThreshold := cfg.CheckpointWALThreshold
	if checkpointWALThreshold == 0 {
		checkpointWALThreshold = 100_000
	}

	tombstoneQueueSize := cfg.TombstoneQueueSize
	if tombstoneQueueSize <= 0 {
		tombstoneQueueSize = 65536
	}
	// tombstoneDrainInterval: 0 defaults to 1s; -1 disables the dedicated drain goroutine.
	tombstoneDrainInterval := cfg.TombstoneDrainInterval
	if tombstoneDrainInterval == 0 {
		tombstoneDrainInterval = 1 * time.Second
	}

	ts := &TieredStore{
		bodyThreshold:          cfg.BodyThreshold,
		warmSyncInterval:       warmSyncInterval,
		warmSyncBatchSize:      cfg.WarmSyncBatchSize,
		tombstoneQueue:         make(chan api.Key, tombstoneQueueSize),
		warmEvictQueue:         make(chan api.Key, tombstoneQueueSize),
		warmUnprotectQueue:     make(chan api.Key, tombstoneQueueSize),
		done:                   make(chan struct{}),
		logger:                 cfg.Logger,
		walSyncInterval:        walSyncInterval,
		walMetrics:             cfg.WALMetrics,
		compactStartupDelay:    cfg.CompactStartupDelay,
		compactInterval:        cfg.CompactInterval,
		compactCheckInterval:   cfg.CompactCheckInterval,
		checkpointInterval:     checkpointInterval,
		checkpointWALThreshold: checkpointWALThreshold,
		tombstoneDrainInterval: tombstoneDrainInterval,
	}

	// Wire eviction callbacks: SIEVE evictions call OnEvictDemoted (Unprotect the warm copy);
	// non-SIEVE removals (reaper, ban, Delete, overwrite) call OnEvict (tombstone) — those paths
	// must delete the warm copy for freshness/ban correctness (#484).
	cfg.Hot.OnEvict = func(key api.Key) {
		select {
		case ts.tombstoneQueue <- key:
		default:
			ts.droppedTombstones.Add(1)
		}
	}
	cfg.Hot.OnEvictDemoted = func(key api.Key) {
		select {
		case ts.warmUnprotectQueue <- key:
		default:
			// Queue overflow: fall back to tombstone so the warm entry is reclaimed (Delete clears
			// protected) rather than stranded — the 32× loop symptom; losing the copy is the lesser evil.
			select {
			case ts.tombstoneQueue <- key:
			default:
				ts.droppedTombstones.Add(1)
			}
			ts.droppedWarmUnprotects.Add(1)
		}
	}
	ts.hot = NewHotStore(cfg.Hot)

	if cfg.Warm != nil {
		if err := ts.initWarm(cfg.Warm, cfg.WarmMetrics); err != nil {
			return nil, err
		}
	}

	// Background compaction: check every 30 minutes, compact on significant dead-byte waste.
	if ts.warm != nil {
		ts.compactWg.Add(1)
		go ts.compactLoop()
	}

	if cfg.WALDir != "" {
		if err := ts.initWAL(cfg.WALDir); err != nil {
			return nil, err
		}
	}

	if ts.warm != nil && warmSyncInterval > 0 {
		ts.syncWg.Add(1)
		go ts.warmSyncLoop()
	}

	// Dedicated drain decouples tombstone draining from the sync cycle, preventing queue
	// overflow under sustained eviction pressure (#221).
	if ts.warm != nil && tombstoneDrainInterval > 0 {
		ts.drainWg.Add(1)
		go ts.tombstoneDrainLoop()
	}

	if ts.warm != nil && ts.wal != nil && ts.checkpointInterval > 0 {
		ts.checkpointWg.Add(1)
		go ts.checkpointLoop()
	}

	return ts, nil
}

// initWarm opens the warm store, injects metrics, and wires the eviction callback.
func (t *TieredStore) initWarm(cfg *warm.Config, metrics *warm.Metrics) error {
	warmCfg := *cfg
	if metrics != nil {
		warmCfg.Metrics = metrics
	}
	w, err := warm.NewStore(warmCfg)
	if err != nil {
		return err
	}
	// Clear the backup flag inline (no I/O); enqueue a WAL delete for async persistence. Crash
	// recovery relies on rebuildIndexFromScan honoring tombstones — the WAL delete is fast-replay only.
	w.OnEvict = func(key api.Key) {
		t.hot.ClearBacked(key)
		select {
		case t.warmEvictQueue <- key:
		default:
			t.droppedWarmEvicts.Add(1)
		}
	}
	t.warm = w
	t.warmMetrics = metrics
	return nil
}

// initWAL opens the WAL, replays it onto a loaded index snapshot (delta), and falls back to a
// segment scan when the index is empty. v2 entries (with size) skip RecomputeStats — no
// multi-second startup scan with millions of keys; v1-only WALs recompute as before.
//
//nolint:gocyclo,funlen // WAL replay has many independent error/condition branches
func (t *TieredStore) initWAL(walDir string) error {
	t.walPath = walDir
	l, err := wal.OpenAsync(walDir, t.walSyncInterval)
	if err != nil {
		return err
	}
	l.SetMetrics(t.walMetrics)
	t.wal = l
	if t.warm == nil {
		return nil
	}

	// Try the snapshot first: the WAL replays as a delta on top. Missing on a fresh start is
	// expected (info); a corrupt snapshot is a warning.
	snapshotLoaded := false
	if snapPath := t.warm.SnapshotPath(); snapPath != "" {
		if err := t.warm.LoadSnapshot(snapPath); err != nil {
			if os.IsNotExist(err) {
				t.logger.Info("no index snapshot found; falling back to WAL replay")
			} else {
				t.logger.Warn("index snapshot load failed; falling back to WAL replay",
					"error", err)
			}
		} else {
			snapshotLoaded = true
			t.logger.Info("index snapshot loaded",
				"entries", t.warm.IndexLen())
		}
	}

	allHaveSize := true
	walBegin := time.Now()
	var walEntries int
	rErr := wal.Replay(walDir, func(e wal.Entry) error {
		walEntries++
		switch {
		case e.IsPut():
			if e.HasSize() {
				t.warm.SetIndexWithSize(e.Key, int(e.SegID), e.Offset, e.Size)
			} else {
				t.warm.SetIndex(e.Key, int(e.SegID), e.Offset)
				allHaveSize = false
			}
		case e.IsDelete():
			t.warm.DelIndex(e.Key)
		}
		return nil
	})
	walDur := time.Since(walBegin)
	walVersion := "v2"
	if !allHaveSize {
		walVersion = "v1"
	}
	if rErr != nil {
		t.logger.Warn("wal replay failed; warm-tier index may be incomplete",
			"error", rErr, "entries", walEntries, "duration", walDur.String())
	} else {
		t.logger.Info("wal replay complete",
			"entries", walEntries, "duration", walDur.String(), "wal_version", walVersion)
	}

	if snapshotLoaded {
		// Snapshot has correct sizes; a replay failure may lose recent writes, but the base index
		// stays consistent. No RecomputeStats needed.
		if rErr != nil {
			t.logger.Warn("wal replay failed after snapshot; recent writes may be lost",
				"error", rErr)
		}
		t.walEntryCount.Store(0)
		return nil
	}

	// No snapshot — may need full scan if WAL was empty/corrupt.
	needRebuild := rErr != nil || t.warm.IndexLen() == 0
	if needRebuild {
		switch {
		case rErr != nil:
			t.logger.Warn("rebuilding index from segment scan after WAL replay error")
		case walEntries == 0:
			// Fresh start (no snapshot, no WAL entries): scan in case segments survive a checkpointed
			// run whose snapshot was lost; no segments makes the scan a no-op.
			t.logger.Info("warm index is empty; running segment scan for existing data")
		default:
			t.logger.Warn("wal replay produced empty index; rebuilding from segment scan")
		}
		if err := t.rebuildIndexFromScan(); err != nil {
			t.logger.Warn("segment scan index rebuild failed", "error", err)
		}
		// rebuildIndexFromScan populates sizes, so we can skip RecomputeStats.
		t.walEntryCount.Store(0)
		return nil
	}
	// v2 WAL (all entries sized) skips the full segment scan — the key startup optimization.
	if allHaveSize && t.warm.IndexLen() > 0 {
		t.warm.RecomputeStatsFromIndex()
		t.logger.Info("recompute stats skipped (wal v2 has size)",
			"entries", t.warm.IndexLen())
		t.walEntryCount.Store(0)
		return nil
	}
	t.logger.Info("recompute stats running (wal v1 lacks size field)",
		"entries", t.warm.IndexLen())
	recomputeBegin := time.Now()
	if err := t.warm.RecomputeStats(); err != nil {
		t.logger.Warn("warm-tier stats recompute failed; counters may be stale",
			"error", err)
	} else {
		t.logger.Info("recompute stats complete",
			"entries", t.warm.IndexLen(), "duration", time.Since(recomputeBegin).String())
	}
	t.walEntryCount.Store(0)
	return nil
}

// Get looks up hot first; on a miss the warm tier serves and the object is promoted back to hot
// for the next hit. Returns api.SourceHot or api.SourceWarm.
func (t *TieredStore) Get(ctx context.Context, key api.Key) (*api.Object, api.Source, error) {
	obj, src, err := t.hot.Get(ctx, key)
	if err != nil {
		return nil, "", err
	}
	if obj != nil {
		return obj, src, nil
	}
	return t.getWarm(ctx, key)
}

// GetWithBody is the hot tier's GetWithBody (HotStore.GetWithBody). An object served from the warm
// tier owns its heap body, so body is nil for it.
func (t *TieredStore) GetWithBody(ctx context.Context, key api.Key) (*api.Object, *[]byte, api.Source, error) {
	obj, body, src, err := t.hot.GetWithBody(ctx, key)
	if err != nil || obj != nil {
		return obj, body, src, err
	}
	obj, src, err = t.getWarm(ctx, key)
	return obj, nil, src, err
}

// getWarm serves key from the warm tier and promotes it back to hot for the next hit.
func (t *TieredStore) getWarm(ctx context.Context, key api.Key) (*api.Object, api.Source, error) {
	if t.warm == nil {
		return nil, "", nil
	}
	body, wErr := t.warm.Get(key)
	if wErr != nil {
		return nil, "", wErr
	}
	if body == nil {
		return nil, "", nil
	}
	loaded, decErr := decodeObject(body)
	if decErr != nil {
		// Unreadable blob: evict durably so the next Put rewrites it — warm has no reaper, so the
		// stale blob would poison lookups forever (#171).
		t.logger.Warn("evicting undecodable warm blob",
			"key", key, "error", decErr)
		t.evictWarm(key)
		return nil, "", nil
	}
	t.rederiveTransients(loaded)
	// Promote to hot tier (best-effort: ignore error).
	_ = t.hot.Put(ctx, key, loaded)
	// Lazy bans: Ban() only touches hot, so warm hits must check the hot ban list to avoid
	// serving objects banned after demotion.
	if t.hot.MatchesActiveBan(loaded) {
		_ = t.hot.Delete(ctx, key)
		return nil, "", nil
	}
	return loaded, api.SourceWarm, nil
}

// Put stores in hot and, for large objects, also warm (with a WAL record); see warmBack for the
// KeepGrace eager-back rule (ADR-0051).
func (t *TieredStore) Put(ctx context.Context, key api.Key, obj *api.Object) error {
	if err := t.hot.Put(ctx, key, obj); err != nil {
		return err
	}
	return t.warmBack(key, obj)
}

// PutOwned is Put for callers handing over obj.Body (ownership in HotStore.PutOwned); the warm
// encode below reads obj.Body read-only after the hot store, so aliasing is safe.
func (t *TieredStore) PutOwned(ctx context.Context, key api.Key, obj *api.Object) error {
	if err := t.hot.PutOwned(ctx, key, obj); err != nil {
		return err
	}
	return t.warmBack(key, obj)
}

// warmBack mirrors obj into warm + WAL when it qualifies. KeepGrace objects (ADR-0051) warm-back
// regardless of BodyThreshold: the warm copy turns hot SIEVE pressure into a demotion, and
// Protect shields it from warm eviction while hot holds the key.
func (t *TieredStore) warmBack(key api.Key, obj *api.Object) error {
	// ADR-0068: resolvers always warm-back — lookup() routes warm variants through the entry at
	// the primary key, so a bodyless resolver skipping warm would strand every variant after a
	// restart until re-fill. The metadata blob is a few hundred bytes.
	if t.warm != nil && (obj.BodySize > t.bodyThreshold || obj.KeepGrace || obj.IsVaryResolver()) {
		body := encodeObject(obj)
		segID, offset, err := t.warm.Put(key, body) //nolint:gosec // segID fits int32
		if err != nil {
			if errors.Is(err, warm.ErrOverBudget) {
				// Hot already holds the object; warm rejection is non-fatal (it won't survive a restart) —
				// log at Warn for operator visibility.
				t.logger.Warn("warm tier over budget, skipping warm write",
					"key", key)
				return nil
			}
			return err
		}
		// Mark backed so eviction can prefer it under memory pressure.
		t.hot.SetBacked(key)
		// Protect the warm entry from warm eviction while hot holds the key.
		t.warm.Protect(key)
		if t.wal != nil {
			if err := t.warm.SyncSegment(segID); err != nil {
				return fmt.Errorf("warm: sync before wal append: %w", err)
			}
			recSize := int64(warm.HeaderLen + len(body) + warm.FooterLen)
			t.walEnqueue(wal.PutEntryWithSize(key, int32(segID), offset, recSize)) //nolint:gosec // segID bounded
			return nil
		}
	}
	return nil
}

// Has reports whether key is present in either tier (hot shard map, then warm index).
func (t *TieredStore) Has(key api.Key) bool {
	if t.hot.Has(key) {
		return true
	}
	if t.warm == nil {
		return false
	}
	_, _, ok := t.warm.Lookup(key)
	return ok
}

// rederiveTransients backfills pre-v6 transient fields (json:"-") on a warm load: single-header
// approximations only — v6 blobs (ADR-0053) carry fill-time values that MUST NOT be overwritten.
// SerializedHead stays nil until a re-fill (H1 fast path falls back to header iteration). Get and
// Peek (#814) share this so both agree on what a loaded object says.
func (t *TieredStore) rederiveTransients(loaded *api.Object) {
	if loaded.CacheControl == "" {
		if cc := loaded.Header.Get(header.CacheControl); cc != "" {
			loaded.CacheControl = cc
		}
	}
	if loaded.OriginAge == 0 {
		if age := loaded.Header.Get(header.Age); age != "" {
			var secs int64
			for _, b := range []byte(age) {
				if b < '0' || b > '9' {
					break
				}
				secs = secs*10 + int64(b-'0')
			}
			loaded.OriginAge = time.Duration(secs) * time.Second
		}
	}
}

// MatchingBans delegates to the hot ban list — one source of truth (#814). Unstable.
func (t *TieredStore) MatchingBans(obj *api.Object) []BanDescriptor {
	return t.hot.MatchingBans(obj)
}

// Delete removes from both tiers.
func (t *TieredStore) Delete(ctx context.Context, key api.Key) error {
	if err := t.hot.Delete(ctx, key); err != nil {
		return err
	}
	return t.evictWarmErr(key)
}

// evictWarm is best-effort evictWarmErr: errors logged, not returned (Get treats it as a miss).
func (t *TieredStore) evictWarm(key api.Key) {
	if err := t.evictWarmErr(key); err != nil {
		t.logger.Warn("warm evict failed on decode error",
			"key", key, "error", err)
	}
}

// evictWarmErr removes a key from warm and appends a WAL delete (survives restart); errors are
// returned for Delete — Get uses the best-effort wrapper.
func (t *TieredStore) evictWarmErr(key api.Key) error {
	if t.warm == nil {
		return nil
	}
	segID, err := t.warm.Delete(key)
	if err != nil {
		return err
	}
	if t.wal != nil {
		if err := t.warm.SyncSegment(segID); err != nil {
			return fmt.Errorf("warm: sync before wal append: %w", err)
		}
		t.walEnqueue(wal.DeleteEntry(key))
		return nil
	}
	return nil
}

// Ban delegates to the hot tier; the lazy ban is also checked on warm hits via Get.
func (t *TieredStore) Ban(ctx context.Context, expr api.BanExpr) (int, error) {
	return t.hot.Ban(ctx, expr)
}

// SetBanTTL replaces the lazy-ban TTL at runtime (hot-config surface).
func (t *TieredStore) SetBanTTL(d time.Duration) {
	t.hot.SetBanTTL(d)
}

// BanTTL reports the configured lazy-ban TTL; zero means the built-in default.
func (t *TieredStore) BanTTL() time.Duration {
	return t.hot.BanTTL()
}

// Keys returns the union of hot and warm keys — what the node owns, not just RAM. Hot-only
// reporting fed a SIEVE backfill loop that re-overfilled the hot tier (#175).
func (t *TieredStore) Keys() []api.Key {
	hotKeys := t.hot.Keys()
	if t.warm == nil {
		return hotKeys
	}
	warmKeys := t.warm.Keys()
	// Fast path: nothing in warm (common during cold start or ephemeral).
	if len(warmKeys) == 0 {
		return hotKeys
	}
	seen := make(map[api.Key]struct{}, len(hotKeys)+len(warmKeys))
	out := make([]api.Key, 0, len(hotKeys)+len(warmKeys))
	for _, k := range hotKeys {
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}
	for _, wk := range warmKeys {
		k := wk
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}
	return out
}

// KeysBySurrogate returns up to maxKeys keys (hot + warm) carrying the tag: hot via the
// side-effect-free path, warm via Peek-decode — banned objects still count (refresh targets
// stored objects regardless of ban status). Duplicates removed; ctx aborts the warm scan.
func (t *TieredStore) KeysBySurrogate(ctx context.Context, surrogateKey string, maxKeys int) []api.Key {
	if maxKeys <= 0 {
		return nil
	}
	hotKeys := t.hot.KeysBySurrogate(ctx, surrogateKey, maxKeys)
	if t.warm == nil || len(hotKeys) >= maxKeys {
		return hotKeys
	}
	hotSet := make(map[api.Key]struct{}, len(hotKeys))
	for _, k := range hotKeys {
		hotSet[k] = struct{}{}
	}
	out := make([]api.Key, 0, maxKeys)
	out = append(out, hotKeys...)
	for _, wk := range t.warm.Keys() {
		if len(out) >= maxKeys {
			break
		}
		if err := ctx.Err(); err != nil {
			break
		}
		if _, ok := hotSet[wk]; ok {
			continue
		}
		body, err := t.warm.Peek(wk)
		if err != nil || body == nil {
			continue
		}
		obj, decErr := decodeObject(body)
		if decErr != nil {
			continue
		}
		if slices.Contains(obj.SurrogateKeys, surrogateKey) {
			out = append(out, wk)
		}
	}
	return out
}

// WALStats returns async WAL metrics for Prometheus (engine polls on the Stats ticker): dropped
// is a read-reset delta, lastSync the last fsync; zeros without a WAL.
func (t *TieredStore) WALStats() (dropped int64, lastSync time.Time) {
	t.walMu.Lock()
	w := t.wal
	t.walMu.Unlock()
	if w == nil {
		return 0, time.Time{}
	}
	return w.DroppedEntries(), w.LastSyncTime()
}

// WALQueueDepth returns buffered async WAL entries (bouine_wal_write_queue_depth); 0 without a WAL.
func (t *TieredStore) WALQueueDepth() int {
	t.walMu.Lock()
	w := t.wal
	t.walMu.Unlock()
	if w == nil {
		return 0
	}
	return w.QueueDepth()
}

// OverBudget reports hot-tier over-budget; promoting into a full hot tier makes SIEVE evict the
// new keys, which look missing again — the self-sustaining loop from #175. Warm is not checked
// here (it has its own SIEVE + compaction; see warm.evictToFit).
func (t *TieredStore) OverBudget() bool {
	return t.hot.OverBudget()
}

// OverBudgetBytes returns warm's budget overshoot (warm_over_budget_bytes gauge); 0 without warm.
func (t *TieredStore) OverBudgetBytes() int64 {
	if t.warm == nil {
		return 0
	}
	return t.warm.OverBudgetBytes()
}

// MmapStats returns warm mmap resident bytes and the page delta (mmap gauges); zeros without warm.
func (t *TieredStore) MmapStats() (int64, int64) {
	if t.warm == nil {
		return 0, 0
	}
	return t.warm.MmapStats()
}

// Stats merges hot + warm stats.
func (t *TieredStore) Stats() api.Stats {
	st := t.hot.Stats()
	if t.warm != nil {
		wEnt, wBytes := t.warm.Stats()
		st.WarmEntries = wEnt
		st.WarmBytes = wBytes
		st.WarmDiskBytes = t.warm.DiskBytes()
		st.WarmMaxBytes = t.warm.MaxBytes()
		st.WarmSelfHeals = t.warm.SelfHeals()
	}
	return st
}

// compactLoop runs warm compaction until done closes: per-segment incremental on the 30s tick,
// global on the interval tick (default 30m) or when disk is over budget. A successful compaction
// rewrites the WAL with the live index so restart replay stays fast.
//
//nolint:gocyclo // 19: compaction has many branches
func (t *TieredStore) compactLoop() {
	defer t.compactWg.Done()
	startupDelay := t.compactStartupDelay
	if startupDelay == 0 {
		startupDelay = 5 * time.Minute
	}
	if startupDelay < 0 {
		startupDelay = 0 // -1 means start immediately
	}
	startupTimer := time.NewTimer(startupDelay)
	defer startupTimer.Stop()
	// Configured interval, default 30m; -1 disables periodic global (30s per-segment still runs).
	interval := t.compactInterval
	if interval == 0 {
		interval = 30 * time.Minute
	}
	var ticker *time.Ticker
	if interval > 0 {
		ticker = time.NewTicker(interval)
		defer ticker.Stop()
	}
	// Fast check tick for per-segment compaction and disk over-budget detection
	// (default 30s; -1 disables, e.g. tests that drive runCompaction directly).
	checkInterval := t.compactCheckInterval
	if checkInterval == 0 {
		checkInterval = 30 * time.Second
	}
	var checkTicker *time.Ticker
	if checkInterval > 0 {
		checkTicker = time.NewTicker(checkInterval)
		defer checkTicker.Stop()
	}
	startupDone := false
	for {
		select {
		case <-t.done:
			return
		case <-startupTimer.C:
			startupDone = true
		case <-periodicTick(checkTicker):
			if !startupDone {
				continue
			}
			// Per-segment compaction, one at a time; capped at len(segs) to avoid a live lock where
			// the replacement still exceeds the threshold.
			compacted := false
			maxIters := t.warm.SegmentCount()
			for range maxIters {
				segID, needs := t.warm.NeedsSegmentCompaction()
				if !needs {
					break
				}
				if err := t.warm.CompactSegment(segID); err != nil {
					if errors.Is(err, warm.ErrSegmentNotFound) {
						continue
					}
					t.logger.Error("warm tier per-segment compaction failed",
						"segID", segID, "error", err)
					break
				}
				compacted = true
			}
			if compacted {
				t.runPostCompaction("per-segment")
			}
			// Disk over-budget: trigger global compaction.
			if t.warm.DiskOverBudget() {
				t.runCompaction("disk over-budget", true)
			}
		case <-periodicTick(ticker):
			if !startupDone {
				continue // still in startup delay period
			}
			// Periodic global compaction fallback.
			if t.warm.NeedsCompaction() {
				t.runCompaction("periodic", false)
			}
		}
	}
}

// periodicTick returns ticker.C, or a nil channel (blocks forever in select) when disabled (-1).
func periodicTick(ticker *time.Ticker) <-chan time.Time {
	if ticker == nil {
		return nil // nil channel blocks forever in select
	}
	return ticker.C
}

// runCompaction runs a global compaction plus post-compaction WAL rewrite/snapshot (reason is
// logged). force skips the dead-byte check — disk over-budget reclaims regardless.
func (t *TieredStore) runCompaction(reason string, force bool) {
	if !force && !t.warm.NeedsCompaction() {
		return
	}
	if err := t.warm.Compact(); err != nil {
		t.logger.Error("warm tier compaction failed", "reason", reason, "error", err)
		return
	}
	t.logger.Info("warm tier compaction complete", "reason", reason)
	t.runPostCompaction(reason)
}

// runPostCompaction rewrites the WAL and writes a fresh snapshot.
func (t *TieredStore) runPostCompaction(reason string) {
	if err := t.rewriteWAL(); err != nil {
		t.logger.Error("wal rewrite after compaction failed", "reason", reason, "error", err)
		return
	}
	// Write a fresh snapshot — offsets changed during compaction.
	if err := t.warm.WriteSnapshot(); err != nil {
		t.logger.Error("snapshot write after compaction failed", "reason", reason, "error", err)
		return
	}
	t.walEntryCount.Store(0)
}

// tombstoneDrainLoop drains the tombstone and warm-evict queues faster than the sync cycle,
// preventing overflow under sustained eviction pressure (#221). The sync cycle is the fallback.
func (t *TieredStore) tombstoneDrainLoop() {
	defer t.drainWg.Done()
	ticker := time.NewTicker(t.tombstoneDrainInterval)
	defer ticker.Stop()
	for {
		select {
		case <-t.done:
			// Final drain flushes tombstones enqueued after the last tick.
			t.drainQueues()
			return
		case <-ticker.C:
			t.drainQueues()
		}
	}
}

// drainQueues drains both queues into warm tombstones/deletes plus one WAL batch; hot→warm
// promotion stays on the warm sync cycle.
func (t *TieredStore) drainQueues() {
	if t.warm == nil {
		return
	}
	var walEntries []wal.Entry
	tombstoned := t.drainTombstones(&walEntries)
	warmEvicted := t.drainWarmEvicts(&walEntries)
	unprotected := t.drainWarmUnprotects()

	if len(walEntries) > 0 {
		if err := t.warm.Sync(); err != nil {
			t.logger.Warn("tombstone drain: warm sync failed", "error", err)
		}
		if t.wal != nil {
			t.walEnqueueBatch(walEntries)
		}
	}

	if tombstoned > 0 || warmEvicted > 0 || unprotected > 0 {
		t.logger.Info("tombstone drain cycle complete",
			"tombstoned", tombstoned,
			"warm_evicted", warmEvicted,
			"unprotected", unprotected,
		)
	}

	droppedTomb := t.droppedTombstones.Swap(0)
	droppedEvict := t.droppedWarmEvicts.Swap(0)
	droppedUnprotect := t.droppedWarmUnprotects.Swap(0)
	if droppedTomb > 0 || droppedEvict > 0 || droppedUnprotect > 0 {
		t.logger.Warn("tombstone drain: queue overflow — entries dropped",
			"dropped_tombstones", droppedTomb,
			"dropped_warm_evicts", droppedEvict,
			"dropped_warm_unprotects", droppedUnprotect,
		)
	}
}

// warmSyncLoop batches hot-only entries into warm and drains tombstones until done closes.
//
//nolint:contextcheck // creates its own context tied to t.done — no parent ctx available at construction time
func (t *TieredStore) warmSyncLoop() {
	defer t.syncWg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ticker := time.NewTicker(t.warmSyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-t.done:
			cancel()
			return
		case <-ticker.C:
			t.runWarmSyncCycle(ctx)
		}
	}
}

// runWarmSyncCycle drains the queues, then batch-writes hot-only entries — one warm.Sync and
// one WAL batch per cycle.
func (t *TieredStore) runWarmSyncCycle(ctx context.Context) {
	if t.warm == nil {
		return
	}
	start := time.Now()

	var walEntries []wal.Entry
	tombstoned := t.drainTombstones(&walEntries)
	warmEvicted := t.drainWarmEvicts(&walEntries)
	unprotected := t.drainWarmUnprotects()

	// Skip promotion while warm is over budget (every Put would fail); draining still runs —
	// deletions free space. Re-checked each cycle (#205).
	var synced, skipped, skippedOverBudget int
	promotionSkipped := false
	if t.warm.OverBudget() {
		promotionSkipped = true
		t.warmMetrics.IncPromotionSkipped("budget_full")
	} else {
		hotOnlyKeys := t.collectHotOnlyKeys()
		synced, skipped, skippedOverBudget = t.writeHotOnlyToWarm(ctx, hotOnlyKeys, &walEntries)
		if skippedOverBudget > 0 {
			t.warmMetrics.AddPromotionSkipped("budget_full", skippedOverBudget)
		}
	}

	if len(walEntries) > 0 {
		if err := t.warm.Sync(); err != nil {
			t.logger.Warn("warm sync: warm sync failed", "error", err)
		}
		if t.wal != nil {
			t.walEnqueueBatch(walEntries)
		}
	}

	droppedTomb := t.droppedTombstones.Swap(0)
	droppedEvict := t.droppedWarmEvicts.Swap(0)
	droppedUnprotect := t.droppedWarmUnprotects.Swap(0)

	t.logger.Info("warm sync cycle complete",
		"synced", synced,
		"tombstoned", tombstoned,
		"warm_evicted", warmEvicted,
		"unprotected", unprotected,
		"skipped", skipped,
		"promotion_skipped", promotionSkipped,
		"skipped_over_budget", skippedOverBudget,
		"dropped_tombstones", droppedTomb,
		"dropped_warm_evicts", droppedEvict,
		"dropped_warm_unprotects", droppedUnprotect,
		"dur_ms", time.Since(start).Milliseconds(),
	)
	if droppedTomb > 0 || droppedEvict > 0 || droppedUnprotect > 0 {
		t.logger.Warn("warm sync: eviction/tombstone WAL entries dropped (queue full)",
			"dropped_tombstones", droppedTomb,
			"dropped_warm_evicts", droppedEvict,
			"dropped_warm_unprotects", droppedUnprotect,
			"note", "evicted keys rely on rebuildIndexFromScan tombstones for durability; dropped WAL deletes delay replay recovery")
	}
}

// collectHotOnlyKeys returns unbacked hot keys, capped and rotated across cycles; every 10th
// cycle a full fallback scan reconciles hasBackup drift.
func (t *TieredStore) collectHotOnlyKeys() []api.Key {
	t.warmSyncCycleCount++
	if t.warmSyncCycleCount%10 == 0 {
		return t.collectHotOnlyKeysFallback()
	}
	keys, total := t.hot.HotOnlyKeys(t.warmSyncOffset, t.warmSyncBatchSize)
	if total > 0 {
		t.warmSyncOffset = (t.warmSyncOffset + t.warmSyncBatchSize) % total
	}
	return keys
}

// collectHotOnlyKeysFallback reconciles by streaming hot keys against warm.Lookup — no diff
// map; capped at warmSyncBatchSize with rotation.
func (t *TieredStore) collectHotOnlyKeysFallback() []api.Key {
	hotKeys := t.hot.Keys()
	total := len(hotKeys)
	if total == 0 {
		return nil
	}
	offset := t.warmSyncOffset % total
	if offset < 0 {
		offset += total
	}
	keys := make([]api.Key, 0, min(t.warmSyncBatchSize, total))
	skipped := 0
	needed := t.warmSyncBatchSize
	for _, k := range hotKeys {
		if skipped < offset {
			skipped++
			continue
		}
		if _, _, ok := t.warm.Lookup(k); !ok {
			keys = append(keys, k)
			needed--
		}
		if needed <= 0 {
			break
		}
	}
	// Exhausted the array: wrap to keys [0, offset), skipped by the first pass.
	if needed > 0 {
		for i := range offset {
			if _, _, ok := t.warm.Lookup(hotKeys[i]); !ok {
				keys = append(keys, hotKeys[i])
				needed--
			}
			if needed <= 0 {
				break
			}
		}
	}
	// Reset the offset: the fallback scanned in len(hotKeys) space, normal cycles use
	// HotOnlyCount — a coordinate mismatch otherwise.
	t.warmSyncOffset = 0
	return keys
}

// drainTombstones removes pending tombstone keys from warm and collects WAL deletes. A crash
// between the caller's warm.Sync and the WAL batch could resurrect keys, but
// rebuildIndexFromScan honors tombstones in segment order — the fallback self-corrects.
func (t *TieredStore) drainTombstones(walEntries *[]wal.Entry) int {
	tombstoned := 0
	for {
		select {
		case key := <-t.tombstoneQueue:
			if _, err := t.warm.Delete(key); err != nil {
				t.logger.Debug("warm sync: tombstone delete failed",
					"key", key, "error", err)
				continue
			}
			*walEntries = append(*walEntries, wal.DeleteEntry(key))
			tombstoned++
		default:
			return tombstoned
		}
	}
}

// drainWarmEvicts appends WAL deletes for warm-evicted keys — the tombstone is already on
// disk; the WAL entry keeps replay from resurrecting the key.
func (t *TieredStore) drainWarmEvicts(walEntries *[]wal.Entry) int {
	evicted := 0
	for {
		select {
		case key := <-t.warmEvictQueue:
			*walEntries = append(*walEntries, wal.DeleteEntry(key))
			evicted++
		default:
			return evicted
		}
	}
}

// drainWarmUnprotects drains the unprotect queue, clearing the protected flag outside the hot
// shard lock (avoids the hot.mu → warm.idxMu cycle, ADR-0032, Fix A for #484). No WAL entries —
// the record stays live until warm SIEVE evicts it and writes its own tombstone.
func (t *TieredStore) drainWarmUnprotects() int {
	if t.warm == nil {
		return 0
	}
	unprotected := 0
	for {
		select {
		case key := <-t.warmUnprotectQueue:
			t.warm.Unprotect(key)
			unprotected++
		default:
			return unprotected
		}
	}
}

// writeHotOnlyToWarm writes hot-only keys to warm and collects WAL puts; returns synced,
// skipped, skippedOverBudget. ErrOverBudget stops the loop immediately (the tier is full) —
// the caller logs the count so operators see backpressure (#205).
func (t *TieredStore) writeHotOnlyToWarm(ctx context.Context, hotOnlyKeys []api.Key, walEntries *[]wal.Entry) (synced, skipped, skippedOverBudget int) {
	for _, key := range hotOnlyKeys {
		obj, _, err := t.hot.Get(ctx, key)
		if err != nil || obj == nil {
			skipped++
			continue
		}
		body := encodeObject(obj)
		segID, offset, err := t.warm.Put(key, body)
		if err != nil {
			if errors.Is(err, warm.ErrOverBudget) {
				// Remaining keys including this one — not yet counted.
				skippedOverBudget = len(hotOnlyKeys) - synced - skipped
				t.logger.Info("warm sync: warm put over budget, stopping promotion",
					"key", key,
					"skipped_over_budget", skippedOverBudget,
				)
				return synced, skipped, skippedOverBudget
			}
			t.logger.Debug("warm sync: warm put failed",
				"key", key, "error", err)
			skipped++
			continue
		}
		recSize := int64(warm.HeaderLen + len(body) + warm.FooterLen)
		*walEntries = append(*walEntries, wal.PutEntryWithSize(key, int32(segID), offset, recSize)) //nolint:gosec // segID bounded
		t.hot.SetBacked(key)
		t.warm.Protect(key)
		synced++
	}
	return synced, skipped, skippedOverBudget
}

// rebuildIndexFromScan rebuilds the index from all segments in append order; tombstones remove
// keys so deleted entries are not resurrected after WAL loss.
func (t *TieredStore) rebuildIndexFromScan() error {
	if t.warm == nil {
		return nil
	}
	return t.warm.Scan(func(r warm.Record) error {
		if r.IsTomb {
			t.warm.DelIndex(r.Key)
		} else {
			t.warm.SetIndex(r.Key, r.SegID, r.Offset)
		}
		return nil
	})
}

// walEnqueue wraps wal.Enqueue with checkpoint awareness: while checkpointing, spins on
// Gosched (the block window is the second Sync + snapshot I/O + Truncate), then bumps the count.
func (t *TieredStore) walEnqueue(entry wal.Entry) {
	for t.checkpointing.Load() {
		runtime.Gosched()
	}
	t.walMu.Lock()
	defer t.walMu.Unlock()
	if t.wal != nil {
		_ = t.wal.Enqueue(entry)
		t.walEntryCount.Add(1)
	}
}

// walEnqueueBatch is the batch form of walEnqueue (count += batch size).
func (t *TieredStore) walEnqueueBatch(entries []wal.Entry) {
	for t.checkpointing.Load() {
		runtime.Gosched()
	}
	t.walMu.Lock()
	defer t.walMu.Unlock()
	if t.wal != nil {
		t.wal.EnqueueBatch(entries)
		t.walEntryCount.Add(int64(len(entries)))
	}
}

// checkpoint is crash-safe: flush WAL, block writes, flush again, write the snapshot, truncate,
// unblock. Snapshot-before-truncate means a crash between the two leaves the WAL intact — restart
// loads the (possibly stale) snapshot and replays the WAL idempotently. On success the WAL is empty
// and the snapshot captures the full index.
func (t *TieredStore) checkpoint() error {
	// Step 1: Flush all pending WAL entries to disk.
	t.walMu.Lock()
	if t.wal != nil {
		if err := t.wal.Sync(); err != nil {
			t.walMu.Unlock()
			return fmt.Errorf("checkpoint: flush wal: %w", err)
		}
	}
	t.walMu.Unlock()

	// Step 2: block WAL writes; Enqueue spins until released (window: second flush + snapshot I/O).
	t.checkpointing.Store(true)

	// Step 3: flush entries written between steps 1 and 2 — their index updates are already in
	// memory; this gets them on disk before the snapshot.
	t.walMu.Lock()
	if t.wal != nil {
		if err := t.wal.Sync(); err != nil {
			t.walMu.Unlock()
			t.checkpointing.Store(false)
			return fmt.Errorf("checkpoint: second flush: %w", err)
		}
	}
	t.walMu.Unlock()

	// Step 4: snapshot from the current index (consistent copy under idxMu.RLock, then lock-free
	// I/O). Failure leaves the WAL intact — unblock and return an error.
	if err := t.warm.WriteSnapshot(); err != nil {
		t.checkpointing.Store(false)
		return fmt.Errorf("checkpoint: snapshot: %w", err)
	}

	// Step 5: truncate — the snapshot on disk captures the full index state.
	t.walMu.Lock()
	if t.wal != nil {
		if err := t.wal.Truncate(); err != nil {
			t.walMu.Unlock()
			t.checkpointing.Store(false)
			return fmt.Errorf("checkpoint: truncate wal: %w", err)
		}
		t.walEntryCount.Store(0)
	}
	t.walMu.Unlock()

	// Step 6: unblock; restart loads the snapshot then replays the fresh WAL (idempotent).
	t.checkpointing.Store(false)

	return nil
}

// checkpointLoop runs periodic and threshold-triggered checkpoints, bounding restart replay time.
func (t *TieredStore) checkpointLoop() {
	defer t.checkpointWg.Done()
	// Check often enough for the threshold; the tick only decides whether to evaluate conditions.
	checkInterval := t.checkpointInterval
	if checkInterval > 10*time.Second {
		checkInterval = 10 * time.Second
	}
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()
	lastCheckpoint := time.Now()
	for {
		select {
		case <-t.done:
			return
		case <-ticker.C:
			count := t.walEntryCount.Load()
			if count == 0 {
				continue
			}
			elapsed := time.Since(lastCheckpoint)
			if elapsed >= t.checkpointInterval || count >= t.checkpointWALThreshold {
				if err := t.checkpoint(); err != nil {
					t.logger.Warn("checkpoint failed", "error", err)
				}
				lastCheckpoint = time.Now()
			}
		}
	}
}

// rewriteWAL writes a fresh WAL of live index entries, then atomically replaces the old file;
// called after compaction so the WAL stays bounded.
func (t *TieredStore) rewriteWAL() error {
	t.walMu.Lock()
	defer t.walMu.Unlock()
	if t.wal == nil || t.walPath == "" {
		return nil
	}
	tmpPath := t.walPath + ".tmp"
	tmpLog, err := wal.Open(tmpPath)
	if err != nil {
		return fmt.Errorf("wal rewrite: open tmp: %w", err)
	}
	var walEntries []wal.Entry
	for _, key := range t.warm.Keys() {
		segID, offset, size, ok := t.warm.LookupWithSize(key)
		if !ok {
			continue
		}
		if size > 0 {
			walEntries = append(walEntries, wal.PutEntryWithSize(key, int32(segID), offset, size)) //nolint:gosec // segID bounded
		} else {
			walEntries = append(walEntries, wal.PutEntry(key, int32(segID), offset)) //nolint:gosec // segID bounded
		}
	}
	if err := tmpLog.AppendBatch(walEntries); err != nil {
		_ = tmpLog.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("wal rewrite: batch write: %w", err)
	}
	if err := tmpLog.Close(); err != nil {
		return fmt.Errorf("wal rewrite: close tmp: %w", err)
	}
	if err := t.wal.Close(); err != nil {
		t.wal = nil
		return fmt.Errorf("wal rewrite: close old: %w", err)
	}
	t.wal = nil // prevent double-close in Close() if rename fails
	if err := os.Rename(tmpPath, t.walPath); err != nil {
		// Rename failed: the old WAL is closed but intact — remove the tmp, reopen the old WAL
		// so appends and Close keep working.
		_ = os.Remove(tmpPath)
		reopened, reopenErr := wal.OpenAsync(t.walPath, t.walSyncInterval)
		if reopenErr != nil {
			return fmt.Errorf("wal rewrite: rename: %w; reopen old WAL: %v", err, reopenErr)
		}
		reopened.SetMetrics(t.walMetrics)
		t.wal = reopened
		return fmt.Errorf("wal rewrite: rename: %w", err)
	}
	t.wal, err = wal.OpenAsync(t.walPath, t.walSyncInterval)
	if err != nil {
		return fmt.Errorf("wal rewrite: reopen: %w", err)
	}
	t.wal.SetMetrics(t.walMetrics)
	t.logger.Info("wal rewritten after compaction", "path", t.walPath)
	return nil
}

// WindowHits returns key's per-window hit count from the hot tier; warm-only keys return 0.
func (t *TieredStore) WindowHits(key api.Key) int64 {
	return t.hot.WindowHits(key)
}

// Close stops and joins the compaction/sync/drain/checkpoint goroutines before closing the
// stores (no use-after-close), with a final drain. Uncheckpointed WAL entries get a final
// checkpoint — snapshot then truncate, crash-safe like checkpoint().
func (t *TieredStore) Close(ctx context.Context) error {
	close(t.done)
	t.compactWg.Wait()
	t.syncWg.Wait()
	t.drainWg.Wait()
	t.checkpointWg.Wait()

	t.walMu.Lock()
	if t.wal != nil {
		lastSync := t.wal.LastSyncTime()
		if !lastSync.IsZero() && time.Since(lastSync) > 2*t.walSyncInterval {
			t.logger.Warn("wal sync loop appears stuck before close",
				"last_sync_ago", time.Since(lastSync))
		}
		if err := t.wal.Sync(); err != nil {
			t.logger.Warn("wal sync on close failed", "error", err)
		}
		// Crash-safe final checkpoint (mirrors checkpoint() steps 4-6): snapshot first, then
		// truncate — snapshot-without-truncate replays a redundant, ever-growing WAL on restart;
		// skipping the snapshot leaves startup on replay or scan. A crash between the two leaves
		// the WAL intact; replay on the stale snapshot is idempotent. t.warm is non-nil here (the
		// WAL only exists when warm is configured).
		if t.walEntryCount.Load() > 0 {
			if err := t.warm.WriteSnapshot(); err != nil {
				t.logger.Warn("final snapshot write on close failed", "error", err)
			} else if err := t.wal.Truncate(); err != nil {
				t.logger.Warn("wal truncate after final snapshot failed", "error", err)
			} else {
				t.walEntryCount.Store(0)
			}
		}
		if err := t.wal.Close(); err != nil {
			t.logger.Warn("wal close error", "error", err)
		}
	}
	t.walMu.Unlock()
	if t.warm != nil {
		if err := t.warm.Close(); err != nil {
			t.logger.Warn("warm close error", "error", err)
		}
	}
	return t.hot.Close(ctx)
}

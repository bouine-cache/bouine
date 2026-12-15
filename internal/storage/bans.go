package storage

import (
	"hash/maphash"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// banSnapshot is the compiled O(1)-rejectable view of non-surrogate bans; surrogate-only bans
// live in surrogateSet (immune to tag storms). Rejection is sound: every ban carries a non-empty
// condition, so a full set miss leaves only opaqueBans to evaluate.
type banSnapshot struct {
	// hosts/paths map each literal condition to its ban's exemption time; a match needs equality
	// AND StoredAt not after the exemption.
	hosts map[string]time.Time
	paths map[string]time.Time
	// hostPrefixes/pathPrefixes hold anchored prefix patterns; HasPrefix pre-filters, the full
	// predicate decides (the pattern may carry multiple conditions).
	hostPrefixes []prefixBan
	pathPrefixes []prefixBan
	// opaqueBans cannot be rejected cheaply (non-literal regexes, multi-condition bans); evaluated
	// oldest-first via the stored predicate after the cheap sets fail to reject.
	opaqueBans []opaqueBan
}

// prefixBan is an anchored-prefix pattern compiled to its literal prefix (HasPrefix, not regexp).
type prefixBan struct {
	exemptAfter time.Time
	pred        banPredicate
	prefix      string
}

// opaqueBan is a ban evaluated by full predicate; exemptAfter is captured at compile time.
type opaqueBan struct {
	exemptAfter time.Time
	pred        banPredicate
}

// compileBanSnapshot derives the O(1) view, skipping bans past ttl (the next sweep prunes them).
func compileBanSnapshot(bans []*activeBan, now time.Time, ttl time.Duration) *banSnapshot {
	snap := &banSnapshot{}
	for _, b := range bans {
		if now.Sub(b.created) >= ttl {
			continue
		}
		exempt := b.exemptAfter()
		switch classifyBan(b.pattern) {
		case banClassLiteralHost:
			if snap.hosts == nil {
				snap.hosts = make(map[string]time.Time)
			}
			snap.hosts[literalHostPattern(b.pattern.hostRegex)] = exempt
		case banClassLiteralPath:
			if snap.paths == nil {
				snap.paths = make(map[string]time.Time)
			}
			snap.paths[literalPathPattern(b.pattern.pathRegex)] = exempt
		case banClassPrefixHost:
			snap.hostPrefixes = append(snap.hostPrefixes, prefixBan{
				prefix:      anchoredPrefix(b.pattern.hostRegex),
				pred:        b.pred,
				exemptAfter: exempt,
			})
		case banClassPrefixPath:
			snap.pathPrefixes = append(snap.pathPrefixes, prefixBan{
				prefix:      anchoredPrefix(b.pattern.pathRegex),
				pred:        b.pred,
				exemptAfter: exempt,
			})
		default:
			// Opaque, and defensively any surrogate-only ban that reached the compiler: the predicate walk is sound.
			snap.opaqueBans = append(snap.opaqueBans, opaqueBan{pred: b.pred, exemptAfter: exempt})
		}
	}
	return snap
}

// literalHostPattern maps a literal-class host pattern to the exact string it matches.
func literalHostPattern(pattern string) string {
	if isAnchoredExact(pattern) {
		return anchoredExact(pattern)
	}
	return pattern
}

// literalPathPattern mirrors literalHostPattern for paths.
func literalPathPattern(pattern string) string {
	if isAnchoredExact(pattern) {
		return anchoredExact(pattern)
	}
	return pattern
}

// matches reports whether obj is subject to any snapshot ban: literal sets, then prefix scans,
// then the opaqueBans predicate walk (cheap checks first).
func (s *banSnapshot) matches(obj *api.Object) bool {
	if s == nil {
		return false
	}
	if s.literalMatch(obj) {
		return true
	}
	if s.prefixMatch(obj) {
		return true
	}
	// Opaque bans: full predicate walk, gated by the same exemption rule as the cheap sets. The
	// predicate's own CreatedAt check only fires when the ORIGINAL expr.CreatedAt was non-zero;
	// for bans registered without one (the admin API path) exemptAfter carries registration time.
	for _, b := range s.opaqueBans {
		if subjectTo(obj, b.exemptAfter) && b.pred(obj) {
			return true
		}
	}
	return false
}

// literalMatch evaluates the literal set checks: host/path membership with per-ban exemption times.
func (s *banSnapshot) literalMatch(obj *api.Object) bool {
	if len(s.hosts) > 0 {
		if exempt, hit := s.hosts[obj.Header.Get(header.XBouineHost)]; hit && subjectTo(obj, exempt) {
			return true
		}
	}
	if len(s.paths) > 0 {
		if exempt, hit := s.paths[obj.Header.Get(header.XBouinePath)]; hit && subjectTo(obj, exempt) {
			return true
		}
	}
	return false
}

// prefixMatch evaluates anchored-prefix bans; HasPrefix pre-filters, the full predicate decides.
func (s *banSnapshot) prefixMatch(obj *api.Object) bool {
	if len(s.hostPrefixes) > 0 {
		host := obj.Header.Get(header.XBouineHost)
		for _, pb := range s.hostPrefixes {
			if strings.HasPrefix(host, pb.prefix) && subjectTo(obj, pb.exemptAfter) && pb.pred(obj) {
				return true
			}
		}
	}
	if len(s.pathPrefixes) > 0 {
		path := obj.Header.Get(header.XBouinePath)
		for _, pb := range s.pathPrefixes {
			if strings.HasPrefix(path, pb.prefix) && subjectTo(obj, pb.exemptAfter) && pb.pred(obj) {
				return true
			}
		}
	}
	return false
}

// subjectTo reports whether obj is subject to a ban exempted at exempt (zero means all subject):
// objects stored after the exemption are not (RFC 9111 §4.4 invalidation semantics).
func subjectTo(obj *api.Object, exempt time.Time) bool {
	return exempt.IsZero() || !obj.StoredAt.After(exempt)
}

// banClass classifies how a ban's pattern conditions can be checked.
type banClass int

const (
	// banClassOpaque means the ban needs full predicate evaluation.
	banClassOpaque banClass = iota
	// banClassLiteralHost: single literal host pattern, no other conditions (hosts set).
	banClassLiteralHost
	// banClassLiteralPath: single literal path pattern, no other conditions (paths set).
	banClassLiteralPath
	// banClassLiteralSurrogate: single surrogate key (surrogateSet; never compiled into the snapshot).
	banClassLiteralSurrogate
	// banClassPrefixHost: single anchored-prefix host pattern.
	banClassPrefixHost
	// banClassPrefixPath: single anchored-prefix path pattern.
	banClassPrefixPath
)

// classifyBan classifies a single-condition ban by that condition; multi-condition bans are
// opaque (a set check alone cannot decide them — misclassifying would wrongly match objects).
func classifyBan(e banPattern) banClass {
	n := 0
	var class banClass
	if e.hostRegex != "" {
		n++
		class = banClassLiteralHost
	}
	if e.pathRegex != "" {
		n++
		class = banClassLiteralPath
	}
	if e.surrogateKey != "" {
		n++
		class = banClassLiteralSurrogate
	}
	if n != 1 {
		return banClassOpaque
	}
	switch class {
	case banClassLiteralHost:
		if isBanLiteral(e.hostRegex) || isAnchoredExact(e.hostRegex) {
			return banClassLiteralHost
		}
		if isAnchoredPrefix(e.hostRegex) {
			return banClassPrefixHost
		}
	case banClassLiteralPath:
		if isBanLiteral(e.pathRegex) || isAnchoredExact(e.pathRegex) {
			return banClassLiteralPath
		}
		if isAnchoredPrefix(e.pathRegex) {
			return banClassPrefixPath
		}
	case banClassLiteralSurrogate:
		// A surrogate key is an exact token: surrogate-only bans are always literal set members.
		return banClassLiteralSurrogate
	}
	return banClassOpaque
}

// isAnchoredPrefix reports whether pattern is ^literal (literals and escapes only, \. the common
// host case); HasPrefix is then a sound equivalent for rejection and pre-filter for matching.
func isAnchoredPrefix(pattern string) bool {
	if len(pattern) < 2 || pattern[0] != '^' || pattern[len(pattern)-1] == '$' {
		return false
	}
	_, ok := literalOfBody(pattern[1:])
	return ok
}

// anchoredPrefix strips the ^ anchor and unescapes; callers must have verified isAnchoredPrefix.
func anchoredPrefix(pattern string) string {
	lit, _ := literalOfBody(pattern[1:])
	return lit
}

// isAnchoredExact reports whether pattern is ^literal$ — it matches exactly one string.
func isAnchoredExact(pattern string) bool {
	if len(pattern) < 3 || pattern[0] != '^' || pattern[len(pattern)-1] != '$' {
		return false
	}
	_, ok := literalOfBody(pattern[1 : len(pattern)-1])
	return ok
}

// anchoredExact strips ^/$ and unescapes; callers must have verified isAnchoredExact.
func anchoredExact(pattern string) string {
	lit, _ := literalOfBody(pattern[1 : len(pattern)-1])
	return lit
}

// regexpMetachars lists characters with special meaning unescaped in a Go regexp.
const regexpMetachars = `\.+*?()|[]{}^$`

// literalOfBody returns a pattern body's literal interpretation (escaped chars contribute their
// literal byte); ok=false when an unescaped metachar makes it a real regex.
func literalOfBody(body string) (string, bool) {
	var b strings.Builder
	b.Grow(len(body))
	for i := 0; i < len(body); i++ {
		c := body[i]
		if c == '\\' {
			if i+1 >= len(body) {
				// Trailing lone backslash: not a valid literal shape.
				return "", false
			}
			b.WriteByte(body[i+1])
			i++
			continue
		}
		if strings.IndexByte(regexpMetachars, c) >= 0 {
			return "", false
		}
		b.WriteByte(c)
	}
	return b.String(), true
}

// banListState holds the authoritative ban list plus the mutex-free views (compiled snapshot,
// surrogate set) the hit path consults; lapsed non-head bans over-invalidate until the next sweep.
type banListState struct {
	// snap is atomic so every hit reads it lock-free; a mutex would serialize all cores (#757).
	snap atomic.Pointer[banSnapshot]
	// index maps each active pattern to its ban: O(1) dedup of re-issued bans.
	index map[banPattern]*activeBan
	// surr enforces surrogate-only bans, the high-rate shape.
	surr surrogateSet
	// list holds every active ban, oldest-first; head eviction reslices, append drops the prefix.
	list []*activeBan
	// rest is the non-surrogate subset of list in order — the snapshot compile's only input.
	rest []*activeBan
	// ttl bounds a ban's list lifetime; zero applies DefaultBanTTL (HotConfig.BanTTL).
	ttl time.Duration
	// capacity bounds the list. Zero applies banListCap.
	capacity int
	mu       sync.Mutex
	// dirty records rest changed since snap was compiled; atomic so snapshot() checks it lock-free.
	dirty atomic.Bool
}

func (b *banListState) ttlOrDefault() time.Duration {
	if b.ttl <= 0 {
		return DefaultBanTTL
	}
	return b.ttl
}

func (b *banListState) capOrDefault() int {
	if b.capacity <= 0 {
		return banListCap
	}
	return b.capacity
}

// setTTL replaces the ban TTL at runtime (bouine config set cluster.ban_ttl); atomic under mu.
func (b *banListState) setTTL(d time.Duration) {
	b.mu.Lock()
	b.ttl = d
	b.mu.Unlock()
}

// currentTTL reports the configured TTL; zero means DefaultBanTTL applies.
func (b *banListState) currentTTL() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ttl
}

// register adds or refreshes a ban in O(1) amortized (re-issues refresh in place; a full list
// evicts its head). Surrogate-only bans publish immediately; others just mark the snapshot dirty.
func (b *banListState) register(expr api.BanExpr, pred banPredicate, createdAt time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	pat := patternOf(expr)
	// exemptAfter is the normalized createdAt (RFC 9111 §4.4: objects stored later are not
	// subject); zero would let an over-broad ban (host_regex ".*") poison every later fill.
	exemptAfter := createdAt
	b.popExpiredHeadLocked(time.Now())
	if ban := b.index[pat]; ban != nil {
		ban.created = createdAt
		ban.setExemptAfter(exemptAfter)
		if !ban.surrogate {
			b.dirty.Store(true)
		}
		return
	}
	for len(b.list) >= b.capOrDefault() {
		b.evictHeadLocked()
	}
	ban := &activeBan{
		pred:      pred,
		created:   createdAt,
		pattern:   pat,
		surrogate: classifyBan(pat) == banClassLiteralSurrogate,
	}
	ban.setExemptAfter(exemptAfter)
	if b.index == nil {
		b.index = make(map[banPattern]*activeBan)
	}
	b.index[pat] = ban
	b.list = append(b.list, ban)
	if ban.surrogate {
		b.surr.put(pat.surrogateKey, ban, b.capOrDefault())
		return
	}
	b.rest = append(b.rest, ban)
	b.dirty.Store(true)
}

// popExpiredHeadLocked evicts expired head bans, amortized O(1); the mutex must be held.
func (b *banListState) popExpiredHeadLocked(now time.Time) {
	ttl := b.ttlOrDefault()
	for len(b.list) > 0 && now.Sub(b.list[0].created) >= ttl {
		b.evictHeadLocked()
	}
}

// evictHeadLocked drops the oldest ban from the list and every view; mutex held, list non-empty.
func (b *banListState) evictHeadLocked() {
	ban := b.list[0]
	b.list[0] = nil // release the ban for GC; the slot is unreachable after the reslice
	b.list = b.list[1:]
	delete(b.index, ban.pattern)
	if ban.surrogate {
		b.surr.remove(ban.pattern.surrogateKey, ban)
		return
	}
	// An evicted non-surrogate head is also rest's head (same order); reslice it off in O(1).
	if len(b.rest) > 0 && b.rest[0] == ban {
		b.rest[0] = nil
		b.rest = b.rest[1:]
	} else {
		b.rest = slices.DeleteFunc(b.rest, func(r *activeBan) bool { return r == ban })
	}
	b.dirty.Store(true)
}

// pruneExpired sweeps bans older than the TTL out of the list and views, then recompiles; called
// by the TTL reaper each tick (O(list), off the hit path).
func (b *banListState) pruneExpired(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	ttl := b.ttlOrDefault()
	kept := b.list[:0]
	restChanged := false
	for _, ban := range b.list {
		if now.Sub(ban.created) < ttl {
			kept = append(kept, ban)
			continue
		}
		delete(b.index, ban.pattern)
		if ban.surrogate {
			b.surr.remove(ban.pattern.surrogateKey, ban)
		} else {
			restChanged = true
		}
	}
	clear(b.list[len(kept):])
	b.list = kept
	if restChanged {
		b.rest = slices.DeleteFunc(b.rest, func(r *activeBan) bool {
			return b.index[r.pattern] != r
		})
	}
	b.rebuildLocked(now)
}

// emptyBanSnapshot is the shared zero view served before the first compile.
var emptyBanSnapshot = &banSnapshot{}

// snapshot returns the compiled view lock-free: clean state is one atomic load; a dirty state has
// one TryLock winner rebuild while the rest keep serving the previous view (amortized, #757).
func (b *banListState) snapshot() *banSnapshot {
	if s := b.snap.Load(); s != nil && !b.dirty.Load() {
		return s
	}
	if b.mu.TryLock() {
		if b.dirty.Load() || b.snap.Load() == nil {
			b.rebuildLocked(time.Now())
		}
		b.mu.Unlock()
	}
	if s := b.snap.Load(); s != nil {
		return s
	}
	return emptyBanSnapshot
}

// rebuildLocked recompiles the snapshot from rest and clears dirty; the mutex must be held.
func (b *banListState) rebuildLocked(now time.Time) {
	b.snap.Store(compileBanSnapshot(b.rest, now, b.ttlOrDefault()))
	b.dirty.Store(false)
}

// matches reports whether obj is subject to any active ban (snapshot + surrogate set); lock-free.
func (b *banListState) matches(obj *api.Object) bool {
	return b.snapshot().matches(obj) || b.surr.matches(obj)
}

// len reports the active ban count (tests and metrics).
func (b *banListState) len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.list)
}

// descriptors returns the active bans obj is subject to, oldest-first, wire-shaped for the
// explain plane (#814); read-only — the same rules the hit path enforces, asked not applied.
func (b *banListState) descriptors(obj *api.Object, now time.Time) []BanDescriptor {
	if obj == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ttl := b.ttlOrDefault()
	var out []BanDescriptor
	for _, ban := range b.list {
		if now.Sub(ban.created) >= ttl {
			continue
		}
		if !subjectTo(obj, ban.exemptAfter()) || !ban.pred(obj) {
			continue
		}
		out = append(out, BanDescriptor{
			HostRegex:    ban.pattern.hostRegex,
			PathRegex:    ban.pattern.pathRegex,
			SurrogateKey: ban.pattern.surrogateKey,
			CreatedAt:    ban.created,
			ExpiresAt:    ban.created.Add(ttl),
		})
	}
	return out
}

// surrogateSetMinShards floors the shard count; ~2 bans per shard keeps updates/lookups O(1).
const surrogateSetMinShards = 1024

// surrogateSetSeed keys the shard hash; placement only needs in-process stability.
var surrogateSetSeed = maphash.MakeSeed()

// surrogateEntry maps one surrogate key to its ban.
type surrogateEntry struct {
	ban *activeBan
	key string
}

// surrogateShard is one immutable sorted shard: contiguous reads, single-allocation copy-on-write.
type surrogateShard []surrogateEntry

func compareSurrogateEntry(e surrogateEntry, key string) int {
	return strings.Compare(e.key, key)
}

// find returns the ban for key; ~2-entry shards favor a linear scan, larger ones binary search.
func (sh surrogateShard) find(key string) *activeBan {
	if len(sh) <= 8 {
		for i := range sh {
			if sh[i].key == key {
				return sh[i].ban
			}
		}
		return nil
	}
	if i, ok := slices.BinarySearchFunc(sh, key, compareSurrogateEntry); ok {
		return sh[i].ban
	}
	return nil
}

// surrogateSet enforces surrogate-only bans with lock-free, alloc-free reads: writers copy the
// one shard they change and swap it in (visible to the next read); a refresh copies nothing.
type surrogateSet struct {
	table atomic.Pointer[surrogateTable]
}

// surrogateTable is the shard array, allocated on first put from the list capacity; never resized.
type surrogateTable struct {
	shards []atomic.Pointer[surrogateShard]
	mask   uint64
}

func newSurrogateTable(capacity int) *surrogateTable {
	n := surrogateSetMinShards
	for n < capacity/2 {
		n <<= 1
	}
	return &surrogateTable{
		shards: make([]atomic.Pointer[surrogateShard], n),
		mask:   uint64(n - 1), //nolint:gosec // n is a positive power of two
	}
}

func (t *surrogateTable) shard(key string) *atomic.Pointer[surrogateShard] {
	return &t.shards[maphash.String(surrogateSetSeed, key)&t.mask]
}

// load returns the shard for key (nil when empty).
func (t *surrogateTable) load(key string) surrogateShard {
	if p := t.shard(key).Load(); p != nil {
		return *p
	}
	return nil
}

// put publishes key → ban; caller holds mu and guarantees the key is absent (index dedups first).
func (s *surrogateSet) put(key string, ban *activeBan, capacity int) {
	t := s.table.Load()
	if t == nil {
		t = newSurrogateTable(capacity)
		s.table.Store(t)
	}
	old := t.load(key)
	i, _ := slices.BinarySearchFunc(old, key, compareSurrogateEntry)
	next := make(surrogateShard, len(old)+1)
	copy(next, old[:i])
	next[i] = surrogateEntry{key: key, ban: ban}
	copy(next[i+1:], old[i:])
	t.shard(key).Store(&next)
}

// remove unpublishes key if it still maps to ban; caller holds banListState.mu.
func (s *surrogateSet) remove(key string, ban *activeBan) {
	t := s.table.Load()
	if t == nil {
		return
	}
	old := t.load(key)
	i, ok := slices.BinarySearchFunc(old, key, compareSurrogateEntry)
	if !ok || old[i].ban != ban {
		return
	}
	if len(old) == 1 {
		t.shard(key).Store(nil)
		return
	}
	next := make(surrogateShard, len(old)-1)
	copy(next, old[:i])
	copy(next[i:], old[i+1:])
	t.shard(key).Store(&next)
}

// matches reports whether any of obj's surrogate keys has an active ban obj is subject to.
func (s *surrogateSet) matches(obj *api.Object) bool {
	if len(obj.SurrogateKeys) == 0 {
		return false
	}
	t := s.table.Load()
	if t == nil {
		return false
	}
	for _, k := range obj.SurrogateKeys {
		if ban := t.load(k).find(k); ban != nil && subjectToNanos(obj, ban.exemptNanos.Load()) {
			return true
		}
	}
	return false
}

// subjectToNanos is subjectTo for an exemption encoded by activeBan.setExemptAfter; it compares
// time.Time values because obj.StoredAt.UnixNano() is undefined for a zero StoredAt.
func subjectToNanos(obj *api.Object, exempt int64) bool {
	return exempt == noExemption || !obj.StoredAt.After(time.Unix(0, exempt))
}

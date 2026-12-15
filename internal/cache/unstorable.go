package cache

import (
	"sync"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// unstorableMemoWindow bounds how long an unstorable settle suppresses fill flights: long enough to
// pay the wait-plus-stagger (PR #838) once per window, short enough to self-heal. Not a knob.
const unstorableMemoWindow = 5 * time.Second

// 16 shards × 512 keys = 8192 keys, ~40 B each; fixed shards — far below inflight traffic.
const (
	unstorableMemoShardCount = 16
	unstorableMemoPerShard   = 512
)

// unstorableShardMask is unstorableMemoShardCount-1; power-of-two, so Hash64 & mask spreads evenly.
const unstorableShardMask = unstorableMemoShardCount - 1

// unstorableShard holds expiry timestamps (Unix ns), swept lazily — no reaper goroutine.
type unstorableShard struct {
	m  map[api.Key]int64
	mu sync.RWMutex
}

// unstorableMemo is the Handler-owned registry (ADR-0066 #2) of keys whose last fill settled
// unstorable by no-store/private (RFC 9111 §5.2.2.3/§5.2.2.7); memoized misses fetch their own.
type unstorableMemo struct {
	shards [unstorableMemoShardCount]unstorableShard
}

// shard picks the memo shard by the key's high 64 bits — same XXH128 output as the inflight table.
func (m *unstorableMemo) shard(key api.Key) *unstorableShard {
	return &m.shards[key.Hash64()&unstorableShardMask] //nolint:gosec // G115: mask of a power-of-two count 16
}

// note records an unstorable settle, suppressing fill flights for the window. Bounded: full shards
// sweep expired first, then refuse the write — fail-open to ADR-0066 collapse (the safe default).
func (m *unstorableMemo) note(key api.Key) {
	s := m.shard(key)
	expiry := time.Now().Add(unstorableMemoWindow).UnixNano()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.m == nil {
		s.m = make(map[api.Key]int64, unstorableMemoPerShard)
	} else if len(s.m) >= unstorableMemoPerShard {
		now := time.Now().UnixNano()
		for k, exp := range s.m {
			if exp <= now {
				delete(s.m, k)
			}
		}
		if len(s.m) >= unstorableMemoPerShard {
			return
		}
	}
	s.m[key] = expiry
}

// bypass reports whether key's fill flights are suppressed (unstorable settle within the window).
func (m *unstorableMemo) bypass(key api.Key) bool {
	s := m.shard(key)
	s.mu.RLock()
	exp, ok := s.m[key]
	s.mu.RUnlock()
	return ok && exp > time.Now().UnixNano()
}

// refusesSharedStorage reports no-store (minus RFC 9111 §5.2.2.3's must-understand escape) or
// private — isCacheBlocked's first two gates only: not Vary:*, client state (ADR-0067).
func refusesSharedStorage(respCC Directives, status int) bool {
	if respCC.NoStore {
		if !respCC.MustUnderstand || !isUnderstoodStatus(status) {
			return true
		}
	}
	return respCC.Private
}

// responseRefusesSharedStorage reports whether sf's response forbids shared storage outright,
// its own headers — never the local store outcome (strong-cluster non-owners store nothing).
func (h *Handler) responseRefusesSharedStorage(sf *streamFetchResult) bool {
	if sf.resp == nil {
		// Upstream fallback (#598): the buffered headerLookup owns the headers.
		m := sf.Header.ToMap()
		p := newParsedResponse(sf.StatusCode, header.Map{}, m)
		return refusesSharedStorage(p.respCC, sf.StatusCode)
	}
	hdr := &sf.resp.Header
	if cdn := hdr.Peek(header.CDNCacheControl); len(cdn) > 0 {
		p := newParsedResponse(sf.StatusCode, header.Map{}, sf.Header.ToMap())
		return refusesSharedStorage(p.respCC, sf.StatusCode)
	}
	var ccBuf [512]byte
	respCC := ParseCacheControlBytes(joinedCacheControlBytes(hdr, &ccBuf))
	return refusesSharedStorage(respCC, sf.StatusCode)
}

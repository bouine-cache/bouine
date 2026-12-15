package storage

import (
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
)

// keyStateFromObject fills st from obj metadata only — never Body (slab bodies are unsafe
// outside the shard lock); Hits needs an atomic load, the warm encoder reads it unlocked (#218).
func keyStateFromObject(st *api.KeyState, obj *api.Object) {
	st.SizeBytes = obj.BodySize
	if !obj.StoredAt.IsZero() {
		st.StoredAt = obj.StoredAt.UTC().Format(time.RFC3339)
	}
	st.TTLSeconds = int64(obj.TTL / time.Second)
	st.SWRSeconds = int64(obj.StaleWhileRevalidate / time.Second)
	st.SIESeconds = int64(obj.StaleIfError / time.Second)
	st.CacheControl = obj.CacheControl
	st.StatusCode = obj.StatusCode
	st.Hits = atomic.LoadUint64(&obj.Hits)
	st.Vary = obj.VaryValue
	st.VaryKey = obj.VaryKey
	st.Pool = obj.Pool
	st.SurrogateKeys = obj.SurrogateKeys
	st.KeepGrace = obj.KeepGrace
}

// Probe reports key's hot-tier state without side effects; ban matching runs after unlock
// (matcher fields are immutable post-store and GC-pinned, so race-free). Banned stays Present.
func (h *HotStore) Probe(key api.Key) (api.KeyState, bool) {
	s := h.shard(key)
	s.mu.RLock()
	e := s.entries[key]
	var st api.KeyState
	var obj *api.Object
	if e != nil {
		obj = e.obj
		st.Present = true
		st.Tier = "hot"
		keyStateFromObject(&st, obj)
		st.WindowHits = e.windowHits.Load()
		st.BackedToWarm = e.hasBackup
	}
	s.mu.RUnlock()
	if obj == nil {
		return api.KeyState{}, false
	}
	st.Banned = h.matchesActiveBan(obj)
	return st, true
}

// Probe mirrors Get's tier order and ban semantics minus every side effect; a warm hit is
// checked against hot bans. Undecodable warm blobs report absent — a Get durably evicts (#171).
func (t *TieredStore) Probe(key api.Key) (api.KeyState, bool) {
	if st, ok := t.hot.Probe(key); ok {
		return st, true
	}
	if t.warm == nil {
		return api.KeyState{}, false
	}
	body, err := t.warm.Peek(key)
	if err != nil || body == nil {
		return api.KeyState{}, false
	}
	loaded, err := decodeObject(body)
	if err != nil {
		return api.KeyState{}, false
	}
	t.rederiveTransients(loaded)
	var st api.KeyState
	st.Present = true
	st.Tier = "warm"
	keyStateFromObject(&st, loaded)
	st.Protected = t.warm.Protected(key)
	st.Banned = t.hot.MatchesActiveBan(loaded)
	return st, true
}

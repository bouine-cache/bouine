package cache

import (
	"runtime"
	"sync"

	"github.com/bouine-cache/bouine/pkg/api"
)

// inflightShardCount sizes the table like the hot store (GOMAXPROCS, cap 64) so shard locks rarely
// contend; rounded to a power of two for masking.
var inflightShardCount = func() int {
	n := runtime.GOMAXPROCS(0)
	if n > 64 {
		n = 64
	}
	if n < 1 {
		n = 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}()

// inflightShard is one shard of the leader/follower table.
type inflightShard struct {
	m  map[api.Key]*inflightStream
	mu sync.Mutex
}

// inflightTable is a sharded map of in-progress streaming fetches keyed by cache key; direct
// per-shard inserts beat sync.Map's per-miss entry alloc under miss storms. Shard = Hash64 bits.
type inflightTable struct {
	shards []inflightShard
	mask   uint64
}

// newInflightTable creates a table with inflightShardCount shards.
func newInflightTable() inflightTable {
	t := inflightTable{
		shards: make([]inflightShard, inflightShardCount),
		mask:   uint64(inflightShardCount) - 1, //nolint:gosec // G115: inflightShardCount is a positive power of two, 1..64
	}
	for i := range t.shards {
		t.shards[i].m = make(map[api.Key]*inflightStream)
	}
	return t
}

func (t *inflightTable) shard(key api.Key) *inflightShard {
	return &t.shards[key.Hash64()&t.mask]
}

// loadOrStore returns the existing entry for key, or stores and returns v; loaded reports which.
func (t *inflightTable) loadOrStore(key api.Key, v *inflightStream) (actual *inflightStream, loaded bool) {
	s := t.shard(key)
	s.mu.Lock()
	existing, ok := s.m[key]
	if !ok {
		s.m[key] = v
		s.mu.Unlock()
		return v, false
	}
	s.mu.Unlock()
	return existing, true
}

// delete removes the entry for key.
func (t *inflightTable) delete(key api.Key) {
	s := t.shard(key)
	s.mu.Lock()
	delete(s.m, key)
	s.mu.Unlock()
}

// No inflightStream pooling: the leader cannot know when every follower finished reading res
// after close(done) — the struct is left to the GC.

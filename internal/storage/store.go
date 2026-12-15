package storage

import (
	"context"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
)

// Store is the cache-engine storage interface; unstable — Get returns api.Source since #174.
type Store interface {
	Get(ctx context.Context, key api.Key) (*api.Object, api.Source, error)
	Put(ctx context.Context, key api.Key, obj *api.Object) error
	Delete(ctx context.Context, key api.Key) error
	Ban(ctx context.Context, predicate api.BanExpr) (int, error)
	Stats() api.Stats
	Close(ctx context.Context) error
	// WindowHits returns the per-window hit count for key (0 when absent from hot);
	// feeds the cache layer's refresh popularity gate.
	WindowHits(key api.Key) int64
	// Has reports whether key is present in any tier; unlike Get, no stat or eviction updates.
	Has(key api.Key) bool
	// Probe reports key's tier/size/TTL/variant/protection/ban status with no side effects —
	// Has is the zero-cost data-plane form; Probe serves keys-query (#816) and explain (#814).
	Probe(key api.Key) (api.KeyState, bool)
	// MatchingBans returns the active lazy bans obj is subject to, oldest-first; read-only,
	// no pruning or eviction. A nil obj never matches; the explain plane wants these (#814).
	MatchingBans(obj *api.Object) []BanDescriptor
	// KeysBySurrogate returns at most maxKeys keys (any tier) whose object carries surrogateKey;
	// admin-only, side-effect-free. A full (== maxKeys) result means "possibly more matches".
	KeysBySurrogate(ctx context.Context, surrogateKey string, maxKeys int) []api.Key
}

// BanDescriptor describes one active lazy ban from Store.MatchingBans: the pattern triple plus
// registration time; ExpiresAt is that instant plus the ban TTL the reaper prunes by. Unstable.
type BanDescriptor struct {
	CreatedAt    time.Time `json:"created_at"`
	ExpiresAt    time.Time `json:"expires_at,omitempty"`
	HostRegex    string    `json:"host_regex,omitempty"`
	PathRegex    string    `json:"path_regex,omitempty"`
	SurrogateKey string    `json:"surrogate_key,omitempty"`
}

// KeyLister returns all cache keys (HotStore, TieredStore); kept for future key-diff. Unstable.
type KeyLister interface {
	Keys() []api.Key
}

package admin

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// TestSoftPurgeSurrogateReachesNearCopies pins the refresh of a key this
// node does not own: the main store has nothing to resolve the tag to,
// and the near copy must still go.
func TestSoftPurgeSurrogateReachesNearCopies(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 8 << 20})
	t.Cleanup(func() { _ = store.Close(ctx) })
	near := cache.NewNearCache(cache.NearCacheConfig{MaxTTL: time.Minute})
	st := &DaemonState{Store: store, NearCache: near}

	key := cache.BuildKeyFromURL("http://example.com/near-only", nil)
	now := time.Now()
	obj := &api.Object{
		Key:           key,
		StatusCode:    200,
		Header:        header.Map{},
		Body:          []byte("peer-body"),
		BodySize:      9,
		StoredAt:      now,
		TTL:           time.Minute,
		SurrogateKeys: []string{"prod-hot"},
	}
	near.Admit(ctx, key, obj, now) // first sight arms the popularity gate
	near.Admit(ctx, key, obj, now)
	_, ok := near.Lookup(ctx, key, now)
	require.True(t, ok, "the near copy exists before the refresh")
	require.Empty(t, store.KeysBySurrogate(ctx, "prod-hot", 16),
		"the main store does not hold a key this node does not own")

	refreshed, err := SoftPurgeSurrogate(st, ctx, "prod-hot")
	require.NoError(t, err)
	assert.Zero(t, refreshed, "the count stays the number of main-store keys")
	_, ok = near.Lookup(ctx, key, now)
	assert.False(t, ok, "the refresh must remove the near copy")
}

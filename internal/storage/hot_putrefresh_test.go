package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/testkey"
	"github.com/bouine-cache/bouine/pkg/api"
)

// refreshedFrom builds a 304's freshened object the way refreshFrom304 does:
// a metadata clone over the same body slice.
func refreshedFrom(stale *api.Object) *api.Object {
	refreshed := stale.CloneForRefresh()
	refreshed.StoredAt = time.Now()
	refreshed.TTL = 2 * time.Minute
	return refreshed
}

// TestHotStore_PutRefreshInPlaceKeepsBody pins the optimization's contract:
// a refresh against the entry's own object swaps the metadata in place —
// the stored body is the same backing array (no copy, no re-allocation),
// the metadata is new, and nothing left the shard (no removal callback).
func TestHotStore_PutRefreshInPlaceKeepsBody(t *testing.T) {
	t.Parallel()
	removed := 0
	s := NewHotStore(HotConfig{
		MaxBytes: 1 << 20, NumShards: 2,
		OnEntryRemoved: func(api.Key, *api.Object) { removed++ },
	})

	k := testkey.Hash([]byte("putrefresh-inplace"))
	o := obj(k, 0)
	o.Body = []byte("the stored body bytes")
	o.BodySize = int64(len(o.Body))
	require.NoError(t, s.Put(context.Background(), k, o))

	anchor, src, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	require.Equal(t, api.SourceHot, src)

	refreshed := refreshedFrom(anchor)
	require.NoError(t, s.PutRefresh(context.Background(), k, refreshed, anchor, anchor.Body))

	got, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	require.Equal(t, []byte("the stored body bytes"), got.Body)
	require.True(t, &got.Body[0] == &anchor.Body[0],
		"the in-place refresh must keep the entry's own body — no copy, no re-allocation")
	require.Equal(t, time.Duration(2)*time.Minute, got.TTL, "the metadata is the refresh's")
	assert.GreaterOrEqual(t, got.StoredAt.UnixNano(), anchor.StoredAt.UnixNano())
	assert.Equal(t, 0, removed, "an in-place refresh removes nothing from the shard")
}

// TestHotStore_PutRefreshFallsBackOnDifferentEntry pins the guard: when the
// entry at the key is no longer the anchor object (replaced, reaped, or
// evicted since the caller read it), the refresh is the ordinary Put — the
// in-place swap must never land a stale revalidation's metadata onto an
// entry whose body it did not confirm.
func TestHotStore_PutRefreshFallsBackOnDifferentEntry(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 2})

	k := testkey.Hash([]byte("putrefresh-replaced"))
	o := obj(k, 0)
	o.Body = []byte("old representation")
	o.BodySize = int64(len(o.Body))
	require.NoError(t, s.Put(context.Background(), k, o))

	anchor, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)

	// A concurrent fill replaces the entry between the read and the refresh.
	replaced := obj(k, 0)
	replaced.Body = []byte("new representation")
	replaced.BodySize = int64(len(replaced.Body))
	require.NoError(t, s.Put(context.Background(), k, replaced))

	refreshed := refreshedFrom(anchor)
	require.NoError(t, s.PutRefresh(context.Background(), k, refreshed, anchor, anchor.Body))

	got, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	assert.Equal(t, []byte("old representation"), got.Body,
		"the fallback is the ordinary Put: the refresh's own (safe) bytes, incumbent semantics")
	assert.Equal(t, time.Duration(2)*time.Minute, got.TTL)
}

// TestHotStore_PutRefreshAbsentEntryFallsBack pins the absent-entry guard.
func TestHotStore_PutRefreshAbsentEntryFallsBack(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 2})

	k := testkey.Hash([]byte("putrefresh-absent"))
	o := obj(k, 0)
	o.Body = []byte("fresh bytes")
	o.BodySize = int64(len(o.Body))
	require.NoError(t, s.Put(context.Background(), k, o))
	anchor, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	require.NoError(t, s.Delete(context.Background(), k))

	refreshed := refreshedFrom(anchor)
	require.NoError(t, s.PutRefresh(context.Background(), k, refreshed, anchor, anchor.Body))

	got, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	assert.NotNil(t, got, "the fallback Put re-creates the entry")
	assert.Equal(t, []byte("fresh bytes"), got.Body)
}

// TestHotStore_PutRefreshNeverReadsObjBody pins the body-safety contract:
// the fallback stores safeBody's bytes and never reads obj.Body — which may
// alias slab memory a concurrent eviction already recycled. A garbage
// obj.Body must never reach the stored entry.
func TestHotStore_PutRefreshNeverReadsObjBody(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 2})

	k := testkey.Hash([]byte("putrefresh-safebody"))
	o := obj(k, 0)
	o.Body = []byte("real representation bytes")
	o.BodySize = int64(len(o.Body))
	require.NoError(t, s.Put(context.Background(), k, o))
	anchor, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)

	refreshed := refreshedFrom(anchor)
	// Simulate a recycled slab: the refresh object's body is garbage.
	garbage := []byte("RECYCLED-SLAB-MEMORY-GARBAGE")
	refreshed.Body = garbage
	// The anchor no longer matches (the entry "changed" concurrently).
	require.NoError(t, s.PutRefresh(context.Background(), k, refreshed, nil, []byte("real representation bytes")))

	got, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	assert.Equal(t, []byte("real representation bytes"), got.Body,
		"the fallback must store safeBody, never the (possibly recycled) obj.Body")
}

// TestHotStore_PutRefreshNilAnchorFallsBack pins the nil-anchor contract.
func TestHotStore_PutRefreshNilAnchorFallsBack(t *testing.T) {
	t.Parallel()
	s := NewHotStore(HotConfig{MaxBytes: 1 << 20, NumShards: 2})

	k := testkey.Hash([]byte("putrefresh-nilanchor"))
	o := obj(k, 0)
	o.Body = []byte("body")
	o.BodySize = int64(len(o.Body))
	require.NoError(t, s.Put(context.Background(), k, o))
	anchor, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)

	refreshed := refreshedFrom(anchor)
	require.NoError(t, s.PutRefresh(context.Background(), k, refreshed, nil, anchor.Body))

	got, _, err := s.Get(context.Background(), k)
	require.NoError(t, err)
	assert.Equal(t, []byte("body"), got.Body)
	assert.Equal(t, time.Duration(2)*time.Minute, got.TTL)
}

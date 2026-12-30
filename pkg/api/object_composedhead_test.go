package api

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/header"
)

// TestObject_ComposedHeadRoundTrip pins the composed-head memo: a store is
// returned by ComposedHeadFor only for identical second/cacheResult/closeConn
// inputs, and a different second replaces it.
func TestObject_ComposedHeadRoundTrip(t *testing.T) {
	t.Parallel()
	o := &Object{}
	now := time.Unix(1700000000, 0)

	head, statusEnd := o.ComposedHeadFor(now, "HIT", false)
	assert.Nil(t, head)
	assert.Zero(t, statusEnd, "nothing stored yet")

	o.StoreComposedHead(now, "HIT", false, 42, []byte("HTTP/1.1 200 OK\r\n"))
	head, statusEnd = o.ComposedHeadFor(now, "HIT", false)
	require.NotNil(t, head)
	assert.Equal(t, 42, statusEnd)
	assert.Equal(t, "HTTP/1.1 200 OK\r\n", string(head))

	// Different cacheResult or closeConn must miss.
	head, _ = o.ComposedHeadFor(now, "STALE", false)
	assert.Nil(t, head)
	head, _ = o.ComposedHeadFor(now, "HIT", true)
	assert.Nil(t, head)

	// A different second replaces the memo.
	later := now.Add(time.Second)
	head, _ = o.ComposedHeadFor(later, "HIT", false)
	assert.Nil(t, head, "memo is per-second")
	o.StoreComposedHead(later, "HIT", false, 7, []byte("X"))
	head, statusEnd = o.ComposedHeadFor(later, "HIT", false)
	require.NotNil(t, head)
	assert.Equal(t, 7, statusEnd)
}

// TestObject_CloneForStorageDeepClonesHeader pins the ownership boundary:
// the clone's header map must not share entries with the original's.
func TestObject_CloneForStorageDeepClonesHeader(t *testing.T) {
	t.Parallel()
	o := &Object{
		StatusCode: 200,
		Header:     header.Map{},
		Body:       []byte("body"),
	}
	o.Header.Set("Content-Type", "text/html")

	clone := o.CloneForStorage(nil)
	require.NotSame(t, o, clone)
	assert.Equal(t, []byte("body"), clone.Body)
	assert.Equal(t, "text/html", clone.Header.Get("Content-Type"))

	// Mutating the clone's header map must not leak into the original.
	clone.Header.Set("Content-Type", "application/json")
	assert.Equal(t, "text/html", o.Header.Get("Content-Type"),
		"CloneForStorage must deep-clone the header map")

	// An explicit body slice is used as-is.
	body := []byte("owned")
	clone2 := o.CloneForStorage(body)
	assert.Equal(t, []byte("owned"), clone2.Body)
}

// TestObject_IsVaryResolver pins the ADR-0068 resolver classification:
// VaryValue set + blank VaryKey.
func TestObject_IsVaryResolver(t *testing.T) {
	t.Parallel()
	assert.True(t, (&Object{VaryValue: "Accept-Language"}).IsVaryResolver())
	assert.False(t, (&Object{VaryValue: "Accept-Language", VaryKey: "en"}).IsVaryResolver())
	assert.False(t, (&Object{VaryKey: "en"}).IsVaryResolver())
	assert.False(t, (&Object{}).IsVaryResolver())
}

package cache

import (
	"bytes"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/testkey"
	"github.com/bouine-cache/bouine/pkg/header"
)

func TestRefreshRegistryRegisterLookup(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()

	req := testCtx("GET", "https://example.com/foo")
	req.Request.Header.Set("Accept-Encoding", "gzip")
	req.Request.Header.Set("X-Test", "val1")

	key := testkey.Key(42)
	r.Register(key, requestInfoFromCtx(req), "", 0, nil)

	entry := r.Lookup(key)
	require.NotNil(t, entry)
	require.Equal(t, "GET", entry.method)
	require.Equal(t, "https://example.com/foo", entry.url)
	// Accept-Encoding should be stored (always stored).
	ae := entry.header.Get("Accept-Encoding")
	require.Equal(t, "gzip", ae)
	// X-Test should NOT be stored (not a Vary header).
	x := entry.header.Get("X-Test")
	require.Equal(t, "", x)
}

func TestRefreshRegistryVaryHeaders(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()

	req := testCtx("GET", "https://example.com/bar")
	req.Request.Header.Set("Accept", "application/json")
	req.Request.Header.Set("Accept-Language", "en-US")
	req.Request.Header.Set("X-Trace-Id", "abc123")

	key := testkey.Key(99)
	r.Register(key, requestInfoFromCtx(req), "Accept, Accept-Language", 0, nil)

	entry := r.Lookup(key)
	require.NotNil(t, entry)
	// Accept and Accept-Language should be stored (in Vary).
	v := entry.header.Get("Accept")
	require.Equal(t, "application/json", v)
	v = entry.header.Get("Accept-Language")
	require.Equal(t, "en-US", v)
	// X-Trace-Id should NOT be stored (not in Vary).
	v = entry.header.Get("X-Trace-Id")
	require.Equal(t, "", v)
}

func TestRefreshRegistryUnregister(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()

	req := testCtx("GET", "https://example.com/baz")

	key := testkey.Key(1)
	r.Register(key, requestInfoFromCtx(req), "", 0, nil)
	require.Equal(t, 1, r.Len())

	r.Unregister(key)
	require.Equal(t, 0, r.Len())

	entry := r.Lookup(key)
	require.Nil(t, entry)
}

func TestRefreshRegistryHeaderIsSnapshot(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()

	req := testCtx("GET", "https://example.com/snap")
	req.Request.Header.Set("Accept-Encoding", "gzip")

	key := testkey.Key(77)
	r.Register(key, requestInfoFromCtx(req), "", 0, nil)

	// Mutate the original request header after registration.
	req.Request.Header.Set("Accept-Encoding", "br")

	// The registry should still have the original value.
	entry := r.Lookup(key)
	require.NotNil(t, entry)
	v := entry.header.Get("Accept-Encoding")
	require.Equal(t, "gzip", v)
}

func TestRefreshRegistryLen(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()

	req := testCtx("GET", "https://example.com/len")

	for i := range 5 {
		r.Register(testkey.Key(uint64(i)), requestInfoFromCtx(req), "", 0, nil)
	}
	require.Equal(t, 5, r.Len())
}

func TestDecrementPersist(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()
	key := testkey.Key(1)

	t.Run("key_not_found", func(t *testing.T) {
		t.Parallel()
		require.False(t, r.DecrementPersist(key))
	})

	req := testCtx("GET", "https://example.com/")
	info := requestInfoFromCtx(req)

	t.Run("persist_zero", func(t *testing.T) {
		t.Parallel()
		r2 := newRefreshRegistry()
		r2.Register(key, info, "", 0, nil)
		require.False(t, r2.DecrementPersist(key))
	})

	t.Run("persist_positive", func(t *testing.T) {
		t.Parallel()
		r3 := newRefreshRegistry()
		r3.Register(key, info, "", 3, nil)
		require.True(t, r3.DecrementPersist(key))
		entry := r3.Lookup(key)
		require.NotNil(t, entry)
		assert.Equal(t, 2, entry.persistCycles)
		require.True(t, r3.DecrementPersist(key))
		require.True(t, r3.DecrementPersist(key))
		require.False(t, r3.DecrementPersist(key))
	})
}

func TestRefreshRegistry_VaryStar(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()
	req := testCtx("GET", "https://example.com/")
	req.Request.Header.Set("Accept-Encoding", "gzip")
	req.Request.Header.Set("X-Custom", "val")
	key := testkey.Key(55)
	r.Register(key, requestInfoFromCtx(req), "*", 0, nil)
	entry := r.Lookup(key)
	require.NotNil(t, entry)
	// Vary:* clones all headers.
	assert.Equal(t, "gzip", entry.header.Get("Accept-Encoding"))
	assert.Equal(t, "val", entry.header.Get("X-Custom"))
}

func TestRefreshRegistry_Concurrent(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()
	req := testCtx("GET", "https://example.com/")
	info := requestInfoFromCtx(req)

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Add(1)
		go func(n uint64) {
			defer wg.Done()
			k := testkey.Key(n)
			r.Register(k, info, "", 0, nil)
			_ = r.Lookup(k)
			if n%2 == 0 {
				r.Unregister(k)
			}
		}(uint64(i))
	}
	wg.Wait()
	// After all goroutines: even keys unregistered, odd keys remain.
	// Len should be 50 (odd keys 1,3,5,...,99).
	assert.Equal(t, 50, r.Len())
}

// Register must capture the triggering client's host and TLS flag: the
// background refresh replays them into its origin-bound fetch, because
// the entry's url is origin-form ("/path?query" — requestInfoFromCtx
// stores RequestURI) and carries no scheme/host to recover them from.
// Losing them made every background refresh present the pool target as
// Host on preserve_host pools (2026-11-19 production incident) and
// advertise x-forwarded-proto http for https clients.
func TestRefreshRegistry_CapturesClientHostAndTLS(t *testing.T) {
	t.Parallel()
	r := newRefreshRegistry()

	// The production shape requestInfoFromCtx produces for a live
	// request: origin-form URI, client Host, connection TLS flag.
	ri := RequestInfo{
		Method: "GET",
		URI:    "/p?x=1",
		Host:   "www.example.com",
		Path:   "/p",
		TLS:    true,
		Header: header.NewMap(0),
	}

	key := testkey.Key(11)
	r.Register(key, ri, "", 0, nil)

	entry := r.Lookup(key)
	require.NotNil(t, entry)
	assert.Equal(t, "/p?x=1", entry.url,
		"the entry target stays origin-form, matching what a live request carries")
	assert.Equal(t, "www.example.com", entry.host,
		"the client Host must be captured so preserve_host pools stay honoured on the refresh fetch")
	assert.True(t, entry.tls,
		"the client TLS flag must be captured so x-forwarded-proto stays truthful on the refresh fetch")
}

// A presence-keyed route (issue #768) must save the Cookie header in
// the registry entry: doBackgroundRefresh replays the saved headers
// into the conditional fetch's RequestInfo, and refreshFrom304
// recomputes VaryKey from them — a missing Cookie would rehash the
// presence bits as all-absent and skew the stored VaryValue/VaryKey
// pair (the peer gates then reject every refreshed object until TTL).
func TestRefreshRegistry_CookiePresenceSavesCookie(t *testing.T) {
	t.Parallel()
	req := testCtx("GET", "http://example.com/p")
	req.Request.Header.Set(header.Cookie, "consent=yes; analytics=1")
	ri := requestInfoFromCtx(req)

	policy := NewKeyPolicy(nil, nil, nil, nil, false, false, nil, false).WithCookiePresence([]string{"consent"})
	r := newRefreshRegistry()
	r.Register(testkey.Key(1), ri, policy.CookiePresenceVary(), 0, policy)

	entry := r.Lookup(testkey.Key(1))
	require.NotNil(t, entry)
	assert.Equal(t, "consent=yes; analytics=1", entry.header.Get(header.Cookie),
		"the registry must replay the Cookie header on presence-keyed routes or the 304 rehash skews VaryKey")

	// The replayed presence bits must match the original request's:
	// the VaryKey recomputation in refreshFrom304 uses the same
	// BuildVaryKey call as the store path.
	vk := BuildVaryKey(entry.varyHeader(t, policy), ri.Header, policy)
	vkReplay := BuildVaryKey(entry.varyHeader(t, policy), entry.header, policy)
	require.Equal(t, vk, vkReplay)
}

// Non-presence routes must NOT save the Cookie header (the registry's
// minimal-entry memory contract), and the replay keeps working.
func TestRefreshRegistry_NonPresenceDoesNotSaveCookie(t *testing.T) {
	t.Parallel()
	req := testCtx("GET", "http://example.com/p")
	req.Request.Header.Set(header.Cookie, "session=abc")
	ri := requestInfoFromCtx(req)

	r := newRefreshRegistry()
	r.Register(testkey.Key(2), ri, "", 0, nil)

	entry := r.Lookup(testkey.Key(2))
	require.NotNil(t, entry)
	assert.Empty(t, entry.header.Get(header.Cookie))
}

// varyHeader adapts the stored VaryValue into the string form
// refreshFrom304 recomputes VaryKey from — for the presence test the
// stored object's VaryValue (effectiveVary output) is exactly
// policy.CookiePresenceVary() when the origin sends no Vary.
func (e *refreshEntry) varyHeader(t *testing.T, policy *KeyPolicy) string {
	t.Helper()
	v := policy.CookiePresenceVary()
	require.NotEmpty(t, v)
	return v
}

// TestRefreshRegistryEntryOwnsItsStrings is the regression test for the
// data race behind TestEventual_PreserveHostBackgroundRefreshCarriesClientHost:
// the direct-miss path (missRequestInfoFromRaw) builds RequestInfo strings as
// zero-copy unsafe views over the h1parser read buffer, and the next keep-alive
// request on the same connection overwrites that buffer while the background
// refresh still reads the registry entry. Register must clone every retained
// string so the entry owns its memory.
func TestRefreshRegistryEntryOwnsItsStrings(t *testing.T) {
	t.Parallel()

	// Simulate the h1parser read buffer: the RawRequest fields alias it via
	// header.BytesToString, exactly as parseRequest produces them.
	buf := []byte("GET /host-refresh?x=1 HTTP/1.1\r\nHost: www.example.com\r\n\r\n")
	line := buf[:len("GET /host-refresh?x=1 HTTP/1.1")]
	sp1 := bytes.IndexByte(line, ' ')
	sp2 := bytes.IndexByte(line[sp1+1:], ' ')
	method := header.BytesToString(line[:sp1])
	fullPath := header.BytesToString(line[sp1+1 : sp1+1+sp2])
	q := strings.IndexByte(fullPath, '?')
	path, query := fullPath[:q], fullPath[q+1:]
	host := header.BytesToString([]byte("www.example.com"))

	ri := RequestInfo{
		Method: method,
		URI:    path + "?" + query,
		Host:   host,
		Path:   path,
		Header: header.NewMap(0),
	}

	r := newRefreshRegistry()
	key := testkey.Key(4242)
	r.Register(key, ri, "", 0, nil)

	// The parser reuses readBuf for the next keep-alive request: overwrite it.
	next := []byte("GET /other HTTP/1.1\r\nHost: evil.example.net\r\n\r\n")
	copy(buf, next)

	entry := r.Lookup(key)
	require.NotNil(t, entry)
	assert.Equal(t, "GET", entry.method)
	assert.Equal(t, "/host-refresh?x=1", entry.url,
		"the entry must own its strings: the buffer overwrite must not leak into it")
	assert.Equal(t, "www.example.com", entry.host)
}

// TestRefreshRegistryEntryConcurrentBufferReuse hammers the same contract under
// -race: while a goroutine rewrites the (aliased) request buffer the way the
// parser's next keep-alive read does, another reads the entry the way
// doBackgroundRefresh does. Without the clone in Register this reports a data
// race.
func TestRefreshRegistryEntryConcurrentBufferReuse(t *testing.T) {
	t.Parallel()

	buf := make([]byte, 64)
	copy(buf, "/p?x=1")
	ri := RequestInfo{
		Method: "GET",
		URI:    header.BytesToString(buf[:6]),
		Host:   "www.example.com",
		Path:   header.BytesToString(buf[:2]),
		Header: header.NewMap(0),
	}

	r := newRefreshRegistry()
	key := testkey.Key(4243)
	r.Register(key, ri, "", 0, nil)

	// Fixed iteration count, no sleeps: deterministic under -race, which is
	// what actually proves the absence of the race.
	const iters = 2000
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { // writer: the parser's next read into readBuf
		defer wg.Done()
		for i := 0; i < iters; i++ {
			copy(buf, "/zzz?y=2")
		}
	}()
	go func() { // reader: doBackgroundRefresh's url.Parse(entry.url)
		defer wg.Done()
		for i := 0; i < iters; i++ {
			if e := r.Lookup(key); e != nil {
				_ = e.url + e.method + e.host
			}
		}
	}()
	wg.Wait()

	entry := r.Lookup(key)
	require.NotNil(t, entry)
	assert.Equal(t, "/p?x=1", entry.url)
}

package storage

import (
	"bytes"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pooledBodyTest pins the test goroutine to one P, empties the pools and stops the garbage
// collector for the test: sync.Pool keeps a private slot per P and drops its buffers at garbage
// collections, so what the pool hands out next depends only on what the test handed back.
func pooledBodyTest(t *testing.T) {
	t.Helper()
	prevProcs := runtime.GOMAXPROCS(1)
	prevGC := debug.SetGCPercent(-1)
	t.Cleanup(func() {
		debug.SetGCPercent(prevGC)
		runtime.GOMAXPROCS(prevProcs)
	})
	runtime.GC()
	runtime.GC()
}

// handedBackAgain copies body out and hands the copy back until the pool hands that same buffer
// out again, and returns it. The race detector drops one copy in four at random on the way back,
// so the first rounds may hand out new buffers; a pool that never reuses one fails the test.
func handedBackAgain(t *testing.T, body []byte) *[]byte {
	t.Helper()
	prev := copyBody(body)
	for range 64 {
		ReleaseBody(prev)
		next := copyBody(body)
		if prev == next {
			return next
		}
		prev = next
	}
	require.FailNow(t, "a copy handed back is never handed out again")
	return nil
}

func TestBodyCopy_SizeClass(t *testing.T) {
	largest := bodyCopySizes[len(bodyCopySizes)-1]
	cases := []struct{ size, capacity int }{
		{1, 256},
		{256, 256},
		{257, 1024},
		{1024, 1024},
		{1025, 2048},
		{2048, 2048},
		{2049, 4096},
		{4096, 4096},
		{65536, 65536},
		{65537, 131072},
		{131072, 131072},
		{131073, 262144},
		{largest, largest},
		{largest + 1, largest + 1},
	}
	for _, tc := range cases {
		body := bytes.Repeat([]byte("x"), tc.size)
		copied := copyBody(body)
		require.Equal(t, body, *copied, "size %d: the copy holds the body and nothing else", tc.size)
		assert.Equal(t, tc.capacity, cap(*copied), "size %d", tc.size)
		ReleaseBody(copied)
	}
}

// TestReleaseBody_ReturnsCopyToPool: a copy handed back is handed out again, holding no byte of
// its previous body beyond the new length.
func TestReleaseBody_ReturnsCopyToPool(t *testing.T) {
	pooledBodyTest(t)

	ReleaseBody(nil)

	long := bytes.Repeat([]byte("A"), 1000)
	again := handedBackAgain(t, long)
	ReleaseBody(again)
	for _, body := range [][]byte{[]byte("short"), bytes.Repeat([]byte("C"), 300)} {
		copied := copyBody(body)
		require.Equal(t, body, *copied, "the copy holds the new body and nothing of the previous one")
		ReleaseBody(copied)
	}
}

// TestReleaseBody_PoolsOnlyItsOwnBuffers: handing back a buffer whose capacity names no size
// class must not put it in a pool, where a longer copy would not fit it.
func TestReleaseBody_PoolsOnlyItsOwnBuffers(t *testing.T) {
	pooledBodyTest(t)

	foreign := make([]byte, 300)
	ReleaseBody(&foreign)
	resliced := copyBody(bytes.Repeat([]byte("A"), 300))
	*resliced = (*resliced)[:100:100]
	ReleaseBody(resliced)

	for range 8 {
		copied := copyBody(bytes.Repeat([]byte("B"), 1000))
		require.Equal(t, 1024, cap(*copied), "a buffer of another capacity must not come out of the pool")
		require.Equal(t, bytes.Repeat([]byte("B"), 1000), *copied)
		ReleaseBody(copied)
	}
}

// TestBodyCopy_NoAllocationWhenPooled: once the pool holds a buffer of the class, copying a body
// into it and handing it back allocates nothing. Not parallel: AllocsPerRun cannot run during
// parallel tests.
func TestBodyCopy_NoAllocationWhenPooled(t *testing.T) {
	body := bytes.Repeat([]byte("A"), 1000)
	ReleaseBody(copyBody(body))

	allocs := testing.AllocsPerRun(100, func() {
		ReleaseBody(copyBody(body))
	})
	assert.Less(t, allocs, float64(1), "a pooled copy and its release must not allocate")
}

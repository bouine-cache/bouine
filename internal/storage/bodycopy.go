package storage

import "sync"

// bodyCopySizes lists the buffer sizes pooled for the copies of slab bodies (GetWithBody): powers
// of two from 256 bytes to 1 MiB, the largest slab slot. A copy takes the first one that fits.
var bodyCopySizes = [...]int{256, 1024, 4096, 16384, 65536, 262144, 1048576}

var bodyCopyPools = newBodyCopyPools()

func newBodyCopyPools() *[len(bodyCopySizes)]sync.Pool {
	var pools [len(bodyCopySizes)]sync.Pool
	for i := range pools {
		size := bodyCopySizes[i]
		pools[i].New = func() any {
			buf := make([]byte, size)
			return &buf
		}
	}
	return &pools
}

// copyBody returns body in a pooled buffer, whose capacity is the next size class up. Hand the
// buffer back with ReleaseBody once its bytes have been written or copied elsewhere.
func copyBody(body []byte) *[]byte {
	size := len(body)
	if size > bodyCopySizes[len(bodyCopySizes)-1] {
		buf := make([]byte, size)
		copy(buf, body)
		return &buf
	}
	poolBody := bodyCopyPools[bodyCopyClass(size)].Get().(*[]byte)
	*poolBody = (*poolBody)[:size]
	copy(*poolBody, body)
	return poolBody
}

// bodyCopyClass returns the index of the smallest size class that holds size bytes.
func bodyCopyClass(size int) int {
	class := 0
	for class < len(bodyCopySizes)-1 && bodyCopySizes[class] < size {
		class++
	}
	return class
}

// ReleaseBody returns a body copy from HotStore.GetWithBody to its pool. Call it once the bytes
// have been written or copied elsewhere: the pool may hand the buffer to the next hit at once.
// body must be the value GetWithBody returned; nil is a no-op.
func ReleaseBody(body *[]byte) {
	if body == nil {
		return
	}
	size := cap(*body)
	class := bodyCopyClass(size)
	if bodyCopySizes[class] != size {
		return
	}
	*body = (*body)[:0]
	bodyCopyPools[class].Put(body)
}

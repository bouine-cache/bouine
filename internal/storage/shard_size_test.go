package storage

import (
	"testing"
	"unsafe"
)

func TestShardSize(t *testing.T) {
	size := unsafe.Sizeof(shard{})
	t.Logf("shard size: %d bytes", size)
	if size != 128 {
		t.Errorf("shard size = %d, want 128 (2 cache lines)", size)
	}
}

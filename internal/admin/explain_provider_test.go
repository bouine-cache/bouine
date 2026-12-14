package admin

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/bouine-cache/bouine/internal/cache"
	"github.com/bouine-cache/bouine/pkg/header"
)

// TestProbeVariantBucket pins the label probe: a variant's stored
// assertion key resolves back to its bucket name through the same
// BuildVaryKey that stamped it.
func TestProbeVariantBucket(t *testing.T) {
	t.Parallel()
	gzipHeader := header.NewMap(1)
	gzipHeader.Set(header.AcceptEncoding, "gzip")
	gzipKey := cache.BuildVaryKey(header.AcceptEncoding, gzipHeader, nil)
	assert.Equal(t, "gzip", probeVariantBucket(header.AcceptEncoding, gzipKey, nil),
		"the assertion key resolves back to its bucket label")

	// Non-encoding Vary carries no derivable label.
	langHeader := header.NewMap(1)
	langHeader.Set("Accept-Language", "fr-FR")
	langKey := cache.BuildVaryKey("Accept-Language", langHeader, nil)
	assert.Empty(t, probeVariantBucket("Accept-Language", langKey, nil))
}

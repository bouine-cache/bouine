package config

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestShippedConfigsLoad guards the configs users start from: every example and the default
// config of the container image must still load under the current schema.
func TestShippedConfigsLoad(t *testing.T) {
	t.Parallel()
	paths, err := filepath.Glob(filepath.Join("..", "..", "examples", "*", "config.yaml"))
	require.NoError(t, err)
	require.NotEmpty(t, paths, "the examples are expected next to the repository root")
	paths = append(paths, filepath.Join("..", "..", "config", "default.yaml"))

	for _, path := range paths {
		t.Run(filepath.Base(filepath.Dir(path)), func(t *testing.T) {
			t.Parallel()
			cfg, err := Load(path)
			require.NoError(t, err)
			assert.NotNil(t, cfg)
		})
	}
}

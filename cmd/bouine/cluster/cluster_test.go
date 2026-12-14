package cluster

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewClusterPeersCmd(t *testing.T) {
	t.Parallel()
	c := newClusterPeersCmd()
	require.NotNil(t, c)
	assert.Equal(t, "peers", c.Use)
}

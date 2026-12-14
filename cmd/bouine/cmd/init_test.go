package cmd

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInitRegisteredWithAlias(t *testing.T) {
	root := Root()
	c, _, err := root.Find([]string{"onboard"})
	require.NoError(t, err)
	assert.Equal(t, "init", c.Name())
}

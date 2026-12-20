package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

func TestRenderHotKnobs(t *testing.T) {
	t.Parallel()
	out := renderHotKnobs([]bouineapi.HotKnob{
		{Key: "cluster.ban_ttl", Value: "24h0m0s", Source: "default"},
		{Key: "url_ring_sample_rate", Value: "100", Source: "runtime"},
	})
	require.Contains(t, out, "KEY")
	require.Contains(t, out, "VALUE")
	require.Contains(t, out, "SOURCE")
	assert.Contains(t, out, "cluster.ban_ttl")
	assert.Contains(t, out, "url_ring_sample_rate")
}

func TestRenderHotSet(t *testing.T) {
	t.Parallel()
	applied := renderHotSet(&bouineapi.HotSetResult{
		Key: "cluster.ban_ttl", OldValue: "24h0m0s", NewValue: "1h30m0s",
		Applied: true, Warning: admin.HotSetWarning,
	})
	assert.Contains(t, applied, "cluster.ban_ttl: 24h0m0s -> 1h30m0s")
	assert.Contains(t, applied, "warning: not persisted")

	dry := renderHotSet(&bouineapi.HotSetResult{
		Key: "cluster.ban_ttl", OldValue: "24h0m0s", NewValue: "1h30m0s", Applied: false,
	})
	assert.Contains(t, dry, "dry-run: would set cluster.ban_ttl: 24h0m0s -> 1h30m0s (not applied)")
}

func TestNewConfigValidateCmd(t *testing.T) {
	t.Parallel()
	c := newConfigValidateCmd()
	require.NotNil(t, c)
	assert.Equal(t, "validate <file>", c.Use)
}

func TestNewConfigSchemaCmd(t *testing.T) {
	t.Parallel()
	c := newConfigSchemaCmd()
	require.NotNil(t, c)
	assert.Equal(t, "schema", c.Use)
}

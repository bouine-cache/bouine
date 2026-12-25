package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestValidateModeCompatibility_StrongModeNoWarnings pins that a strong-mode
// cluster with all peer-fetch options set produces zero advisories.
func TestValidateModeCompatibility_StrongModeNoWarnings(t *testing.T) {
	t.Parallel()
	cfg := validBase()
	cfg.Listen.Cluster = ":8443"
	cfg.Cluster.Mode = ClusterModeStrong
	cfg.Cluster.HopLimit = 2
	cfg.Cluster.PeerFetchConcurrency = 64
	cfg.Cluster.PeerMaxConnsPerHost = 16
	cfg.Cluster.PeerMaxIdleConnDuration = 120 * time.Second
	tfo := true
	cfg.Cluster.PeerTCPFastOpen = &tfo
	cfg.Cluster.TLS.CABundle = "/etc/bouine/ca.pem"
	cfg.Experimental.NearCache = &NearCacheConfig{Enabled: true, Routes: []string{"r0"}}

	require.NoError(t, cfg.Validate())
	assert.Empty(t, cfg.Warnings, "strong mode with a cluster listener has nothing to warn about")
}

// TestValidateModeCompatibility_EventualModeWarns pins that every
// strong-mode-only option produces a warning when the cluster runs in
// eventual mode.
func TestValidateModeCompatibility_EventualModeWarns(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		mut      func(*Config)
		wantPath string
	}{
		{
			"hop_limit",
			func(c *Config) { c.Cluster.HopLimit = 3 },
			"cluster.hop_limit",
		},
		{
			"peer_fetch_concurrency",
			func(c *Config) { c.Cluster.PeerFetchConcurrency = 32 },
			"cluster.peer_fetch_concurrency",
		},
		{
			"peer_max_conns_per_host",
			func(c *Config) { c.Cluster.PeerMaxConnsPerHost = 8 },
			"cluster.peer_max_conns_per_host",
		},
		{
			"peer_max_idle_conn_duration",
			func(c *Config) { c.Cluster.PeerMaxIdleConnDuration = 60 * time.Second },
			"cluster.peer_max_idle_conn_duration",
		},
		{
			"peer_tcp_fast_open",
			func(c *Config) { b := true; c.Cluster.PeerTCPFastOpen = &b },
			"cluster.peer_tcp_fast_open",
		},
		{
			"cluster.tls ca_bundle",
			func(c *Config) { c.Cluster.TLS.CABundle = "/etc/bouine/ca.pem" },
			"cluster.tls",
		},
		{
			"cluster.tls cert_file",
			func(c *Config) { c.Cluster.TLS.CertFile = "/etc/bouine/cert.pem" },
			"cluster.tls",
		},
		{
			"near_cache enabled",
			func(c *Config) { c.Experimental.NearCache = &NearCacheConfig{Enabled: true, Routes: []string{"r0"}} },
			"experimental.near_cache.enabled",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := validBase()
			cfg.Listen.Cluster = ":8443"
			cfg.Cluster.Mode = ClusterModeEventual
			tc.mut(&cfg)

			require.NoError(t, cfg.Validate(), "warnings must not fail validation")
			require.Len(t, cfg.Warnings, 1, "expected exactly one warning, got %v", cfg.Warnings)
			assert.Equal(t, tc.wantPath, cfg.Warnings[0].Path)
			assert.Contains(t, cfg.Warnings[0].Message, "eventual")
		})
	}
}

// TestValidateModeCompatibility_SingleNodeWarns pins that strong-mode-only
// options set without a cluster listener also produce warnings.
func TestValidateModeCompatibility_SingleNodeWarns(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		mut      func(*Config)
		wantPath string
	}{
		{
			"hop_limit",
			func(c *Config) { c.Cluster.HopLimit = 3 },
			"cluster.hop_limit",
		},
		{
			"peer_fetch_concurrency",
			func(c *Config) { c.Cluster.PeerFetchConcurrency = 32 },
			"cluster.peer_fetch_concurrency",
		},
		{
			"near_cache enabled",
			func(c *Config) { c.Experimental.NearCache = &NearCacheConfig{Enabled: true, Routes: []string{"r0"}} },
			"experimental.near_cache.enabled",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := validBase()
			// No Listen.Cluster set — single-node mode.
			tc.mut(&cfg)

			require.NoError(t, cfg.Validate())
			require.Len(t, cfg.Warnings, 1, "expected exactly one warning, got %v", cfg.Warnings)
			assert.Equal(t, tc.wantPath, cfg.Warnings[0].Path)
			assert.Contains(t, cfg.Warnings[0].Message, "single-node")
		})
	}
}

// TestValidateModeCompatibility_MultipleWarnings pins that setting several
// inert options at once produces one warning per option.
func TestValidateModeCompatibility_MultipleWarnings(t *testing.T) {
	t.Parallel()
	cfg := validBase()
	cfg.Listen.Cluster = ":8443"
	cfg.Cluster.Mode = ClusterModeEventual
	cfg.Cluster.HopLimit = 3
	cfg.Cluster.PeerFetchConcurrency = 32
	cfg.Cluster.PeerMaxConnsPerHost = 8

	require.NoError(t, cfg.Validate())
	require.Len(t, cfg.Warnings, 3, "expected one warning per inert option, got %v", cfg.Warnings)

	paths := make([]string, len(cfg.Warnings))
	for i, w := range cfg.Warnings {
		paths[i] = w.Path
	}
	assert.Contains(t, paths, "cluster.hop_limit")
	assert.Contains(t, paths, "cluster.peer_fetch_concurrency")
	assert.Contains(t, paths, "cluster.peer_max_conns_per_host")
}

// TestValidateModeCompatibility_DisabledNearCacheNoWarning pins that a
// near_cache block that is present but not enabled produces no warning.
func TestValidateModeCompatibility_DisabledNearCacheNoWarning(t *testing.T) {
	t.Parallel()
	cfg := validBase()
	cfg.Listen.Cluster = ":8443"
	cfg.Cluster.Mode = ClusterModeEventual
	cfg.Experimental.NearCache = &NearCacheConfig{Enabled: false, Routes: []string{"r0"}}

	require.NoError(t, cfg.Validate())
	assert.Empty(t, cfg.Warnings, "a disabled near_cache block must not warn")
}

// TestValidateModeCompatibility_TCPFastOpenFalseNoWarning pins that an
// explicit peer_tcp_fast_open=false produces no warning.
func TestValidateModeCompatibility_TCPFastOpenFalseNoWarning(t *testing.T) {
	t.Parallel()
	cfg := validBase()
	cfg.Listen.Cluster = ":8443"
	cfg.Cluster.Mode = ClusterModeEventual
	b := false
	cfg.Cluster.PeerTCPFastOpen = &b

	require.NoError(t, cfg.Validate())
	assert.Empty(t, cfg.Warnings, "peer_tcp_fast_open=false must not warn")
}

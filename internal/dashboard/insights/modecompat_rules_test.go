package insights

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/config"
)

func modeCompatData(mode config.ClusterMode, clusterListener string, mut func(*config.Config)) InsightData {
	cfg := &config.Config{
		Listen:  config.Listen{Admin: ":9000", Cluster: clusterListener},
		Cluster: config.Cluster{Mode: mode},
	}
	if mut != nil {
		mut(cfg)
	}
	return InsightData{Config: cfg}
}

// TestRule_ClusterStrongOnlyOptions_NoEffect pins that every strong-mode-only
// option fires a dashboard insight when the cluster is not in strong mode.
func TestRule_ClusterStrongOnlyOptions_NoEffect(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		rule     ruleFunc
		mut      func(*config.Config)
		wantID   string
		wantFire bool
	}{
		{
			name:     "hop_limit fires in eventual",
			rule:     ruleClusterHopLimitNoEffect,
			mut:      func(c *config.Config) { c.Cluster.HopLimit = 3 },
			wantID:   "cluster-hoplimit-no-effect",
			wantFire: true,
		},
		{
			name:     "hop_limit silent in strong",
			rule:     ruleClusterHopLimitNoEffect,
			mut:      func(c *config.Config) { c.Cluster.HopLimit = 3 },
			wantFire: false,
		},
		{
			name:     "peer_fetch_concurrency fires in eventual",
			rule:     ruleClusterPeerFetchConcurrencyNoEffect,
			mut:      func(c *config.Config) { c.Cluster.PeerFetchConcurrency = 32 },
			wantID:   "cluster-peer-fetch-concurrency-no-effect",
			wantFire: true,
		},
		{
			name:     "peer_fetch_concurrency silent in strong",
			rule:     ruleClusterPeerFetchConcurrencyNoEffect,
			mut:      func(c *config.Config) { c.Cluster.PeerFetchConcurrency = 32 },
			wantFire: false,
		},
		{
			name:     "peer_max_conns fires in eventual",
			rule:     ruleClusterPeerMaxConnsNoEffect,
			mut:      func(c *config.Config) { c.Cluster.PeerMaxConnsPerHost = 8 },
			wantID:   "cluster-peer-max-conns-no-effect",
			wantFire: true,
		},
		{
			name:     "peer_max_idle_conn fires in eventual",
			rule:     ruleClusterPeerIdleConnNoEffect,
			mut:      func(c *config.Config) { c.Cluster.PeerMaxIdleConnDuration = 60 * time.Second },
			wantID:   "cluster-peer-idle-conn-no-effect",
			wantFire: true,
		},
		{
			name:     "peer_tcp_fast_open fires in eventual",
			rule:     ruleClusterPeerTCPFastOpenNoEffect,
			mut:      func(c *config.Config) { b := true; c.Cluster.PeerTCPFastOpen = &b },
			wantID:   "cluster-peer-tcp-fast-open-no-effect",
			wantFire: true,
		},
		{
			name:     "peer_tcp_fast_open false is silent",
			rule:     ruleClusterPeerTCPFastOpenNoEffect,
			mut:      func(c *config.Config) { b := false; c.Cluster.PeerTCPFastOpen = &b },
			wantFire: false,
		},
		{
			name:     "cluster.tls fires in eventual",
			rule:     ruleClusterTLSNoEffect,
			mut:      func(c *config.Config) { c.Cluster.TLS.CABundle = "/etc/bouine/ca.pem" },
			wantID:   "cluster-tls-no-effect",
			wantFire: true,
		},
		{
			name:     "near_cache fires in eventual",
			rule:     ruleNearCacheNotStrong,
			mut:      func(c *config.Config) { c.Experimental.NearCache = &config.NearCacheConfig{Enabled: true} },
			wantID:   "near-cache-not-strong-mode",
			wantFire: true,
		},
		{
			name:     "near_cache disabled is silent",
			rule:     ruleNearCacheNotStrong,
			mut:      func(c *config.Config) { c.Experimental.NearCache = &config.NearCacheConfig{Enabled: false} },
			wantFire: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mode := config.ClusterModeEventual
			if !tc.wantFire {
				mode = config.ClusterModeStrong
			}
			data := modeCompatData(mode, ":8443", tc.mut)
			ins := tc.rule(data)
			if tc.wantFire {
				require.NotNil(t, ins, "expected insight to fire")
				assert.Equal(t, tc.wantID, ins.ID)
				assert.Equal(t, SeverityMed, ins.Severity)
				assert.Equal(t, CategoryCluster, ins.Category)
			} else {
				assert.Nil(t, ins, "expected insight to be silent")
			}
		})
	}
}

// TestRule_ClusterStrongOnlyOptions_SingleNode pins that strong-mode-only
// options also fire insights in single-node mode (no cluster listener).
func TestRule_ClusterStrongOnlyOptions_SingleNode(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		rule   ruleFunc
		mut    func(*config.Config)
		wantID string
	}{
		{
			name:   "peer_fetch_concurrency fires in single-node",
			rule:   ruleClusterPeerFetchConcurrencyNoEffect,
			mut:    func(c *config.Config) { c.Cluster.PeerFetchConcurrency = 32 },
			wantID: "cluster-peer-fetch-concurrency-no-effect",
		},
		{
			name:   "near_cache fires in single-node",
			rule:   ruleNearCacheNotStrong,
			mut:    func(c *config.Config) { c.Experimental.NearCache = &config.NearCacheConfig{Enabled: true} },
			wantID: "near-cache-not-strong-mode",
		},
		{
			name:   "cluster.tls fires in single-node",
			rule:   ruleClusterTLSNoEffect,
			mut:    func(c *config.Config) { c.Cluster.TLS.CABundle = "/etc/bouine/ca.pem" },
			wantID: "cluster-tls-no-effect",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// Single-node: no cluster listener, mode defaults to strong.
			data := modeCompatData(config.ClusterModeStrong, "", tc.mut)
			ins := tc.rule(data)
			require.NotNil(t, ins, "expected insight to fire in single-node mode")
			assert.Equal(t, tc.wantID, ins.ID)
			assert.Contains(t, ins.Title, "single-node")
		})
	}
}

// Package reportfixture serves representative admin API documents
// (status, explain) shared by the command tests and the CLI tree tests
// that stub those endpoints.
package reportfixture

import (
	"github.com/bouine-cache/bouine/pkg/client"
)

// Report returns a representative /v1/status document covering all
// five sections.
func Report() client.StatusReport {
	return client.StatusReport{
		Node: client.StatusNode{Name: "bouine-0", Version: "v0.6.0", StartedAt: "2026-10-24T10:00:00Z", UptimeSec: 3661, Ready: true},
		Cache: client.StatusCache{
			Hits: 80, Misses: 20, HitRatio: 0.8, Evictions: 4,
			Hot:  client.StatusTier{Entries: 12, Bytes: 2048, MaxBytes: 8192},
			Warm: client.StatusTier{Entries: 30, Bytes: 4096, MaxBytes: 16384, DiskBytes: 8192},
		},
		Origins: []client.StatusPool{{
			Name: "api",
			Targets: []client.StatusTarget{
				{Addr: "10.0.0.1:80", Healthy: true, AdminOverride: "none", ProbeSuccesses: 3},
				{Addr: "10.0.0.2:80", Healthy: false, PassiveErrors: 3, ConsecutiveErrors: 3, LastChange: "2026-10-23T09:00:00Z"},
			},
		}},
		Cluster: client.StatusCluster{
			Peers:     []client.StatusPeer{{Name: "bouine-0", Version: "v0.6.0", Requests: 100, Hits: 80, Misses: 20}},
			PeerFetch: client.StatusPeerFetch{Hits: 9, Misses: 1, HopLimitHits: 0, AvgLatencyMs: 1.5},
		},
		Insights: []client.StatusInsight{{ID: "cache-low-hit-rate", Severity: "high", Title: "Hit rate is low", Action: "Raise TTLs"}},
	}
}

// Docs returns the pinned decision cases from issue #814 as wire
// documents. The renderer consumes the document only — no clock — so
// every case's bytes are deterministic.
func Docs() map[string]*client.ExplainResult {
	hit := &client.ExplainResult{
		Verdict: "hit", CacheResult: "HIT",
		Key: client.ExplainKey{Hex: "9f3ab41c77e2d5a8", Derivation: []client.ExplainKeyStep{
			{Step: "host", Value: "shop.example.com"},
			{Step: "path", Value: "/assets/app.4f2c.js"},
			{Step: "query", Value: "v=4"},
		}},
		Route:     client.ExplainRoute{Name: "static", Pool: "origins-static"},
		Cacheable: client.ExplainCacheability{Verdict: "cacheable", Directives: "public, max-age=86400"},
		TTL: client.ExplainTTL{
			Verdict: "fresh", FreshFor: "21h13m0s", Age: "2h47m0s",
			Lifetime: "24h0m0s", SWR: "5m0s", SIE: "30m0s",
			ExpiresAt: "2026-10-26T04:03:11Z",
		},
		Stored:  client.ExplainStored{Present: true, Tier: "hot", SizeBytes: 86118},
		Cluster: client.ExplainCluster{OwnerPeer: "bouine-2 (10.0.0.2:9010)"},
	}
	stale := &client.ExplainResult{
		Verdict: "stale-hit", CacheResult: "STALE",
		Key:   client.ExplainKey{Hex: "1c6e09b3a4d2f877"},
		Route: client.ExplainRoute{Name: "api", Pool: "origins-api"},
		TTL: client.ExplainTTL{
			Verdict: "stale-swr", FreshFor: "2m48s0s", Age: "3m12s0s",
			Lifetime: "1m0s", SWR: "5m0s", ExpiresAt: "2026-10-25T06:17:00Z",
		},
		Stored:  client.ExplainStored{Present: true, Tier: "warm", SizeBytes: 12390},
		Cluster: client.ExplainCluster{Local: true},
	}
	expired := &client.ExplainResult{
		Verdict: "miss", CacheResult: "MISS", Reason: "expired",
		Key:   client.ExplainKey{Hex: "7b0d5c92e1f4a833"},
		Route: client.ExplainRoute{Name: "api", Pool: "origins-api"},
		TTL: client.ExplainTTL{
			Verdict: "dead", Age: "1m45s0s", Lifetime: "1m0s",
			ExpiresAt: "2026-10-25T06:16:00Z",
		},
		Stored:  client.ExplainStored{Present: true, Tier: "warm", SizeBytes: 3277},
		Cluster: client.ExplainCluster{OwnerPeer: "bouine-2 (10.0.0.2:9010)"},
	}
	banned := &client.ExplainResult{
		Verdict: "miss", CacheResult: "MISS", Reason: "banned",
		Key:   client.ExplainKey{Hex: "6b2d9a0e5c7f1a3b"},
		Route: client.ExplainRoute{Name: "shop", Pool: "origins-shop"},
		TTL: client.ExplainTTL{
			Verdict: "fresh", FreshFor: "48m0s", Age: "12m0s", Lifetime: "1h0m0s",
			ExpiresAt: "2026-10-25T07:04:00Z",
		},
		Stored: client.ExplainStored{Present: true, Tier: "hot", SizeBytes: 131328},
		Bans: []client.ExplainBan{{
			PathRegex: "^/p/products/42", CreatedAt: "2026-10-25T05:54:00Z",
			ExpiresAt: "2026-10-26T05:54:00Z",
		}},
		Cluster: client.ExplainCluster{OwnerPeer: "bouine-3 (10.0.0.3:9010)"},
	}
	variantAbsent := &client.ExplainResult{
		Verdict: "miss", CacheResult: "MISS", Reason: "variant-absent",
		Key:   client.ExplainKey{Hex: "4e8f1a2b7c3d9e6f"},
		Route: client.ExplainRoute{Name: "images", Pool: "origins-img"},
		Variant: client.ExplainVariant{
			Vary: "Accept-Encoding", RequestBucket: "br", RequestKeyHex: "abc12345",
			StoredVariants: []client.ExplainStoredVariant{
				{KeyHex: "11111111", Bucket: "gzip", Tier: "warm", Fresh: true, Age: "3h12m0s", Lifetime: "168h0m0s"},
			},
		},
		TTL:     client.ExplainTTL{},
		Stored:  client.ExplainStored{Present: false},
		Cluster: client.ExplainCluster{OwnerPeer: "bouine-2 (10.0.0.2:9010)"},
	}
	return map[string]*client.ExplainResult{
		"hit": hit, "stale": stale, "expired": expired,
		"banned": banned, "variant-absent": variantAbsent,
	}
}

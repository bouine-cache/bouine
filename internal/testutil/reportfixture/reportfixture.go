// Package reportfixture serves representative admin API documents
// (status, explain) shared by the command tests and the CLI tree tests
// that stub those endpoints.
package reportfixture

import (
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// Report returns a representative /v1/status document covering all
// five sections.
func Report() bouineapi.StatusReport {
	return bouineapi.StatusReport{
		Node: bouineapi.StatusNode{Name: "bouine-0", Version: "v0.6.0", StartedAt: "2026-10-24T10:00:00Z", UptimeSec: 3661, Ready: true},
		Cache: bouineapi.StatusCache{
			Hits: 80, Misses: 20, HitRatio: 0.8, Evictions: 4,
			Hot:  bouineapi.StatusTier{Entries: 12, Bytes: 2048, MaxBytes: 8192},
			Warm: bouineapi.StatusTier{Entries: 30, Bytes: 4096, MaxBytes: 16384, DiskBytes: 8192},
		},
		Origins: []bouineapi.StatusPool{{
			Name: "api",
			Targets: []bouineapi.StatusTarget{
				{Addr: "10.0.0.1:80", Healthy: true, AdminOverride: "none", ProbeSuccesses: 3},
				{Addr: "10.0.0.2:80", Healthy: false, PassiveErrors: 3, ConsecutiveErrors: 3, LastChange: "2026-10-23T09:00:00Z"},
			},
		}},
		Cluster: bouineapi.StatusCluster{
			Peers:     []bouineapi.StatusPeer{{Name: "bouine-0", Version: "v0.6.0", Requests: 100, Hits: 80, Misses: 20}},
			PeerFetch: bouineapi.StatusPeerFetch{Hits: 9, Misses: 1, HopLimitHits: 0, AvgLatencyMs: 1.5},
		},
		Insights: []bouineapi.StatusInsight{{ID: "cache-low-hit-rate", Severity: "high", Title: "Hit rate is low", Action: "Raise TTLs"}},
	}
}

// Docs returns the pinned decision cases from issue #814 as wire
// documents. The renderer consumes the document only — no clock — so
// every case's bytes are deterministic.
func Docs() map[string]*bouineapi.ExplainResult {
	hit := &bouineapi.ExplainResult{
		Verdict: "hit", CacheResult: "HIT",
		Key: bouineapi.ExplainKey{Hex: "9f3ab41c77e2d5a8", Derivation: []bouineapi.ExplainKeyStep{
			{Step: "host", Value: "shop.example.com"},
			{Step: "path", Value: "/assets/app.4f2c.js"},
			{Step: "query", Value: "v=4"},
		}},
		Route:     bouineapi.ExplainRoute{Name: "static", Pool: "origins-static"},
		Cacheable: bouineapi.ExplainCacheability{Verdict: "cacheable", Directives: "public, max-age=86400"},
		TTL: bouineapi.ExplainTTL{
			Verdict: "fresh", FreshFor: "21h13m0s", Age: "2h47m0s",
			Lifetime: "24h0m0s", SWR: "5m0s", SIE: "30m0s",
			ExpiresAt: "2026-10-26T04:03:11Z",
		},
		Stored:  bouineapi.ExplainStored{Present: true, Tier: "hot", SizeBytes: 86118},
		Cluster: bouineapi.ExplainCluster{OwnerPeer: "bouine-2 (10.0.0.2:9010)"},
	}
	stale := &bouineapi.ExplainResult{
		Verdict: "stale-hit", CacheResult: "STALE",
		Key:   bouineapi.ExplainKey{Hex: "1c6e09b3a4d2f877"},
		Route: bouineapi.ExplainRoute{Name: "api", Pool: "origins-api"},
		TTL: bouineapi.ExplainTTL{
			Verdict: "stale-swr", FreshFor: "2m48s0s", Age: "3m12s0s",
			Lifetime: "1m0s", SWR: "5m0s", ExpiresAt: "2026-10-25T06:17:00Z",
		},
		Stored:  bouineapi.ExplainStored{Present: true, Tier: "warm", SizeBytes: 12390},
		Cluster: bouineapi.ExplainCluster{Local: true},
	}
	expired := &bouineapi.ExplainResult{
		Verdict: "miss", CacheResult: "MISS", Reason: "expired",
		Key:   bouineapi.ExplainKey{Hex: "7b0d5c92e1f4a833"},
		Route: bouineapi.ExplainRoute{Name: "api", Pool: "origins-api"},
		TTL: bouineapi.ExplainTTL{
			Verdict: "dead", Age: "1m45s0s", Lifetime: "1m0s",
			ExpiresAt: "2026-10-25T06:16:00Z",
		},
		Stored:  bouineapi.ExplainStored{Present: true, Tier: "warm", SizeBytes: 3277},
		Cluster: bouineapi.ExplainCluster{OwnerPeer: "bouine-2 (10.0.0.2:9010)"},
	}
	banned := &bouineapi.ExplainResult{
		Verdict: "miss", CacheResult: "MISS", Reason: "banned",
		Key:   bouineapi.ExplainKey{Hex: "6b2d9a0e5c7f1a3b"},
		Route: bouineapi.ExplainRoute{Name: "shop", Pool: "origins-shop"},
		TTL: bouineapi.ExplainTTL{
			Verdict: "fresh", FreshFor: "48m0s", Age: "12m0s", Lifetime: "1h0m0s",
			ExpiresAt: "2026-10-25T07:04:00Z",
		},
		Stored: bouineapi.ExplainStored{Present: true, Tier: "hot", SizeBytes: 131328},
		Bans: []bouineapi.ExplainBan{{
			PathRegex: "^/p/products/42", CreatedAt: "2026-10-25T05:54:00Z",
			ExpiresAt: "2026-10-26T05:54:00Z",
		}},
		Cluster: bouineapi.ExplainCluster{OwnerPeer: "bouine-3 (10.0.0.3:9010)"},
	}
	variantAbsent := &bouineapi.ExplainResult{
		Verdict: "miss", CacheResult: "MISS", Reason: "variant-absent",
		Key:   bouineapi.ExplainKey{Hex: "4e8f1a2b7c3d9e6f"},
		Route: bouineapi.ExplainRoute{Name: "images", Pool: "origins-img"},
		Variant: bouineapi.ExplainVariant{
			Vary: "Accept-Encoding", RequestBucket: "br", RequestKeyHex: "abc12345",
			StoredVariants: []bouineapi.ExplainStoredVariant{
				{KeyHex: "11111111", Bucket: "gzip", Tier: "warm", Fresh: true, Age: "3h12m0s", Lifetime: "168h0m0s"},
			},
		},
		TTL:     bouineapi.ExplainTTL{},
		Stored:  bouineapi.ExplainStored{Present: false},
		Cluster: bouineapi.ExplainCluster{OwnerPeer: "bouine-2 (10.0.0.2:9010)"},
	}
	return map[string]*bouineapi.ExplainResult{
		"hit": hit, "stale": stale, "expired": expired,
		"banned": banned, "variant-absent": variantAbsent,
	}
}

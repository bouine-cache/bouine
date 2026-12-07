package cache

import (
	"testing"

	"github.com/bouine-cache/bouine/pkg/api"
)

// Gate benchmarks for the query path of the primary-key build — the
// composition seam that regressed unnoticed before it was gated
// (the query-present key build had no BenchmarkGate_* entry; only the
// query-less hit gates existed). buildKeyFromRaw is the string-native
// H1 hit-path builder: zero allocations expected with or without a
// policy, query present or not.

// BenchmarkGate_KeyBuild_QueryNoPolicy: nil policy, 4-param query —
// the default hot shape.
func BenchmarkGate_KeyBuild_QueryNoPolicy(b *testing.B) {
	req := &api.RawRequest{
		Method: "GET",
		Path:   "/page",
		Host:   "example.com",
		Query:  "b=2&a=1&c=3&d=4",
		Scheme: "http",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_ = buildKeyFromRaw(req, nil)
	}
}

// BenchmarkGate_KeyBuild_QueryPolicy: every query gate active
// (blocklist, prefixes, strip-empty, dedup) over a query that
// exercises the composed per-name rules — empty-first duplicate,
// prefix-stripped tracker, plain survivor.
func BenchmarkGate_KeyBuild_QueryPolicy(b *testing.B) {
	policy := NewKeyPolicy(
		map[string]bool{"tracker": true},
		nil,
		nil,
		[]string{"utm_", "fbclid"},
		true, true,
		nil,
		false,
	)
	req := &api.RawRequest{
		Method: "GET",
		Path:   "/page",
		Host:   "example.com",
		Query:  "a=&a=1&b=2&utm_source=x&c=3&a=4&tracker=t&d=",
		Scheme: "http",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		_ = buildKeyFromRaw(req, policy)
	}
}

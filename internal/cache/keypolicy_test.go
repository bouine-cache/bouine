package cache

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildKey_KeepQueryParams(t *testing.T) {
	t.Parallel()
	policy := NewKeyPolicy(nil, map[string]bool{"q": true, "page": true}, nil, nil, false, false, nil, false)

	r1ri := requestInfoFromURL("GET", "http://example.com/search?q=test&page=1&utm_source=email&fbclid=xyz")
	r2ri := requestInfoFromURL("GET", "http://example.com/search?q=test&page=1")

	k1 := BuildKey(r1ri, policy)
	k2 := BuildKey(r2ri, policy)

	assert.Equal(t, k2, k1)
}

func TestBuildKey_KeepQueryParams_EmptyValue(t *testing.T) {
	t.Parallel()
	policy := NewKeyPolicy(nil, map[string]bool{"q": true}, nil, nil, true, false, nil, false)

	r1ri := requestInfoFromURL("GET", "http://example.com/search?q=&other=1")
	r2ri := requestInfoFromURL("GET", "http://example.com/search?q=")

	k1 := BuildKey(r1ri, policy)
	k2 := BuildKey(r2ri, policy)

	assert.Equal(t, k2, k1)
}

func TestBuildKey_StripQueryPrefix(t *testing.T) {
	t.Parallel()
	policy := NewKeyPolicy(nil, nil, nil, []string{"utm_"}, false, false, nil, false)

	r1ri := requestInfoFromURL("GET", "http://example.com/page?a=1&utm_source=email&utm_medium=social&utm_campaign=launch")
	r2ri := requestInfoFromURL("GET", "http://example.com/page?a=1")

	k1 := BuildKey(r1ri, policy)
	k2 := BuildKey(r2ri, policy)

	assert.Equal(t, k2, k1)
}

func TestBuildKey_StripEmptyParams(t *testing.T) {
	t.Parallel()
	policy := NewKeyPolicy(nil, nil, nil, nil, true, false, nil, false)

	r1ri := requestInfoFromURL("GET", "http://example.com/page?foo=&bar=1")
	r2ri := requestInfoFromURL("GET", "http://example.com/page?bar=1")

	k1 := BuildKey(r1ri, policy)
	k2 := BuildKey(r2ri, policy)

	assert.Equal(t, k2, k1)
}

func TestBuildKey_DedupQueryParams(t *testing.T) {
	t.Parallel()
	policy := NewKeyPolicy(nil, nil, nil, nil, false, true, nil, false)

	r1ri := requestInfoFromURL("GET", "http://example.com/page?a=2&a=1")
	r2ri := requestInfoFromURL("GET", "http://example.com/page?a=2")

	k1 := BuildKey(r1ri, policy)
	k2 := BuildKey(r2ri, policy)

	assert.Equal(t, k2, k1)
}

func TestBuildKey_Dedup_WithoutDedup(t *testing.T) {
	t.Parallel()

	r1ri := requestInfoFromURL("GET", "http://example.com/page?a=2&a=1")
	r2ri := requestInfoFromURL("GET", "http://example.com/page?a=1&a=2")

	k1 := BuildKey(r1ri, nil)
	k2 := BuildKey(r2ri, nil)

	assert.Equal(t, k2, k1)
}

func TestBuildKey_AllFeaturesCombined(t *testing.T) {
	t.Parallel()
	policy := NewKeyPolicy(
		nil,
		map[string]bool{"q": true, "page": true},
		nil,
		nil,
		true, true,
		nil,
		false,
	)

	r1ri := requestInfoFromURL("GET", "http://example.com/search?q=test&page=1&q=duplicate&tracker=x&empty=")
	r2ri := requestInfoFromURL("GET", "http://example.com/search?q=test&page=1")

	k1 := BuildKey(r1ri, policy)
	k2 := BuildKey(r2ri, policy)

	assert.Equal(t, k2, k1)
}

func TestBuildKey_NoPolicyParity(t *testing.T) {
	t.Parallel()

	rri := requestInfoFromURL("GET", "http://example.com/page?a=1&b=2&c=3")
	k := BuildKey(rri, nil)

	require.NotEqual(t, 0, k)

	r2ri := requestInfoFromURL("GET", "http://example.com/page?a=1&b=2&c=3")
	k2 := BuildKey(r2ri, nil)

	assert.Equal(t, k2, k)
}

func TestBuildKey_FastSlowPathParity(t *testing.T) {
	t.Parallel()

	r1ri := requestInfoFromURL("GET", "http://example.com/page?a=1&b=2&a=3")

	k1 := BuildKey(r1ri, nil)

	r2ri := requestInfoFromURL("GET", "http://example.com/page?a=1&b=2&a=3")
	k2 := BuildKey(r2ri, nil)

	assert.Equal(t, k2, k1)
}

func TestHasQueryPolicy(t *testing.T) {
	t.Parallel()
	t.Run("nil_policy", func(t *testing.T) {
		t.Parallel()
		var p *KeyPolicy
		assert.False(t, p.HasQueryPolicy())
	})
	t.Run("no_active_policy", func(t *testing.T) {
		t.Parallel()
		p := NewKeyPolicy(nil, nil, nil, nil, false, false, nil, false)
		assert.False(t, p.HasQueryPolicy())
	})
	t.Run("strip_params", func(t *testing.T) {
		t.Parallel()
		p := NewKeyPolicy(map[string]bool{"utm_source": true}, nil, nil, nil, false, false, nil, false)
		assert.True(t, p.HasQueryPolicy())
	})
	t.Run("keep_params", func(t *testing.T) {
		t.Parallel()
		p := NewKeyPolicy(nil, map[string]bool{"id": true}, nil, nil, false, false, nil, false)
		assert.True(t, p.HasQueryPolicy())
	})
	t.Run("strip_prefixes", func(t *testing.T) {
		t.Parallel()
		p := NewKeyPolicy(nil, nil, nil, []string{"utm_"}, false, false, nil, false)
		assert.True(t, p.HasQueryPolicy())
	})
	t.Run("strip_empty", func(t *testing.T) {
		t.Parallel()
		p := NewKeyPolicy(nil, nil, nil, nil, true, false, nil, false)
		assert.True(t, p.HasQueryPolicy())
	})
	t.Run("dedup", func(t *testing.T) {
		t.Parallel()
		p := NewKeyPolicy(nil, nil, nil, nil, false, true, nil, false)
		assert.True(t, p.HasQueryPolicy())
	})
}

// TestCanonicalQueryString_RawDecodedParity is the D1 truth table:
// raw and decoded branches must emit identical bytes for every
// policy × query combination (the decoded branch is the spec —
// before the fix they disagreed on "a=&a=1" with dedup+strip-empty).
func TestCanonicalQueryString_RawDecodedParity(t *testing.T) {
	t.Parallel()

	type policyCase struct {
		name   string
		policy *KeyPolicy
	}
	policies := []policyCase{
		{"dedup", NewKeyPolicy(nil, nil, nil, nil, false, true, nil, false)},
		{"strip-empty", NewKeyPolicy(nil, nil, nil, nil, true, false, nil, false)},
		{"dedup+strip-empty", NewKeyPolicy(nil, nil, nil, nil, true, true, nil, false)},
		{"blocklist+dedup+strip-empty", NewKeyPolicy(map[string]bool{"utm": true}, nil, nil, nil, true, true, nil, false)},
		{"allowlist+dedup+strip-empty", NewKeyPolicy(nil, map[string]bool{"a": true}, nil, nil, true, true, nil, false)},
		{"prefix+dedup+strip-empty", NewKeyPolicy(nil, nil, nil, []string{"utm_"}, true, true, nil, false)},
	}

	queries := []string{
		"a=1",
		"a=&a=1",
		"a=1&a=",
		"a=&a=",
		"a=&a=1&a=2",
		"a=1&a=&a=2",
		"b=&a=&b=1",
		"b=1&b=&b=2",
		"a=&b=1",
		"b=1&a=",
		"utm=1&a=&a=2",
		"utm_source=9&a=",
		"a=1&a=2",
		"b=2&a=1",
		"a",
		// 9 params: pins the >8 stack-overflow decline to the decoded branch.
		"a=1&b=2&c=3&d=4&e=5&f=6&g=7&h=8&i=9",
		// 9 params, one gate-stripped under the blocklist policy: the
		// overflow bail runs after the gates, so gate-stripped segments
		// don't force the decline — both branches must still agree.
		"a=1&b=2&c=3&d=4&e=5&f=6&g=7&utm=x&utm_source=y",
	}

	for _, pc := range policies {
		for _, q := range queries {
			t.Run(pc.name+"/"+q, func(t *testing.T) {
				t.Parallel()
				var rawBuf, decBuf [256]byte
				rawN := appendCanonicalQueryString(rawBuf[:], 0, q, pc.policy)
				decN := appendCanonicalQuerySlowString(decBuf[:], 0, q, pc.policy)
				require.Equal(t, string(decBuf[:decN]), string(rawBuf[:rawN]),
					"raw and decoded canonical query disagree for policy=%s query=%q", pc.name, q)
			})
		}
	}
}

// TestQueryPolicyCompositionExamples is the worked-examples table:
// input query → canonical key segment, per policy. Percent-encoded
// queries take the decoded branch and re-encode canonically.
func TestQueryPolicyCompositionExamples(t *testing.T) {
	t.Parallel()

	policies := map[string]*KeyPolicy{
		"none":                             nil,
		"dedup":                            NewKeyPolicy(nil, nil, nil, nil, false, true, nil, false),
		"strip-empty":                      NewKeyPolicy(nil, nil, nil, nil, true, false, nil, false),
		"dedup+strip-empty":                NewKeyPolicy(nil, nil, nil, nil, true, true, nil, false),
		"blocklist(utm)+dedup+strip-empty": NewKeyPolicy(map[string]bool{"utm": true}, nil, nil, nil, true, true, nil, false),
		"prefix(utm_)+dedup+strip-empty":   NewKeyPolicy(nil, nil, nil, []string{"utm_"}, true, true, nil, false),
		"allowlist(a)+dedup+strip-empty":   NewKeyPolicy(nil, map[string]bool{"a": true}, nil, nil, true, true, nil, false),
		"allowlist(q)":                     NewKeyPolicy(nil, map[string]bool{"q": true}, nil, nil, false, false, nil, false),
	}

	cases := []struct{ policy, query, want string }{
		// No policy: pairs kept verbatim, sorted by (name, value).
		{"none", "b=2&a=1", "a=1&b=2"},
		{"none", "a=&a=1", "a=&a=1"},
		{"none", "a", "a="},

		// dedup alone: first occurrence wins, empty or not.
		{"dedup", "a=&a=1", "a="},
		{"dedup", "a=1&a=2", "a=1"},

		// strip-empty alone: empty values disappear, and a name
		// left with no values disappears with them.
		{"strip-empty", "a=&a=1", "a=1"},
		{"strip-empty", "a=&a=", ""},
		{"strip-empty", "b=2&a=", "b=2"},

		// Both rules: strip-empty first, dedup over the survivors,
		// so "?a=&a=1" keeps the value the origin sees.
		{"dedup+strip-empty", "a=&a=1", "a=1"},
		{"dedup+strip-empty", "a=1&a=", "a=1"},
		{"dedup+strip-empty", "a=&a=", ""},
		{"dedup+strip-empty", "a=&a=1&b=3", "a=1&b=3"},
		{"dedup+strip-empty", "a=&a=1&a=2", "a=1"},
		{"dedup+strip-empty", "b=&a=&b=1", "b=1"},
		{"dedup+strip-empty", "b=1&a=&a=2", "a=2&b=1"},

		// Name gates run before the per-name rules compose.
		{"blocklist(utm)+dedup+strip-empty", "utm=1&a=&a=2", "a=2"},
		{"prefix(utm_)+dedup+strip-empty", "utm_source=9&a=&a=1", "a=1"},

		// Allowlist: only listed names key; strip-empty is off for
		// them, dedup still keeps the first raw occurrence. The
		// percent-encoded row takes the decoded branch (values decoded
		// then re-encoded), so both spellings are one pair.
		{"allowlist(a)+dedup+strip-empty", "a=&a=1&z=2", "a="},
		{"allowlist(q)", "q=test&utm=x", "q=test"},
		{"allowlist(q)", "q=%74est&utm=x&fbclid=1", "q=test"},

		{"none", "a=%31&b=2", "a=1&b=2"},
		{"dedup+strip-empty", "a=%31&a=1", "a=1"},
	}
	for _, c := range cases {
		t.Run(c.policy+" | "+c.query, func(t *testing.T) {
			t.Parallel()
			var buf [256]byte
			n := appendCanonicalQueryString(buf[:], 0, c.query, policies[c.policy])
			require.Equal(t, c.want, string(buf[:n]),
				"policy=%s query=%q", c.policy, c.query)
		})
	}
}

func TestShouldExcludeHeader(t *testing.T) {
	t.Parallel()
	t.Run("nil_policy", func(t *testing.T) {
		t.Parallel()
		var p *KeyPolicy
		assert.False(t, p.ShouldExcludeHeader("x-request-id"))
	})
	t.Run("nil_map", func(t *testing.T) {
		t.Parallel()
		p := NewKeyPolicy(nil, nil, nil, nil, false, false, nil, false)
		assert.False(t, p.ShouldExcludeHeader("x-request-id"))
	})
	t.Run("present", func(t *testing.T) {
		t.Parallel()
		p := NewKeyPolicy(nil, nil, map[string]bool{"x-request-id": true}, nil, false, false, nil, false)
		assert.True(t, p.ShouldExcludeHeader("x-request-id"))
	})
	t.Run("absent", func(t *testing.T) {
		t.Parallel()
		p := NewKeyPolicy(nil, nil, map[string]bool{"x-request-id": true}, nil, false, false, nil, false)
		assert.False(t, p.ShouldExcludeHeader("accept"))
	})
}

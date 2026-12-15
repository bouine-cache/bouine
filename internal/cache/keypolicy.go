package cache

import (
	"fmt"
	"sort"
	"strings"
)

// KeyPolicy encodes a route's cache key construction rules (query + Vary policy; path
// canonicalization is L1, not here). Built once, read-only on the hot path; lookups O(1)
// or O(params × prefixes).
type KeyPolicy struct {
	stripParams    map[string]bool // exact names to strip from query
	keepParams     map[string]bool // when non-nil, allowlist (only these participate)
	excludeHeaders map[string]bool // headers to exclude from Vary variant key
	// includeHeaders: include_headers allow-list (trim+lower+sort at construction), unioned
	// into the stored Vary at object-build time (effectiveVary).
	includeHeaders []string
	// includeJoined: pre-joined includeHeaders — the flight key need not re-join per cold miss.
	includeJoined string
	// derivedVary: the policy-determined Vary list (include_headers ∪ synthetic cookie fields),
	// pre-joined in effectiveVary's stored shape for the ADR-0071 peer paths. Recomputed by
	// computeDerivedVary at the two construction sites. Empty when the route keys no variants.
	derivedVary   string
	stripPrefixes []string // prefix patterns to strip, capped at 16
	// cookiePresence: cache.key.cookie_presence names (#768) — presence (never values) keys the
	// variant. Normalized like includeHeaders; identical across nodes (same hazard class).
	cookiePresence []string
	// cookieValues: cache.key.cookie_values names (#870) — VALUES key the variant (Cloudflare
	// cookie.include equivalent). Normalized like cookiePresence; identical across nodes.
	cookieValues []string
	stripEmpty   bool // strip params with empty values
	dedup        bool // keep first value (in request order) for duplicate params
	// excludeHost omits the host segment (cache.key.include_host: false); default keeps it.
	excludeHost bool
	// verbatimAE: false (default) buckets AE via encodingBucket (docs/architecture.md §3.3) and
	// rewrites the origin-bound token; true (encoding_policy: verbatim) keys and forwards the raw
	// sorted AE string. Must be identical across nodes or variants key differently (peer gates
	// fail safe — miss, never a wrong body).
	verbatimAE bool
}

// cookiePresenceField is the synthetic Vary field carrying the presence bits: not a header
// name (RFC 9110 §12.5.5), so an origin sending it adds only a never-present constant field —
// no functional collision possible.
const cookiePresenceField = "x-bouine-cookie-presence"

// cookieValuesField is the synthetic Vary field carrying the cookie-VALUE pairs (#870),
// reserved like cookiePresenceField — never a request-carried header name.
const cookieValuesField = "x-bouine-cookie-values"

// maxCookieValueNames mirrors config validation's cap (loader.go, 4) so the stackVals array
// cannot drift from it; a longer (only programmatic) list falls back to a heap slice.
const maxCookieValueNames = 4

// QuerySummary describes the query-param handling for admin reporting (bouine keys find,
// #816): "all" or the active filters. Nil policy reports "all"; admin path only.
func (p *KeyPolicy) QuerySummary() string {
	if p == nil {
		return "all"
	}
	var parts []string
	if n := len(p.keepParams); n > 0 {
		parts = append(parts, fmt.Sprintf("allow:%d", n))
	}
	if n := len(p.stripParams); n > 0 {
		parts = append(parts, fmt.Sprintf("strip:%d", n))
	}
	if n := len(p.stripPrefixes); n > 0 {
		parts = append(parts, fmt.Sprintf("strip-prefix:%d", n))
	}
	if p.stripEmpty {
		parts = append(parts, "strip-empty")
	}
	if p.dedup {
		parts = append(parts, "dedup")
	}
	if len(parts) == 0 {
		return "all"
	}
	return strings.Join(parts, ",")
}

// CookiePresenceVary returns the synthetic presence field for effectiveVary's union — same
// mechanism as include_headers. Empty when the route does not key on presence.
func (p *KeyPolicy) CookiePresenceVary() string {
	if p == nil || len(p.cookiePresence) == 0 {
		return ""
	}
	return cookiePresenceField
}

// hasCookiePresence reports presence keying. Nil-safe.
func (p *KeyPolicy) hasCookiePresence() bool {
	return p != nil && len(p.cookiePresence) > 0
}

// hasCookieValues reports value keying. Nil-safe.
func (p *KeyPolicy) hasCookieValues() bool {
	return p != nil && len(p.cookieValues) > 0
}

// hasCookieKeying reports any cookie keying (presence or values); the refresh registry, flight
// headers, and effectiveVary all gate on it — Cookie is saved/unioned exactly when it can join.
func (p *KeyPolicy) hasCookieKeying() bool {
	return p.hasCookiePresence() || p.hasCookieValues()
}

// CookieValuesVary returns the synthetic values field for effectiveVary's union — same
// mechanism as include_headers and the presence field. Empty when not value-keyed.
func (p *KeyPolicy) CookieValuesVary() string {
	if p == nil || len(p.cookieValues) == 0 {
		return ""
	}
	return cookieValuesField
}

// cookiePresenceValue reduces the Cookie value(s) to the presence-bit string: one char per
// listed name (sorted), "1" present / "0" absent — values never appear (#768: cardinality +
// PII). Positional over the sorted list, so deterministic across nodes and config order.
// The ≤16-byte result is the branch's only allocation; flag-off routes never take it.
func (p *KeyPolicy) cookiePresenceValue(cookieValue string) string {
	if !p.hasCookiePresence() || cookieValue == "" {
		return ""
	}
	bits := make([]byte, len(p.cookiePresence))
	for i := range bits {
		bits[i] = '0'
	}
	for pair := range strings.SplitSeq(cookieValue, ";") {
		name, _, _ := strings.Cut(pair, "=")
		n := len(name)
		for n > 0 && (name[n-1] == ' ' || name[n-1] == '\t') {
			n--
		}
		off := 0
		for off < n && (name[off] == ' ' || name[off] == '\t') {
			off++
		}
		token := name[off:n]
		if token == "" {
			continue
		}
		// Linear scan over the sorted-by-length list: ≤16 names; common cases short-circuit.
		for i, listed := range p.cookiePresence {
			if len(listed) == len(token) && asciiEqualFoldStrings(token, listed) {
				bits[i] = '1'
				break
			}
		}
	}
	return string(bits)
}

// cookieValuesValue reduces the Cookie value(s) to the "name=value" pair string positional
// over the sorted list, "; "-joined — deterministic, config-order independent. Canonicalization
// (ADR-0072): names case-insensitive, values OWS-trimmed (RFC 6265 §5.2), DQUOTEs kept;
// duplicate listed name → LAST occurrence wins (§5.4 — browsers send longer-path first);
// absent/empty cookie contributes the empty value (include_headers' absent semantics);
// no Cookie header → "". The "; " separator cannot be forged (§4.1 cookie-octet excludes
// ";" and ","). One allocation (the join); only value-keyed routes take this branch.
func (p *KeyPolicy) cookieValuesValue(cookieValue string) string {
	if !p.hasCookieValues() || cookieValue == "" {
		return ""
	}
	n := len(p.cookieValues)
	var stackVals [maxCookieValueNames]string
	var vals []string
	if n <= maxCookieValueNames {
		vals = stackVals[:n]
	} else {
		vals = make([]string, n)
	}
	for pair := range strings.SplitSeq(cookieValue, ";") {
		name, val, _ := strings.Cut(pair, "=")
		token := trimCookieOWS(name)
		if token == "" {
			continue
		}
		// Linear scan: ≤4 config-capped names; each pair matches at most one (no CI duplicates).
		for i, listed := range p.cookieValues {
			if len(listed) == len(token) && asciiEqualFoldStrings(token, listed) {
				// Last occurrence wins: overwrite without a check.
				vals[i] = trimCookieOWS(val)
				break
			}
		}
	}
	total := 0
	for i, listed := range p.cookieValues {
		total += len(listed) + 1 + len(vals[i]) + 2
	}
	total -= 2 // no separator after the last pair
	b := make([]byte, total)
	off := 0
	for i, listed := range p.cookieValues {
		if i > 0 {
			b[off] = ';'
			b[off+1] = ' '
			off += 2
		}
		off += copy(b[off:], listed)
		b[off] = '='
		off++
		off += copy(b[off:], vals[i])
	}
	return string(b)
}

// trimCookieOWS strips RFC 6265 §5.2 OWS (SP, HTAB) from a cookie name or value.
func trimCookieOWS(s string) string {
	start, end := 0, len(s)
	for start < end && (s[start] == ' ' || s[start] == '\t') {
		start++
	}
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}
	return s[start:end]
}

// stripName applies the name-level query gates (allowlist, blocklist, prefixes), zero-alloc.
// dedup/strip-empty stay out — they decide over a name's whole occurrence set in the scan;
// deciding per occurrence here is the D1 divergence ("a=&a=1" keyed differently per branch).
func (p *KeyPolicy) stripName(k string) bool {
	if p == nil {
		return false
	}
	if p.keepParams != nil && !p.keepParams[k] {
		return true
	}
	if p.stripParams != nil && p.stripParams[k] {
		return true
	}
	for i := range p.stripPrefixes {
		if strings.HasPrefix(k, p.stripPrefixes[i]) {
			return true
		}
	}
	return false
}

// shouldStripParamDecoded is the decoded-view strip decision — allowlist, blocklist, prefixes,
// then stripEmpty when every occurrence is empty — shared by the canonicalizer and the explain
// derivation (StrippedParamNames), so explain cannot drift from the stored key.
func (p *KeyPolicy) shouldStripParamDecoded(k string, values []string) bool {
	if p == nil {
		return false
	}
	if p.keepParams != nil && !p.keepParams[k] {
		return true
	}
	if p.stripParams != nil && p.stripParams[k] {
		return true
	}
	for i := range p.stripPrefixes {
		if strings.HasPrefix(k, p.stripPrefixes[i]) {
			return true
		}
	}
	if p.stripEmpty && p.keepParams == nil {
		for _, v := range values {
			if v != "" {
				return false
			}
		}
		return true
	}
	return false
}

// HasQueryPolicy reports whether any query-string policy is active.
func (p *KeyPolicy) HasQueryPolicy() bool {
	if p == nil {
		return false
	}
	return p.stripParams != nil || p.keepParams != nil ||
		len(p.stripPrefixes) > 0 || p.stripEmpty || p.dedup
}

// includeHostKey reports whether the primary key carries host; nil policy (admin purge paths)
// keeps host keyed, today's default.
func includeHostKey(p *KeyPolicy) bool {
	return p == nil || !p.excludeHost
}

// NewKeyPolicy constructs a KeyPolicy (maps pre-allocated, read-only). includeHeaders is
// trimmed/lowercased/sorted here — validation guarantees no duplicates, so the stored union is
// deterministic and effectiveVary can dedupe an origin-listed field. excludeHost carries
// include_host: false (inverted: true by default). Cookie lists come via WithCookiePresence/
// WithCookieValues (SetVerbatimAE's setter pattern) so existing call sites stay stable.
func NewKeyPolicy(stripParams, keepParams, excludeHeaders map[string]bool, stripPrefixes []string, stripEmpty, dedup bool, includeHeaders []string, excludeHost bool) *KeyPolicy {
	if len(includeHeaders) > 0 {
		lowered := make([]string, 0, len(includeHeaders))
		for _, h := range includeHeaders {
			if h = strings.TrimSpace(strings.ToLower(h)); h != "" {
				lowered = append(lowered, h)
			}
		}
		if len(lowered) == 0 {
			includeHeaders = nil
		} else {
			sort.Strings(lowered)
			includeHeaders = lowered
		}
	} else {
		includeHeaders = nil
	}
	p := &KeyPolicy{
		stripParams:    stripParams,
		keepParams:     keepParams,
		stripPrefixes:  stripPrefixes,
		stripEmpty:     stripEmpty,
		dedup:          dedup,
		excludeHeaders: excludeHeaders,
		includeHeaders: includeHeaders,
		includeJoined:  strings.Join(includeHeaders, ", "),
		excludeHost:    excludeHost,
	}
	p.computeDerivedVary()
	return p
}

// computeDerivedVary derives the derivedVary constant (ADR-0071) — include_headers ∪ synthetic
// cookie fields in effectiveVary's exact stored shape — so a correct derivation hashes to the
// stored variant keys byte-for-byte. Construction time only.
func (p *KeyPolicy) computeDerivedVary() {
	fields := make([]string, 0, len(p.includeHeaders)+len(p.cookiePresence)+len(p.cookieValues)+1)
	fields = append(fields, p.includeHeaders...)
	if p.hasCookiePresence() {
		fields = append(fields, cookiePresenceField)
	}
	if p.hasCookieValues() {
		fields = append(fields, cookieValuesField)
	}
	sort.Strings(fields)
	uniq := fields[:0]
	for i, f := range fields {
		if i == 0 || f != fields[i-1] {
			uniq = append(uniq, f)
		}
	}
	p.derivedVary = strings.Join(uniq, ", ")
}

// WithCookiePresence sets the presence list after construction (SetVerbatimAE's setter pattern);
// never mutate a serving policy — stored VaryKeys would stop matching fresh ones.
func (p *KeyPolicy) WithCookiePresence(names []string) *KeyPolicy {
	if p == nil {
		return nil
	}
	p.cookiePresence = normalizeCookieNameList(names)
	p.computeDerivedVary()
	return p
}

// WithCookieValues sets the values list (#870), mirroring WithCookiePresence; same rule: never
// mutate a serving policy.
func (p *KeyPolicy) WithCookieValues(names []string) *KeyPolicy {
	if p == nil {
		return nil
	}
	p.cookieValues = normalizeCookieNameList(names)
	p.computeDerivedVary()
	return p
}

// normalizeCookieNameList trims, lowercases, sorts, dedupes a cookie-name list — the reductions
// are positional over this form, so every node must reduce to the same order.
func normalizeCookieNameList(names []string) []string {
	if len(names) == 0 {
		return nil
	}
	lowered := make([]string, 0, len(names))
	seen := make(map[string]bool, len(names))
	for _, n := range names {
		n = strings.TrimSpace(strings.ToLower(n))
		if n == "" || seen[n] {
			continue
		}
		seen[n] = true
		lowered = append(lowered, n)
	}
	if len(lowered) == 0 {
		return nil
	}
	sort.Strings(lowered)
	return lowered
}

// ShouldExcludeHeader reports whether h is excluded from the Vary variant key.
func (p *KeyPolicy) ShouldExcludeHeader(h string) bool {
	if p == nil || p.excludeHeaders == nil {
		return false
	}
	return p.excludeHeaders[h]
}

// hasIncludeHeaders reports a declared include_headers allow-list. Nil-safe.
func (p *KeyPolicy) hasIncludeHeaders() bool {
	return p != nil && len(p.includeHeaders) > 0
}

// flightVary returns the declared-dimensions field list the flight key must hash — derivedVary
// itself (same stored shape as effectiveVary; same varyHeaderValue normalization as the storage
// variant key — divergence is a wrong-body handoff; sharing one derivation pins the field sets).
func (p *KeyPolicy) flightVary() string {
	if p == nil {
		return ""
	}
	return p.derivedVary
}

// hasFlightDimensions reports include_headers or cookie keying (presence or values). Nil-safe.
func (p *KeyPolicy) hasFlightDimensions() bool {
	return p.hasIncludeHeaders() || p.hasCookieKeying()
}

// SetVerbatimAE sets the AE key policy, once at construction (zero value = bucket); never
// mutate a serving policy.
func (p *KeyPolicy) SetVerbatimAE(verbatim bool) {
	if p == nil {
		return
	}
	p.verbatimAE = verbatim
}

// verbatimEncoding reports verbatim AE keying; nil policy buckets (the documented default).
func (p *KeyPolicy) verbatimEncoding() bool {
	return p != nil && p.verbatimAE
}

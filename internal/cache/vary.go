package cache

import (
	"sort"
	"strconv"
	"strings"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/bouine-cache/xxhash/v3"

	"github.com/bouine-cache/bouine/pkg/api"
)

// DefaultMaxVariants caps stored variants per primary key (Vary blow-up guard); overridable
// via cache.max_variants — a Put is skipped past the cap.
const DefaultMaxVariants = 2048

// maxVaryFields caps processed Vary fields — >16 is pathological, almost certainly an attack;
// the stack field-name buffer is sized to it.
const maxVaryFields = 16

// varyContainsStar reports a "*" field in the Vary value (RFC 9110 §12.5.5, RFC 9111 §4.1).
func varyContainsStar(vary string) bool {
	for f := range strings.SplitSeq(vary, ",") {
		if strings.TrimSpace(f) == "*" {
			return true
		}
	}
	return false
}

// varySource abstracts how the variant-key computation reads a request header and materializes a
// header.Map on overflow. Adapters: header.Map, *fasthttp.RequestHeader, *api.RawRequest. A
// generic constraint, not a runtime interface — no hit-path boxing.
type varySource interface {
	getValue(key string) string
	toMap() header.Map
}

// mapVarySrc adapts header.Map for the generic variant-key core.
type mapVarySrc struct{ m header.Map }

func (s mapVarySrc) getValue(key string) string { return s.m.Get(key) }
func (s mapVarySrc) toMap() header.Map          { return s.m }

// fastVarySrc adapts *fasthttp.RequestHeader, converting only the Vary-listed fields (1-2).
type fastVarySrc struct{ h *fasthttp.RequestHeader }

func (s fastVarySrc) getValue(key string) string { return string(s.h.Peek(key)) }
func (s fastVarySrc) toMap() header.Map          { return headerFromFastHTTPReqHeader(s.h) }

// rawVarySrc adapts *api.RawRequest (the H1 fast path's parsed headers).
type rawVarySrc struct{ r *api.RawRequest }

func (s rawVarySrc) getValue(key string) string { return s.r.Header(key) }
func (s rawVarySrc) toMap() header.Map          { return reqHeaderMapFromRaw(s.r) }

// VariantKey computes the composite storage key from the primary key and Vary; no Vary or Vary:*
// (unmatchable, RFC 9111 §4.1) returns the primary. Excluded headers are skipped; exclusion that
// empties the list collapses to the primary. Delegates to variantKeyCore, the single computation.
func VariantKey(primary api.Key, vary string, reqHeader header.Map, policy *KeyPolicy) api.Key {
	return variantKeyCore(primary, vary, mapVarySrc{reqHeader}, policy)
}

// VariantKeyFast computes the variant key via Peek, avoiding the header.Map allocation.
func VariantKeyFast(primary api.Key, vary string, reqHeader *fasthttp.RequestHeader, policy *KeyPolicy) api.Key {
	return variantKeyCore(primary, vary, fastVarySrc{reqHeader}, policy)
}

// VariantKeyFromRaw computes the variant key from a RawRequest (H1 fast path); overflow falls
// back to the alloc path — never silently the primary key (the old mirror served wrong variants).
func VariantKeyFromRaw(primary api.Key, vary string, req *api.RawRequest, policy *KeyPolicy) api.Key {
	return variantKeyCore(primary, vary, rawVarySrc{req}, policy)
}

// variantKeyCore is the single Vary variant-key computation: split and sort field names, hash
// "field=value;" pairs. Zero-alloc for ≤ maxVaryFields fields and ≤256-byte input (stack buffer +
// xxhash.Sum64); falls back to the allocation path for pathological inputs.
//
//nolint:gocyclo // 17: Vary header parsing is inherently branchy
func variantKeyCore[S varySource](primary api.Key, vary string, src S, policy *KeyPolicy) api.Key {
	if vary == "" {
		return primary
	}
	if varyContainsStar(vary) {
		// Vary:* is unmatchable (RFC 9111 §4.1); isCacheBlocked refuses storage, so this is a
		// never-reached no-op (primary) in case the gate is bypassed.
		return primary
	}

	// Parse and sort field names into a stack array (no Split/sort.Strings allocations).
	var fields [maxVaryFields]string
	n := 0
	for f := range strings.SplitSeq(vary, ",") {
		if n >= maxVaryFields {
			// Pathological Vary — fall back to alloc path.
			return variantKeySlow(primary, vary, src.toMap(), policy)
		}
		fields[n] = strings.ToLower(strings.TrimSpace(f))
		n++
	}
	if n == 0 {
		return primary
	}
	// Inline insertion sort (n is typically 1-3, max 16).
	for i := 1; i < n; i++ {
		for j := i; j > 0 && fields[j-1] > fields[j]; j-- {
			fields[j-1], fields[j] = fields[j], fields[j-1]
		}
	}

	// Hash input into a stack buffer via xxhash.Sum64 (xxhash.New allocates a *Digest).
	var buf [256]byte
	off := 0
	written := false
	for i := 0; i < n; i++ {
		f := fields[i]
		if policy != nil && policy.ShouldExcludeHeader(f) {
			continue
		}
		var val string
		switch {
		case f == cookieValuesField && policy.hasCookieValues():
			// Synthetic cookie-VALUES field (#870): the reduced "name=value" pair string over the
			// listed names (Cloudflare cookie.include). Same canonical Cookie input as the presence
			// bits — a pair never depends on which line a cookie landed on.
			val = policy.cookieValuesValue(presenceCookieValue(src))
		case f == cookiePresenceField && policy.hasCookiePresence():
			// Synthetic cookie-presence (#768): presence bits over the listed names, never the raw
			// Cookie value (PII + cardinality). All lines participate (presenceCookieValue).
			val = policy.cookiePresenceValue(presenceCookieValue(src))
		default:
			val = varyHeaderValue(f, src.getValue(f), policy)
		}
		needed := len(f) + 1 + len(val) + 1 // f=val;
		if off+needed > len(buf) {
			// Buffer overflow — fall back to alloc path.
			return variantKeySlow(primary, vary, src.toMap(), policy)
		}
		off += copy(buf[off:], f)
		buf[off] = '='
		off++
		off += copy(buf[off:], val)
		buf[off] = ';'
		off++
		written = true
	}
	if !written {
		return primary
	}
	return primary.WithVary(xxhash.Sum64(buf[:off]))
}

// presenceCookieValue returns the canonical Cookie value for any varySource: every line's pairs
// joined "; " per RFC 6265 §4.2 (CookieAll's shape). A presence bit must never depend on which
// line a cookie landed on; GetAll's ", " join would fold pairs (the bug class CookieAll prevents).
func presenceCookieValue[S varySource](src S) string {
	switch s := any(src).(type) {
	case rawVarySrc:
		return s.r.CookieValue()
	case mapVarySrc:
		return s.m.CookieAll()
	case fastVarySrc:
		// A PRE-collection Peek sees only the first line — wrong for presence keying; PeekAll
		// returns per-line pre-collection, joined post-collection; the join below fits both.
		if lines := s.h.PeekAll(header.Cookie); len(lines) > 1 {
			first := true
			var b []byte
			for _, line := range lines {
				if len(line) == 0 {
					continue
				}
				if !first {
					b = append(b, ';', ' ')
				}
				b = append(b, line...)
				first = false
			}
			return string(b)
		}
		return src.getValue(header.Cookie)
	default:
		return src.getValue(header.Cookie)
	}
}

// headerFromFastHTTPReqHeader builds a header.Map from a fasthttp request header (overflow).
func headerFromFastHTTPReqHeader(h *fasthttp.RequestHeader) header.Map {
	hm := header.NewMap(h.Len())
	for k, v := range h.All() {
		hm.AppendEntryCanonical(header.BytesToString(k), header.BytesToString(v))
	}
	hm.SortEntries()
	return hm
}

// variantKeySlow is the allocation fallback for Vary beyond the stack-buffer limits.
func variantKeySlow(primary api.Key, vary string, reqHeader header.Map, policy *KeyPolicy) api.Key {
	fields := strings.Split(strings.ToLower(vary), ",")
	for i, f := range fields {
		fields[i] = strings.TrimSpace(f)
	}
	sort.Strings(fields)
	h := xxhash.New()
	written := false
	for _, f := range fields {
		if policy != nil && policy.ShouldExcludeHeader(f) {
			continue
		}
		_, _ = h.WriteString(f)
		_, _ = h.WriteString("=")
		var val string
		switch {
		case f == cookieValuesField && policy.hasCookieValues():
			// Cookie VALUES (#870): the same reduced pair string the fast path hashes — CookieAll
			// lines with the §4.2 separator, composing with the ";" split).
			val = policy.cookieValuesValue(reqHeader.CookieAll())
		case f == cookiePresenceField && policy.hasCookiePresence():
			// CookieAll joins lines per §4.2 — presence bits match the per-line scan (GetAll's ", "
			// ", " would fold pairs; the bug class CookieAll prevents).
			val = policy.cookiePresenceValue(reqHeader.CookieAll())
		default:
			val = varyHeaderValue(f, reqHeader.Get(f), policy)
		}
		_, _ = h.WriteString(val)
		_, _ = h.WriteString(";")
		written = true
	}
	if !written {
		return primary
	}
	return primary.WithVary(h.Sum64())
}

// normalizeHeaderValue lowercases and sorts comma-separated tokens — "en, FR" ≡ "fr, en".
func normalizeHeaderValue(v string) string {
	v = strings.TrimSpace(v)
	if !strings.Contains(v, ",") {
		return strings.ToLower(v)
	}
	parts := strings.Split(v, ",")
	for i, p := range parts {
		parts[i] = strings.TrimSpace(strings.ToLower(p))
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// varyHeaderValue normalizes one Vary-nominated value for the variant-key lookup hash.
// Accept-Encoding buckets via encodingBucket unless the policy pins verbatim; Accept-Language via
// langBucket (bucketing.md §3.2/§10, ADR-0061; unbucketable values fall back to legacy). Other
// fields keep legacy lowercase+sort (RFC 9111 §4.1 permits normalizing with identical semantics).
// Deliberately NOT varyAssertionValue's dispatch (key.go): the paths differed pre-bucketing;
// unifying would silently rekey stored custom-Vary variants — only the bucket rules are shared
// (TestVaryKeyEncodingBucket_ParityAcrossPaths pins parity). COLLAPSE-KEY INVARIANT (ADR-0057):
// the flight key routes its dimensions through this same function — any future normalization
// must land HERE, never one path only, or followers park on leaders whose variant they lack.
func varyHeaderValue(field, value string, policy *KeyPolicy) string {
	switch field {
	case "accept-encoding":
		if !policy.verbatimEncoding() {
			return encodingBucket(value)
		}
	case "accept-language":
		if tag, ok := langBucket(value); ok {
			// The key lowercases (canonical); the outbound rewrite keeps the original casing.
			return strings.ToLower(tag)
		}
	}
	return normalizeHeaderValue(value)
}

// encodingBucket reduces an Accept-Encoding value (RFC 9110 §12.5.3) to the single coding bouine
// negotiates: "zstd", "br", "gzip", or "identity" (docs/architecture.md §3.3; RFC 9111 §4.1
// normalization). Highest weight wins among {br, zstd, gzip}, ties br > zstd > gzip; q=0 excludes
// (§12.5.3); deflate/identity/unknown contribute nothing — the bucket is exactly what bouine
// re-serves (rewriteOutboundAE carries the canonical token, so an origin without the coding falls
// back to identity for the whole bucket). Absent/empty/all-excluded → "identity", never 406 —
// bouine is a cache, not a negotiator. Zero-alloc; malformed input never fails outward.
func encodingBucket(v string) string {
	// bestRank/bestQ: the winning coding's rank and weight; -1/-1 → falls through to "identity".
	bestRank, bestQ := -1, float64(-1)
	for rest := strings.TrimSpace(v); rest != ""; {
		var item string
		item, rest, _ = strings.Cut(rest, ",")
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		// q is the only parameter Accept-Encoding defines (RFC 9110 §12.5.3).
		coding, params, _ := strings.Cut(item, ";")
		coding = strings.ToLower(strings.TrimSpace(coding))
		rank, ok := aeRank(coding)
		if !ok {
			continue
		}
		q := 1.0 // absent weight = 1 (RFC 9110 §5.2.1 default)
		if params != "" {
			if qv, ok := parseAEWeight(params); ok {
				q = qv
			}
		}
		// q=0 = not acceptable (§12.5.3) — excluded; must not win on a q=0 > -1 comparison.
		if q <= 0 {
			continue
		}
		// Strictly-better wins: higher weight, or equal weight at better rank (br > zstd > gzip).
		if q > bestQ || (q == bestQ && rank > bestRank) {
			bestRank, bestQ = rank, q
		}
	}
	switch bestRank {
	case 3:
		return "br"
	case 2:
		return "zstd"
	case 1:
		return "gzip"
	default:
		return "identity"
	}
}

// aeRank maps a coding to its bucket rank (br > zstd > gzip); ok=false for everything else —
// the bucket set is exactly the codings bouine re-serves verbatim. br outranks zstd despite its
// worse ratio: the two dominant browser spellings share the br bucket; preferring zstd would
// split the modern-browser population into two variants fetching identical bodies (Varnish's
// builtin VCL agrees). A zstd-only origin still gets asked for br → identity fallback.
func aeRank(coding string) (rank int, ok bool) {
	switch coding {
	case "br":
		return 3, true
	case "zstd":
		return 2, true
	case "gzip":
		return 1, true
	}
	return 0, false
}

// parseAEWeight extracts q from ";q=0.5"-style params; ok=false when missing/malformed (RFC
// 9110 §5.2.1: 0-4 digits "." 0-3 digits), caller keeps the default of 1.
func parseAEWeight(params string) (float64, bool) {
	for rest := params; rest != ""; {
		var p string
		p, rest, _ = strings.Cut(rest, ";")
		p = strings.TrimSpace(p)
		if len(p) < 2 || !strings.EqualFold(p[:2], "q=") {
			continue
		}
		// RFC 9110 §5.2.1 weight grammar.
		q, err := strconv.ParseFloat(strings.TrimSpace(p[2:]), 64)
		if err != nil || q < 0 {
			return 0, false
		}
		return q, true
	}
	return 0, false
}

// langBucket reduces an Accept-Language value (RFC 9110 §12.5.4) to the tag a conformant origin
// would select: the highest-weight tag in original casing (the KEY lowercases it; the outbound
// rewrite preserves conventional casing). Same negotiation-outcome model as encodingBucket (plan
// §10): both spellings produce one variant. Ties resolve lexicographically — the tag set is open,
// so the rule must be a pure function of the candidate set or fill and lookup disagree and the
// cross-variant body-swap bug returns. ok=false for absent/empty/unparseable/no-acceptable-tag
// input → legacy normalization. Subtags/scripts deliberately NOT collapsed (region-variant
// origins); that is layer 2 (plan §10.5). Zero-alloc; the winner is lowercased once.
func langBucket(v string) (bucket string, ok bool) {
	// Lowercase the winner once at the end — per-item ToLower allocates per tag (4 allocs/op).
	best, bestQ := "", float64(-1)
	rest := strings.TrimSpace(v)
	for rest != "" {
		var item string
		item, rest, _ = strings.Cut(rest, ",")
		tag, params, _ := strings.Cut(strings.TrimSpace(item), ";")
		tag = strings.TrimSpace(tag)
		if !isLanguageTag(tag) {
			// "*" cannot name a bucket; no real tags → legacy key (ok=false).
			continue
		}
		q := 1.0 // absent weight = 1 (RFC 9110 §5.2.1 default)
		if params != "" {
			if qv, parsed := parseAEWeight(params); parsed {
				q = qv
			}
		}
		// q=0 = not acceptable (§12.5.4).
		if q <= 0 {
			continue
		}
		switch {
		case q > bestQ:
			best, bestQ = tag, q
		case q == bestQ && strings.EqualFold(tag, best):
			// The same tag spelled again.
		case q == bestQ && langTagLess(tag, best):
			// The winner is a pure function of the candidate set, not chain order.
			best = tag
		}
	}
	if best == "" {
		return "", false
	}
	return best, true
}

// langTagLess reports a < b case-insensitively for ASCII language tags, without allocating.
func langTagLess(a, b string) bool {
	n := min(len(a), len(b))
	for i := 0; i < n; i++ {
		ca, cb := foldASCII(a[i]), foldASCII(b[i])
		if ca != cb {
			return ca < cb
		}
	}
	return len(a) < len(b)
}

// foldASCII lowercases one ASCII byte.
func foldASCII(c byte) byte {
	if 'A' <= c && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}

// isLanguageTag reports a well-formed BCP 47 tag shape, case-insensitively (2-8 char alphanumeric
// subtags). "*" and garbage are rejected; the full grammar is deliberately not enforced — this
// keeps garbage out of bucket selection, not validates i18n data.
func isLanguageTag(tag string) bool {
	if tag == "" || tag == "*" {
		return false
	}
	segStart, segLen := 0, 0
	segs := 0
	for i := 0; i <= len(tag); i++ {
		if i == len(tag) || tag[i] == '-' {
			if segLen == 0 || segLen > 8 {
				return false
			}
			for j := segStart; j < segStart+segLen; j++ {
				if !isTagChar(tag[j]) {
					return false
				}
			}
			segs++
			segStart, segLen = i+1, 0
			continue
		}
		segLen++
	}
	// 1-8 subtags total; more is not a tag anyone negotiates with.
	return segs >= 1 && segs <= 8
}

// isTagChar reports an alphanumeric tag character (BCP 47 subtags).
func isTagChar(c byte) bool {
	switch {
	case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		return true
	}
	return false
}

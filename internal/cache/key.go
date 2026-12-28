package cache

import (
	"bytes"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/bouine-cache/xxhash/v3"

	"github.com/bouine-cache/bouine/pkg/api"
)

// NewKey computes the 128-bit cache key from canonical bytes via one XXH128 hash (big-endian
// layout, high 64 bits first); zero allocations. The full [16]byte is the collision check.
func NewKey(canonical []byte) api.Key {
	h := xxhash.Sum128(canonical)
	return api.NewKeyFromBytes(h.Bytes())
}

// BuildKeyFromURL computes the canonical cache key from a raw URL string (admin purge/refresh).
func BuildKeyFromURL(rawURL string, policy *KeyPolicy) api.Key {
	key, _ := BuildKeysFromURL(rawURL, policy)
	return key
}

// BuildKeysFromURL computes the keys of the responses a URL names under both schemes bouine
// serves: key for the scheme of the URL as written, other for the opposite one. A key starts
// with the scheme the request arrived on, so behind a proxy that terminates TLS the response
// sits under http while the caller of the admin API names the public https URL. An
// invalidation of a URL must reach both.
func BuildKeysFromURL(rawURL string, policy *KeyPolicy) (key, other api.Key) {
	if rawURL == "" {
		return api.Key{}, api.Key{}
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return api.Key{}, api.Key{}
	}
	path := u.Path
	// net/url decodes but does not resolve dot segments; data-plane keys hash fasthttp's
	// normalized path (#847). Resolve through fasthttp so `keys find`/`purge` of /a/../b works.
	if pathNeedsNormalization(path) {
		fu := fasthttp.AcquireURI()
		if err := fu.Parse(nil, []byte(rawURL)); err == nil {
			path = string(fu.Path())
		}
		fasthttp.ReleaseURI(fu)
	}
	_ = u // URL parsed for BuildKeyFromURL
	ri := RequestInfo{Method: "GET", URI: rawURL, Host: u.Host, Path: path, TLS: u.Scheme == "https"}
	key = BuildKey(ri, policy)
	ri.TLS = !ri.TLS
	other = BuildKey(ri, policy)
	return key, other
}

// BuildKey constructs the canonical primary cache key from a request — deterministic, stable
// across nodes; delegates to buildKey, the single builder every serving path shares.
func BuildKey(ri RequestInfo, policy *KeyPolicy) api.Key {
	return buildKey(schemeFromTLS(ri.TLS), ri.GetHost(), ri.GetPath(),
		extractRawQuery(ri.GetURI()), ri.GetMethod(), policy)
}

// BuildKeyFast constructs the primary key from *fasthttp.RequestCtx byte slices — same decision
// as BuildKey. Zero-alloc for query-less URLs (raw-query conversion allocates when present).
func BuildKeyFast(method, uri, host, path []byte, tls bool, policy *KeyPolicy) api.Key {
	return buildKey(schemeFromTLS(tls), string(host), string(path),
		string(extractRawQueryBytes(uri)), string(method), policy)
}

// pathNeedsNormalization reports whether fasthttp's normalization (percent-decode, /./ and
// /../ resolution, fragment strip, leading slash) would change the raw path. `//` is not flagged
// (appendCanonicalPath collapses it). Parity guard for #847 (AUD-04): flagged spellings must not
// take the H1 fast path; canonicalOriginTarget must normalize the same way. Zero-alloc scan.
func pathNeedsNormalization[path string | []byte](p path) bool {
	if len(p) == 0 || p[0] != '/' {
		// Not origin-form: normalization rewrites it into parts.
		return true
	}
	for i := 1; i < len(p); i++ {
		switch p[i] {
		case '%', '#':
			return true // percent-decoding / fragment stripping
		case '.':
			if p[i-1] != '/' {
				continue // inside a name: /logo.png is canonical
			}
			if i+1 == len(p) || p[i+1] == '/' {
				return true // trailing "/." or a "/./" segment
			}
			if p[i+1] == '.' && (i+2 == len(p) || p[i+2] == '/') {
				return true // trailing "/.." or a "/../" segment
			}
		}
	}
	return false
}

// extractRawQueryBytes extracts the raw query string from a URI as []byte; nil when absent.
func extractRawQueryBytes(uri []byte) []byte {
	if i := bytes.IndexByte(uri, '?'); i >= 0 {
		return uri[i+1:]
	}
	return nil
}

// appendByte writes b at offset n, skipping the write past the end but still counting it —
// callers detect overflow via n > len(dst).
func appendByte(dst []byte, n int, b byte) int {
	if n < len(dst) {
		dst[n] = b
	}
	return n + 1
}

// copyOverflow best-effort copies src into dst at n; returns len(src) so callers track the
// true canonical size regardless of partial copy.
func copyOverflow(dst []byte, n int, src string) int {
	if n < len(dst) {
		copy(dst[n:], src)
	}
	return len(src)
}

// hasSuffix reports whether buf[:n] ends with s. n must not exceed len(buf).
func hasSuffix(buf []byte, n int, s string) bool {
	if n < len(s) || n > len(buf) {
		return false
	}
	return string(buf[n-len(s):n]) == s
}

// sortPairs insertion-sorts kvPair slices by key then value (both fast paths); zero allocations.
func sortPairs(pairs []kvPair) {
	for i := 1; i < len(pairs); i++ {
		for j := i; j > 0; j-- {
			if pairs[j].k < pairs[j-1].k ||
				(pairs[j].k == pairs[j-1].k && pairs[j].v < pairs[j-1].v) {
				pairs[j], pairs[j-1] = pairs[j-1], pairs[j]
			} else {
				break
			}
		}
	}
}

type kvPair struct{ k, v string }

func writeSortedPairs(buf []byte, n int, pairs []kvPair) int {
	first := true
	for _, p := range pairs {
		if !first {
			n = appendByte(buf, n, '&')
		}
		first = false
		n += copyOverflow(buf, n, p.k)
		n = appendByte(buf, n, '=')
		n += copyOverflow(buf, n, p.v)
	}
	return n
}

// BuildVaryKey constructs the secondary key from Vary fields and request headers; list-valued
// headers are token-sorted so "en, fr" and "fr, en" key identically.
func BuildVaryKey(vary string, reqHeader header.Map, policy *KeyPolicy) string {
	if vary == "" || vary == "*" {
		return vary
	}
	if h, ok := varyAssertionHash(vary, varyAssertSrc{m: reqHeader}, policy); ok {
		return strconv.FormatUint(h, 16)
	}
	return buildVaryKeySlow(vary, reqHeader, policy)
}

// varyKeyMatches reports whether BuildVaryKey(vary, src, policy) == want without materializing
// the map or hex — the zero-alloc peer variant gates. Falls back to BuildVaryKey on declined
// inputs (parity pinned by FuzzVaryKeyMatchesParity).
func varyKeyMatches(vary string, src varyAssertSrc, policy *KeyPolicy, want string) bool {
	if vary == "" || vary == "*" {
		return vary == want
	}
	h, ok := varyAssertionHash(vary, src, policy)
	if !ok {
		return buildVaryKeySlow(vary, src.toMap(), policy) == want
	}
	var hex [16]byte
	return string(strconv.AppendUint(hex[:0], h, 16)) == want
}

// varyAssertSrc is the request-header view the assertion hash reads: a header.Map (slow path)
// or the H1 fast path's RawRequest as the map reqHeaderMapFromRaw would build, without building
// it (a generic constraint would heap-move the stack hash buffer). Field lookup mirrors
// header.Map.Get exactly (first matching line, right-trimmed OWS).
type varyAssertSrc struct {
	r *api.RawRequest
	m header.Map
}

// getValue returns exactly what header.Map.Get returns for a lowercase Vary field name.
func (s varyAssertSrc) getValue(field string) string {
	if s.r == nil {
		return s.m.Get(field)
	}
	return strings.TrimRight(s.r.Header(field), " \t")
}

// toMap returns the map view for the allocating fallback.
func (s varyAssertSrc) toMap() header.Map {
	if s.r == nil {
		return s.m
	}
	return reqHeaderMapFromRaw(s.r)
}

// cookieAll returns exactly what header.Map.CookieAll returns: right-trimmed Cookie line
// values, empty lines skipped, one line as-is (zero-alloc), several joined with "; ".
func (s varyAssertSrc) cookieAll() string {
	if s.r == nil {
		return s.m.CookieAll()
	}
	single := ""
	count := 0
	for i := 0; i < s.r.NHeaders; i++ {
		if !api.EqualFold(s.r.Headers[i].Key, header.Cookie) {
			continue
		}
		if v := strings.TrimRight(s.r.Headers[i].Value, " \t"); v != "" {
			if count == 0 {
				single = v
			}
			count++
		}
	}
	if count <= 1 {
		return single
	}
	var b []byte
	for i := 0; i < s.r.NHeaders; i++ {
		if !api.EqualFold(s.r.Headers[i].Key, header.Cookie) {
			continue
		}
		v := strings.TrimRight(s.r.Headers[i].Value, " \t")
		if v == "" {
			continue
		}
		if len(b) > 0 {
			b = append(b, ';', ' ')
		}
		b = append(b, v...)
	}
	return string(b)
}

// varyAssertionHash computes the xxhash64 BuildVaryKey hex-encodes, zero-alloc (stack field array,
// stack hash buffer). ok=false when the input needs the allocating path (> maxVaryFields fields,
// > 256-byte input, non-ASCII field name) — buildVaryKeySlow then produces the same digest.
// Ordering is load-bearing: sort the RAW split fields, then trim/lowercase — sorting normalized
// names instead would change every stored assertion hash.
//
//nolint:gocyclo // 16: mirrors buildVaryKeySlow's per-field branches plus the overflow guards
func varyAssertionHash(vary string, src varyAssertSrc, policy *KeyPolicy) (uint64, bool) {
	var fields [maxVaryFields]string
	n := 0
	for f := range strings.SplitSeq(vary, ",") {
		if n >= maxVaryFields {
			return 0, false
		}
		fields[n] = f
		n++
	}
	for i := 1; i < n; i++ {
		for j := i; j > 0 && fields[j-1] > fields[j]; j-- {
			fields[j-1], fields[j] = fields[j], fields[j-1]
		}
	}

	var buf [256]byte
	off := 0
	for i := range n {
		raw, ok := trimASCIISpace(fields[i])
		if !ok {
			return 0, false
		}
		if off+len(raw)+2 > len(buf) {
			return 0, false
		}
		start := off
		for j := range len(raw) {
			c := raw[j]
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
			buf[start+j] = c
		}
		f := header.BytesToString(buf[start : start+len(raw)])
		if policy != nil && policy.ShouldExcludeHeader(f) {
			continue
		}
		var val string
		switch {
		case f == cookieValuesField && policy.hasCookieValues():
			// Cookie VALUES (#870): the same reduced pair string variantKeyCore hashes — divergence
			// would make peers reject every value-keyed exchange.
			val = policy.cookieValuesValue(src.cookieAll())
		case f == cookiePresenceField && policy.hasCookiePresence():
			val = policy.cookiePresenceValue(src.cookieAll())
		default:
			val = varyAssertionValue(f, src.getValue(f), policy)
		}
		end := start + len(raw) + 1 + len(val) + 1
		if end > len(buf) {
			return 0, false
		}
		off = start + len(raw)
		buf[off] = '='
		off++
		off += copy(buf[off:], val)
		buf[off] = ';'
		off++
	}
	return xxhash.Sum64(buf[:off]), true
}

// trimASCIISpace is TrimSpace's ASCII trimming half; ok=false on non-ASCII bytes — Unicode
// mapping is left to the allocating path.
func trimASCIISpace(s string) (string, bool) {
	for i := range len(s) {
		if s[i] >= 0x80 {
			return "", false
		}
	}
	start, end := 0, len(s)
	for start < end && isASCIISpaceByte(s[start]) {
		start++
	}
	for end > start && isASCIISpaceByte(s[end-1]) {
		end--
	}
	return s[start:end], true
}

func isASCIISpaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

// buildVaryKeySlow is the reference (allocating) BuildVaryKey — the declined-input fallback
// and the parity oracle.
func buildVaryKeySlow(vary string, reqHeader header.Map, policy *KeyPolicy) string {
	fields := strings.Split(vary, ",")
	sort.Strings(fields)

	var stack [256]byte
	n := buildVaryKeyInto(stack[:], fields, reqHeader, policy)
	if n <= len(stack) {
		return strconv.FormatUint(xxhash.Sum64(stack[:n]), 16)
	}
	heap := make([]byte, n)
	buildVaryKeyInto(heap, fields, reqHeader, policy)
	return strconv.FormatUint(xxhash.Sum64(heap), 16)
}

// buildVaryKeyInto writes the canonical Vary key bytes into dst, returning the full canonical
// length even when truncated.
func buildVaryKeyInto(dst []byte, fields []string, reqHeader header.Map, policy *KeyPolicy) int {
	n := 0
	for _, f := range fields {
		f = strings.TrimSpace(strings.ToLower(f))
		if policy != nil && policy.ShouldExcludeHeader(f) {
			continue
		}
		n += copyOverflow(dst, n, f)
		n = appendByte(dst, n, '=')
		var val string
		switch {
		case f == cookieValuesField && policy.hasCookieValues():
			// Cookie VALUES (#870): the same reduced pair string the storage variant key hashes —
			// any divergence makes the peer gates reject every value-keyed exchange.
			val = policy.cookieValuesValue(reqHeader.CookieAll())
		case f == cookiePresenceField && policy.hasCookiePresence():
			// Cookie presence (#768): the same presence-bit string variantKeyCore hashes. CookieAll
			// joins lines with the RFC 6265 §4.2 separator; GetAll's ", " fold would hash wrong.
			// the bits wrong.
			val = policy.cookiePresenceValue(reqHeader.CookieAll())
		default:
			val = varyAssertionValue(f, reqHeader.Get(f), policy)
		}
		n += copyOverflow(dst, n, val)
		n = appendByte(dst, n, ';')
	}
	return n
}

// varyAssertionValue normalizes one Vary-nominated value for the stored-assertion hash:
// Accept-Encoding bucketed by encodingBucket unless the policy pins verbatim; Accept-Language by
// langBucket (docs/plans/accept-encoding-bucketing.md §10) — both MUST match varyHeaderValue
// (vary.go) or peer gates reject every bucketed exchange (ADR-0061). Other fields keep this
// path's legacy semantics: list-valued headers sorted, the rest verbatim — NOT varyHeaderValue's
// normalize-everything rule; unifying would silently rekey stored custom-Vary variants.
func varyAssertionValue(field, value string, policy *KeyPolicy) string {
	switch field {
	case "accept-encoding":
		if !policy.verbatimEncoding() {
			return encodingBucket(value)
		}
	case "accept-language":
		if tag, ok := langBucket(value); ok {
			return strings.ToLower(tag)
		}
	}
	if isListValuedVaryField(field) {
		return normaliseListHeader(value)
	}
	return value
}

// isListValuedVaryField reports a token-list field whose order should be normalized for keys.
func isListValuedVaryField(f string) bool {
	switch f {
	case "accept-language", "accept-encoding", "accept", "accept-charset":
		return true
	}
	return false
}

// normaliseListHeader sorts the comma-separated tokens (q=... kept with its token) so
// differently-ordered equivalents produce the same key string.
func normaliseListHeader(v string) string {
	if v == "" || !strings.Contains(v, ",") {
		return strings.TrimSpace(v)
	}
	parts := strings.Split(v, ",")
	for i, p := range parts {
		parts[i] = strings.TrimSpace(p)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

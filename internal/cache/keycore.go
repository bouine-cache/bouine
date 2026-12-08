package cache

import (
	"strings"

	"github.com/bouine-cache/bouine/pkg/api"
)

// buildKey assembles the canonical primary key
// scheme|host|path|query|method from the four request fields every
// representation already produces as strings. This is the single
// primary-key builder: the three serving paths previously
// hand-mirrored this assembly; their parity tests now pin the field
// extraction at the wrappers, not a second decision.
//
// Zero-alloc on the hit path: 512-byte stack buffer; heap only when
// the canonical key overflows it (rare — the project caps URLs at
// 8 KiB), redoing every segment from the same inputs.
func buildKey(scheme, host, path, rawQuery, method string, policy *KeyPolicy) api.Key {
	var buf [512]byte
	n := appendKeySegs(buf[:], scheme, host, path, rawQuery, method, policy)
	if n <= len(buf) {
		return NewKey(buf[:n])
	}
	heap := make([]byte, n)
	n = appendKeySegs(heap, scheme, host, path, rawQuery, method, policy)
	return NewKey(heap[:n])
}

// schemeFromTLS resolves the key scheme from the transport flag the
// header.Map and fasthttp sources carry.
func schemeFromTLS(tls bool) string {
	if tls {
		return "https"
	}
	return "http"
}

// appendKeySegs writes the canonical segments into dst and returns
// the true canonical length (which may exceed len(dst) so callers
// can detect overflow). include_host: false emits the empty segment
// so the canonical form stays unambiguous against paths carrying
// '|' and the overflow-length arithmetic is unchanged.
func appendKeySegs(dst []byte, scheme, host, path, rawQuery, method string, policy *KeyPolicy) (n int) {
	n += copyOverflow(dst, n, scheme)
	n = appendByte(dst, n, '|')
	if includeHostKey(policy) {
		n = appendCanonicalHost(dst, n, host)
	}
	n = appendByte(dst, n, '|')
	n = appendCanonicalPath(dst, n, path)
	n = appendByte(dst, n, '|')
	n = appendCanonicalQueryString(dst, n, rawQuery, policy)
	n = appendByte(dst, n, '|')
	if method == "HEAD" {
		return n + copyOverflow(dst, n, "GET")
	}
	return n + copyOverflow(dst, n, method)
}

// shouldStripParamDecoded is the decoded-view strip decision —
// allowlist, blocklist, prefixes, then stripEmpty when every
// occurrence of the name carries an empty value — shared by the
// slow-path canonicalizer (appendCanonicalQuerySlowString) and the
// explain derivation (StrippedParamNames). One decision; the
// explain derivation cannot drift from the stored key. Unlike its
// pre-unification explain twin, a nil value list (a name past a bad
// escape in the raw query) still strips — consistent with the
// canonicalizer, which emits nothing for such names.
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

// appendCanonicalHost lowercases the host and strips a trailing
// default port (:80, :443).
func appendCanonicalHost(dst []byte, n int, host string) int {
	for i := range len(host) {
		c := host[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if n < len(dst) {
			dst[n] = c
		}
		n++
	}
	if hasSuffix(dst, n, ":80") {
		return n - 3
	}
	if hasSuffix(dst, n, ":443") {
		return n - 4
	}
	return n
}

// appendCanonicalPath collapses duplicate slashes, "" → "/".
func appendCanonicalPath(dst []byte, n int, p string) int {
	if p == "" {
		if n < len(dst) {
			dst[n] = '/'
		}
		return n + 1
	}
	prev := byte(0)
	for i := 0; i < len(p); i++ {
		c := p[i]
		if c == '/' && prev == '/' {
			continue
		}
		if n < len(dst) {
			dst[n] = c
		}
		n++
		prev = c
	}
	return n
}

package cache

import (
	"strings"

	"github.com/bouine-cache/bouine/pkg/api"
)

// keySource exposes the four per-request key segments in the shape
// each representation already holds: string for the header.Map
// (RequestInfo) and RawRequest sources, []byte for the fasthttp
// source. Canonicalization — host lowercase + default-port strip,
// path duplicate-slash collapse, query strip + sort, HEAD→GET — is
// buildKey's decision, single-sourced here; adapters only read
// their own fields. Scheme is the one field every representation
// resolves to a plain literal, so it crosses as string.
type keySource[S string | []byte] interface {
	scheme() string // "http"/"https", resolved from the source's own field
	host() S        // raw host (canonicalization is the core's)
	path() S        // raw path
	method() S      // raw method; HEAD→GET is the core's decision
}

// buildKey assembles the canonical primary key
// scheme|host|path|query|method from any source. This is the single
// primary-key builder: the three serving paths (slow, fasthttp,
// RawRequest) previously hand-mirrored this assembly; their parity
// tests now pin the adapters, not a second decision.
//
// Zero-alloc on the hit path: 512-byte stack buffer, overflow-redo
// on the heap re-deriving every segment from the source — the same
// contract the RawRequest and fasthttp builders had.
func buildKey[S string | []byte, T keySource[S]](src T, rawQuery string, policy *KeyPolicy) api.Key {
	var buf [512]byte
	n := appendKeySegs(buf[:], src, rawQuery, policy)
	if n <= len(buf) {
		return NewKey(buf[:n])
	}
	heap := make([]byte, n)
	n = appendKeySegs(heap, src, rawQuery, policy)
	return NewKey(heap[:n])
}

// appendKeySegs writes the canonical segments into dst and returns
// the true canonical length (which may exceed len(dst) so callers
// can detect overflow). include_host: false emits the empty segment
// so the canonical form stays unambiguous against paths carrying
// '|' and the overflow-length arithmetic is unchanged.
func appendKeySegs[S string | []byte, T keySource[S]](dst []byte, src T, rawQuery string, policy *KeyPolicy) (n int) {
	n += copyOverflow(dst, n, src.scheme())
	n = appendByte(dst, n, '|')
	if includeHostKey(policy) {
		n = appendCanonicalHostSeg(dst, n, src.host())
	}
	n = appendByte(dst, n, '|')
	n = appendCanonicalPathSeg(dst, n, src.path())
	n = appendByte(dst, n, '|')
	n = appendCanonicalQueryString(dst, n, rawQuery, policy)
	n = appendByte(dst, n, '|')
	if isHeadSeg(src.method()) {
		return n + copyOverflow(dst, n, "GET")
	}
	return n + copySeg(dst, n, src.method())
}

// shouldStripParamDecoded is the decoded-view strip decision —
// allowlist, blocklist, prefixes, then stripEmpty when every
// occurrence of the name carries an empty value — shared by the
// slow-path canonicalizer (appendCanonicalQuerySlowString) and the
// explain derivation (StrippedParamNames). One decision; the
// explain derivation cannot drift from the stored key.
func (p *KeyPolicy) shouldStripParamDecoded(k string, values []string) bool {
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

// isHeadSeg reports whether the raw method bytes are HEAD.
func isHeadSeg[S string | []byte](m S) bool {
	return len(m) == 4 && m[0] == 'H' && m[1] == 'E' && m[2] == 'A' && m[3] == 'D'
}

// copySeg is the overflow-aware segment copy for both shapes: bytes
// that fit are written, the true source length is always returned.
func copySeg[S string | []byte](dst []byte, n int, src S) int {
	l := len(src)
	if n < len(dst) {
		limit := min(l, len(dst)-n)
		for i := 0; i < limit; i++ {
			dst[n+i] = src[i]
		}
	}
	return l
}

// appendCanonicalHostSeg lowercases the host and strips a trailing
// default port (:80, :443).
func appendCanonicalHostSeg[S string | []byte](dst []byte, n int, host S) int {
	l := len(host)
	for i := 0; i < l; i++ {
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

// appendCanonicalPathSeg collapses duplicate slashes, "" → "/".
func appendCanonicalPathSeg[S string | []byte](dst []byte, n int, p S) int {
	if len(p) == 0 {
		if n < len(dst) {
			dst[n] = '/'
		}
		return n + 1
	}
	prev := byte(0)
	for i := range len(p) {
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

// requestInfoSrc adapts the slow path's RequestInfo (header.Map view).
type requestInfoSrc struct{ ri RequestInfo }

func (s requestInfoSrc) scheme() string {
	if s.ri.TLS {
		return "https"
	}
	return "http"
}

func (s requestInfoSrc) host() string   { return s.ri.GetHost() }
func (s requestInfoSrc) path() string   { return s.ri.GetPath() }
func (s requestInfoSrc) method() string { return s.ri.GetMethod() }

// fastKeySrc adapts the fasthttp byte slices BuildKeyFast reads.
type fastKeySrc struct {
	rawMethod, rawHost, rawPath []byte
	tls                         bool
}

func (s fastKeySrc) scheme() string {
	if s.tls {
		return "https"
	}
	return "http"
}

func (s fastKeySrc) host() []byte   { return s.rawHost }
func (s fastKeySrc) path() []byte   { return s.rawPath }
func (s fastKeySrc) method() []byte { return s.rawMethod }

// rawKeySrc adapts the H1 fast path's *api.RawRequest.
type rawKeySrc struct{ req *api.RawRequest }

func (s rawKeySrc) scheme() string {
	if v := s.req.Scheme; v != "" {
		return v
	}
	return "http"
}

func (s rawKeySrc) host() string   { return s.req.Host }
func (s rawKeySrc) path() string   { return s.req.Path }
func (s rawKeySrc) method() string { return s.req.Method }

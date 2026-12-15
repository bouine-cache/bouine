package cache

import (
	"net/url"
	"sort"
	"strings"

	"github.com/bouine-cache/bouine/pkg/api"
)

// buildKey assembles the canonical primary key scheme|host|path|query|method — the single
// primary-key builder (serving paths only extract fields). Zero-alloc: 512-byte stack buffer,
// heap only on overflow (URLs are capped at 8 KiB).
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

// schemeFromTLS resolves the key scheme from the transport flag.
func schemeFromTLS(tls bool) string {
	if tls {
		return "https"
	}
	return "http"
}

// appendKeySegs writes the canonical segments into dst, returning the true length (may exceed
// len(dst) — overflow detection). include_host: false emits an empty segment to stay unambiguous.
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

// appendCanonicalQueryString canonicalizes a query string (sorted params, optional stripping);
// nil policy is nil-safe — no no-policy twin to keep in sync.
func appendCanonicalQueryString(buf []byte, n int, raw string, p *KeyPolicy) int {
	if raw == "" {
		return n
	}

	// Per-name rule switches, hoisted out of the scan.
	stripEmptyOn := p != nil && p.stripEmpty && p.keepParams == nil
	dedupOn := p != nil && p.dedup

	var stackPairs [8]kvPair
	np, simple := scanRawQuery(stackPairs[:], raw, p, stripEmptyOn, dedupOn)
	if !simple {
		return appendCanonicalQuerySlowString(buf, n, raw, p)
	}

	sortPairs(stackPairs[:np])
	return writeSortedPairs(buf, n, stackPairs[:np])
}

// scanRawQuery records surviving pairs into a stack slice (cap 8); simple=false on percent-
// encoding or overflow → fall to the decoded branch. Gates run in its order (name, strip-empty,
// dedup), and the overflow bail runs after the gates.
func scanRawQuery(pairs []kvPair, raw string, p *KeyPolicy, stripEmptyOn, dedupOn bool) (np int, simple bool) {
	simple = true
	for s := raw; s != ""; {
		var seg string
		if i := strings.IndexByte(s, '&'); i >= 0 {
			seg, s = s[:i], s[i+1:]
		} else {
			seg, s = s, ""
		}
		k, v, _ := strings.Cut(seg, "=")
		if strings.IndexByte(k, '%') >= 0 || strings.IndexByte(v, '%') >= 0 {
			return np, false
		}
		if p.stripName(k) {
			continue
		}
		if stripEmptyOn && v == "" {
			continue
		}
		if dedupOn && seenName(pairs[:np], k) {
			continue
		}
		if np >= len(pairs) {
			return np, false
		}
		pairs[np] = kvPair{k, v}
		np++
	}
	return np, simple
}

// seenName reports whether the recorded pairs already carry k (dedup over survivors).
func seenName(pairs []kvPair, k string) bool {
	for i := range pairs {
		if pairs[i].k == k {
			return true
		}
	}
	return false
}

// appendCanonicalQuerySlowString handles complex queries: url.ParseQuery decoding, then
// canonical sorted pairs with stripping/strip-empty/dedup. Nil policy is nil-safe.
func appendCanonicalQuerySlowString(buf []byte, n int, raw string, p *KeyPolicy) int {
	params, _ := url.ParseQuery(raw)
	keys := make([]string, 0, len(params))
	for k := range params {
		if p.shouldStripParamDecoded(k, params[k]) {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	first := true
	for _, k := range keys {
		vals := params[k]
		// strip-empty before dedup: "a=&a=1" keys as "a=1" — never lose an origin-seen value.
		if p != nil && p.stripEmpty && p.keepParams == nil {
			filtered := vals[:0]
			for _, v := range vals {
				if v != "" {
					filtered = append(filtered, v)
				}
			}
			vals = filtered
			if len(vals) == 0 {
				continue
			}
		}
		if p != nil && p.dedup {
			vals = vals[:1]
		} else {
			sort.Strings(vals)
		}
		for _, v := range vals {
			if !first {
				n = appendByte(buf, n, '&')
			}
			first = false
			n += copyOverflow(buf, n, url.QueryEscape(k))
			n = appendByte(buf, n, '=')
			n += copyOverflow(buf, n, url.QueryEscape(v))
		}
	}
	return n
}

// appendCanonicalHost lowercases the host and strips a default port (:80, :443).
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

// appendCanonicalPath collapses duplicate slashes; "" → "/".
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

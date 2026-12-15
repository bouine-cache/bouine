package cache

import (
	"strings"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// cookieNameScanner matches cookie names in a Cookie header, alloc-free — the engine behind
// bypass_on_cookie_names (#768): token equality, case-insensitive (RFC 6265 §4.1.1), not substring.
type cookieNameScanner struct {
	// names: normalized (trim+lowercase) cookie names, sorted longest-first for early scan stop.
	names []string
	// maxLen: longest listed name; a longer cookie name cannot match any entry.
	maxLen int
	// minLen: shortest listed name; a shorter cookie name cannot match any entry.
	minLen int
}

// newCookieNameScanner normalizes the bypass list (trim+lowercase once; duplicates tolerated —
// matching is idempotent). Empty list → a scanner whose HasCookie is always false.
func newCookieNameScanner(names []string) cookieNameScanner {
	s := cookieNameScanner{}
	if len(names) == 0 {
		return s
	}
	s.names = make([]string, 0, len(names))
	for _, raw := range names {
		n := strings.ToLower(strings.TrimSpace(raw))
		if n != "" {
			s.names = append(s.names, n)
		}
	}
	if len(s.names) == 0 {
		s.names = nil
		return s
	}
	// Longest-first: the scan stops at the first listed name shorter than the candidate.
	for i := 1; i < len(s.names); i++ {
		for j := i; j > 0 && len(s.names[j-1]) < len(s.names[j]); j-- {
			s.names[j-1], s.names[j] = s.names[j], s.names[j-1]
		}
	}
	s.maxLen = len(s.names[0])
	s.minLen = len(s.names[len(s.names)-1])
	return s
}

// empty reports whether the scanner can never match — resolved at build time, free on request path.
func (s cookieNameScanner) empty() bool {
	return len(s.names) == 0
}

// hasCookieName reports whether the Cookie value has a listed name, case-insensitive, zero-alloc.
// Not RFC 6265 §5.4 strict parsing: ';' can't occur inside a value (§4.1.1); '='-names can't match.
func (s cookieNameScanner) hasCookieName(cookieValue string) bool {
	if s.empty() || cookieValue == "" {
		return false
	}
	for pair := range strings.SplitSeq(cookieValue, ";") {
		name, _, _ := strings.Cut(pair, "=")
		if s.nameListed(name) {
			return true
		}
	}
	return false
}

// nameListed reports whether a cookie-pair's name token is listed: trimmed of OWS (RFC 6265 §5.2)
// then compared case-insensitively against the precomputed lowercase list.
func (s cookieNameScanner) nameListed(rawName string) bool {
	// Trim OWS first (RFC 6265 §5.2) — the length gate must see the trimmed token, not raw
	// (raw-length gating missed " session_id" against a 10-byte listed name).
	n := len(rawName)
	for n > 0 && (rawName[n-1] == ' ' || rawName[n-1] == '\t') {
		n--
	}
	off := 0
	for off < n && (rawName[off] == ' ' || rawName[off] == '\t') {
		off++
	}
	name := rawName[off:n]
	if name == "" || len(name) < s.minLen || len(name) > s.maxLen {
		return false
	}
	for _, listed := range s.names {
		if len(listed) < len(name) {
			// Sorted longest-first: every later entry is shorter — cannot match.
			break
		}
		if len(listed) == len(name) && asciiEqualFoldStrings(name, listed) {
			return true
		}
	}
	return false
}

// cookieBypassTriggered: presence trigger + any non-empty Cookie line, or a listed name (#768).
// PeekAll lines — Peek(Cookie) sees only the first (RFC 9110 §5.2); mulHeader is consumed first.
func (h *Handler) cookieBypassTriggered(hdr *fasthttp.RequestHeader) bool {
	if !h.bypassOnCookie && h.bypassCookieNames.empty() {
		return false
	}
	for _, line := range hdr.PeekAll(header.Cookie) {
		if len(line) == 0 {
			continue
		}
		if h.bypassOnCookie || h.bypassCookieNames.hasCookieName(header.BytesToString(line)) {
			return true
		}
	}
	return false
}

// cookieBypassTriggeredRaw is the same trigger for a RawRequest (H1 fast path, gates TryHit): the
// parser keeps Cookie lines separate, so each line's pairs are scanned; shared by both handlers.
func cookieBypassTriggeredRaw(bypassOnCookie bool, scanner cookieNameScanner, req *api.RawRequest) bool {
	if !bypassOnCookie && scanner.empty() {
		return false
	}
	for i := 0; i < req.NHeaders; i++ {
		hdr := &req.Headers[i]
		if !asciiEqualFoldStrings(hdr.Key, "Cookie") {
			continue
		}
		if len(hdr.Value) == 0 {
			continue
		}
		if bypassOnCookie {
			return true
		}
		if scanner.hasCookieName(hdr.Value) {
			return true
		}
	}
	return false
}

// asciiEqualFoldStrings compares two strings case-insensitively for ASCII bytes (cookie names are
// tokens: ASCII-only, RFC 6265 §4.1.1), without strings.EqualFold's Unicode walk.
func asciiEqualFoldStrings(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if 'A' <= ca && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if 'A' <= cb && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

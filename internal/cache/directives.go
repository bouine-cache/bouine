package cache

import (
	"time"

	"github.com/bouine-cache/bouine/pkg/header"
)

// Directives holds parsed Cache-Control directives from a request or response; zero values mean
// absent. The tokenizer lives in pkg/header so L2 can use it without importing L3 (ADR-0053).
type Directives = header.Directives

// ParseCacheControl parses a Cache-Control value into Directives; zero-alloc, in-place scan.
func ParseCacheControl(headerValue string) Directives {
	return header.ParseCacheControl(headerValue)
}

// ParseCacheControlBytes is ParseCacheControl over fasthttp's zero-copy Peek []byte.
func ParseCacheControlBytes(cc []byte) Directives {
	return header.ParseCacheControlBytes(cc)
}

// parseIntNoAlloc parses a non-negative decimal, no allocs; shared with pkg/header.
var parseIntNoAlloc = header.ParseIntNoAlloc

// FreshnessLifetime computes a response's freshness lifetime per RFC 9111 §4.2.1; when
// CDN-Cache-Control is present it takes precedence for shared-cache TTLs (RFC 9213).
func FreshnessLifetime(respCC Directives, getHdr func(string) string) (time.Duration, bool) {
	if cdnCC := getHdr(header.CDNCacheControl); cdnCC != "" {
		cdnD := ParseCacheControl(cdnCC)
		if cdnD.MaxAgeSet {
			return cdnD.MaxAge, true
		}
		if cdnD.NoStore || cdnD.Private {
			return 0, true // blocked by CDN directive
		}
		// CDN-CC present but no TTL directive — treat as expired.
		return 0, true
	}
	if respCC.SMaxAgeSet {
		return respCC.SMaxAge, true
	}
	if respCC.MaxAgeSet {
		return respCC.MaxAge, true
	}
	if exp := getHdr(header.Expires); exp != "" {
		expTime := parseHTTPDate(exp)
		if expTime.IsZero() {
			// Invalid Expires → no freshness info, not expired, so heuristics can still apply.
			return 0, false
		}
		dateStr := getHdr(header.Date)
		dateTime := parseHTTPDate(dateStr)
		if dateTime.IsZero() {
			return 0, false
		}
		return expTime.Sub(dateTime), true
	}
	return 0, false
}

// FreshnessLifetimeH is FreshnessLifetime over a header.Map, so it can detect multiple Expires
// (invalid per RFC 9110 §5.3) and read CDN-Cache-Control.
func FreshnessLifetimeH(respCC Directives, h header.Map) (time.Duration, bool) {
	if cdnCC := h.GetAll(header.CDNCacheControl); cdnCC != "" {
		cdnD := ParseCacheControl(cdnCC)
		if cdnD.MaxAgeSet {
			return cdnD.MaxAge, true
		}
		if cdnD.NoStore || cdnD.Private {
			return 0, true
		}
		return 0, true
	}
	if respCC.SMaxAgeSet {
		return respCC.SMaxAge, true
	}
	if respCC.MaxAgeSet {
		return respCC.MaxAge, true
	}
	expiresVal := h.Get(header.Expires)
	if expiresVal == "" {
		return 0, false
	}
	expTime := parseHTTPDate(expiresVal)
	if expTime.IsZero() {
		// Invalid Expires → no freshness info, not expired (RFC 9111 §4.2.1).
		return 0, false
	}
	dateStr := h.Get(header.Date)
	dateTime := parseHTTPDate(dateStr)
	if dateTime.IsZero() {
		// Absent/invalid Date → use now as the response-date proxy (RFC 9111 §4.2.1).
		dateTime = time.Now()
	}
	return expTime.Sub(dateTime), true
}

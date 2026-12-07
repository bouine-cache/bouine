package cache

import (
	"strings"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// conditional.go handles conditional request machinery's shared
// helpers: ETag matching and quoting, 304 header merging
// (RFC 9111 §3.2), and revalidation conditional headers. The
// client-conditional ladder itself lives in tryConditional304Fast
// (fastheader.go) — one implementation, no Map-shaped twin.

// etagMatch checks if needle matches any ETag in the comma-separated
// list (which may contain "*" or quoted tags). Weak comparison used
// per RFC 9110 §8.8.3.2.
func etagMatch(list, needle string) bool {
	if list == "*" {
		return true
	}
	// Normalize: strip W/ prefix for weak comparison.
	norm := func(s string) string {
		s = strings.TrimSpace(s)
		if len(s) >= 2 && (s[0] == 'W' || s[0] == 'w') && s[1] == '/' {
			s = s[2:]
		}
		return strings.Trim(s, "\"")
	}
	needleNorm := norm(needle)
	for tag := range strings.SplitSeq(list, ",") {
		if norm(tag) == needleNorm {
			return true
		}
	}
	return false
}

// MergeHeaders304 merges headers from a 304 response into the stored
// object per RFC 9111 §3.2. The 304 response's headers update the
// stored response, except for content-specific headers.
func MergeHeaders304(stored *api.Object, resp304Header header.Map) {
	// Skipped headers are content-specific (RFC 9111 §3.2) and must not
	// be updated from a 304. Set-Cookie is excluded because the joined
	// multi-value form is non-conformant per RFC 9110
	// §5.2 and serving stale cookies is a security risk; Set-Login
	// (WICG Sign-In Cookies) carries the same per-user session state
	// and is excluded for the same reason (ADR-0067).
	//
	// Vary is replaced wholesale instead of Set per line: Set writes the
	// first matching entry, so per-line Sets on a stored multi-line Vary
	// clobber the first slot repeatedly and corrupt the stored list
	// (e.g. stored "Vary: Accept-Encoding" + "Vary: X-Region" became
	// "X-Region" twice). RFC 9111 §3.2: the 304's field replaces the
	// stored field, and Vary is list-based so all its field lines move
	// together.
	if resp304Header.Has(header.Vary) {
		for stored.Header.Has(header.Vary) {
			stored.Header.Del(header.Vary)
		}
		resp304Header.Range(func(k, v string) bool {
			if k == header.Vary {
				stored.Header.AppendEntry(k, v)
			}
			return true
		})
	}
	resp304Header.Range(func(k, v string) bool {
		switch k {
		case header.ContentLength, header.ContentEncoding,
			header.TransferEncoding, header.SetCookie, header.SetLogin, header.Vary:
			return true
		case header.ContentType:
			// RFC 9111 §3.2: a 304 updates stored headers, but
			// Content-Type is representation metadata. A 304 carries no
			// Content-Type (it has no body), so merging it would erase
			// the stored value and subsequent HITs would be served with
			// fasthttp's default text/plain — clients render raw HTML.
			// Only replace when the 304 actually carries the field.
			if v != "" {
				stored.Header.Set(k, v)
			}
			return true
		}
		stored.Header.Set(k, v)
		return true
	})
}

// setConditionalHeaders sets If-None-Match and If-Modified-Since on a
// revalidation request from the stored object's validators.
func setConditionalHeaders(set func(key, value string), obj *api.Object) {
	if obj.ETag != "" {
		// Ensure the ETag is properly quoted (RFC 9110 §8.8.3).
		etag := quoteETag(obj.ETag)
		set(header.IfNoneMatch, etag)
	}
	if !obj.LastModified.IsZero() {
		set(header.IfModifiedSince,
			obj.LastModified.UTC().Format(httpTimeFormat))
	}
}

// quoteETag ensures an ETag value is properly quoted. Unquoted ETags
// like "abcdef" become "\"abcdef\"". Weak ETags like W/"abcdef" are
// left as-is. Already-quoted ETags are returned unchanged.
func quoteETag(etag string) string {
	if etag == "" {
		return etag
	}
	// Already quoted (starts with " or W/).
	if etag[0] == '"' || (len(etag) >= 2 && (etag[0] == 'W' || etag[0] == 'w') && etag[1] == '/') {
		return etag
	}
	return "\"" + etag + "\""
}

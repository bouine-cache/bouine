package cache

import (
	"strings"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// etagMatch reports whether needle matches any ETag in a comma-separated list ("*" or
// quoted tags); weak comparison per RFC 9110 §8.8.3.2.
func etagMatch(list, needle string) bool {
	if list == "*" {
		return true
	}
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

// MergeHeaders304 merges a 304's headers into the stored object per RFC 9111 §3.2,
// except content-specific headers.
func MergeHeaders304(stored *api.Object, resp304Header header.Map) {
	// Vary is replaced wholesale: per-line Set clobbers a multi-line stored Vary (RFC 9111 §3.2).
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
		// Content-specific; Set-Cookie/Set-Login are session state (ADR-0067, RFC 9110 §5.2).
		switch k {
		case header.ContentLength, header.ContentEncoding,
			header.TransferEncoding, header.SetCookie, header.SetLogin, header.Vary:
			return true
		case header.ContentType:
			// A 304 has no body: an empty Content-Type would erase the stored one (RFC 9111 §3.2).
			if v != "" {
				stored.Header.Set(k, v)
			}
			return true
		}
		stored.Header.Set(k, v)
		return true
	})
}

// setConditionalHeaders sets If-None-Match and If-Modified-Since on a revalidation request
// from the stored object's validators.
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

// quoteETag quotes unquoted ETags; weak and already-quoted pass through (RFC 9110 §8.8.3).
func quoteETag(etag string) string {
	if etag == "" {
		return etag
	}
	if etag[0] == '"' || (len(etag) >= 2 && (etag[0] == 'W' || etag[0] == 'w') && etag[1] == '/') {
		return etag
	}
	return "\"" + etag + "\""
}

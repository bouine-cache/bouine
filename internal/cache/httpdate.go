package cache

import (
	"strconv"
	"strings"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// httpTimeFormat is the RFC 1123 date format used in HTTP headers.
const httpTimeFormat = "Mon, 02 Jan 2006 15:04:05 GMT"

// HeuristicTTL computes a heuristic freshness lifetime per RFC 9111 §4.2.2: 10% of the interval
// between Date (or now) and Last-Modified; 0 when not applicable.
func HeuristicTTL(h header.Map, now time.Time) time.Duration {
	lm := h.Get(header.LastModified)
	if lm == "" {
		return 0
	}
	lmTime := parseHTTPDate(lm)
	if lmTime.IsZero() {
		return 0
	}
	// Date as reference keeps the lifetime stable across hops and cache holds (RFC 9111 §4.2.2).
	refTime := now
	if dateStr := h.Get(header.Date); dateStr != "" {
		if dt := parseHTTPDate(dateStr); !dt.IsZero() {
			refTime = dt
		}
	}
	age := refTime.Sub(lmTime)
	if age <= 0 {
		return 0
	}
	return age / 10
}

// ComputeAge calculates the Age header value per RFC 9111 §4.2.3.
func ComputeAge(obj *api.Object, now time.Time) time.Duration {
	age := now.Sub(obj.StoredAt)
	// Prefer pre-stored OriginAge over re-parsing per hit; legacy falls back to the header.
	age += effectiveOriginAge(obj)
	return age
}

// correctedInitialAge computes a fresh response's initial age per RFC 9111 §4.2.3: max(apparent_age
// from Date skew, age_value + response_delay) — a slow origin ages the response on arrival.
func correctedInitialAge(originAge, responseDelay time.Duration, dateStr string, received time.Time) time.Duration {
	corrected := originAge + responseDelay
	if dateStr != "" {
		if dt := parseHTTPDate(dateStr); !dt.IsZero() && !dt.After(received) {
			if apparent := received.Sub(dt); apparent > corrected {
				corrected = apparent
			}
		}
	}
	// Truncate to whole seconds (RFC 9111 §5.1): sub-second jitter must not shave the lifetime.
	return corrected.Truncate(time.Second)
}

// setCorrectedAgeHeader writes the Age header for a fresh origin response per RFC 9111 §4.2.3/§5.1:
// the corrected initial age replaces any raw origin Age. Zero-alloc when Age/Date are absent.
func setCorrectedAgeHeader(dst *fasthttp.ResponseHeader, lh headerLookup, delay time.Duration) {
	age := correctedInitialAge(parseOriginAge(lh), delay, lh.Get(header.Date), time.Now())
	var ageBuf [16]byte
	dst.SetCanonical(header.S2b(header.Age), strconv.AppendInt(ageBuf[:0], int64(age.Seconds()), 10))
}

// parseOriginAge parses Age, handling malformed values per RFC 9110 §5.6.1: invalid, negative, or
// non-integer values return 0; values > 2^31 are treated as stale (RFC 9111 §5.1).
func parseOriginAge[H headerGetter](h H) time.Duration {
	ageStr := strings.TrimSpace(h.Get(header.Age))
	if ageStr == "" {
		return 0
	}
	// RFC 9111 §5.1: delta-seconds has no decimal point; other suffixes are tolerated.
	for i := 0; i < len(ageStr); i++ {
		if ageStr[i] == '.' {
			return 0
		}
	}
	secs, ok := parseIntNoAlloc(ageStr)
	if !ok || secs < 0 {
		return 0
	}
	// RFC 9111 §5.1: if Age > 2^31, treat as stale (very large).
	if secs > 2147483648 {
		return time.Duration(2147483648) * time.Second
	}
	return time.Duration(secs) * time.Second
}

// parseHTTPDate tries RFC 1123, RFC 850, ANSI C asctime, and case-insensitive timezones;
// zero time on failure. Rejects odd time fields and (for comma formats) double spaces.
func parseHTTPDate(s string) time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}
	}
	if !validHTTPTimeField(s) {
		return time.Time{}
	}
	// asctime legitimately double-spaces single-digit days; reject only comma (RFC 1123/850) forms.
	if strings.Contains(s, ",") && strings.Contains(s, "  ") {
		return time.Time{}
	}
	s = normalizeTZ(s)

	formats := []string{
		httpTimeFormat,                  // RFC 1123
		time.RFC850,                     // "Monday, 02-Jan-06 15:04:05 MST"
		"Mon Jan  2 15:04:05 2006",      // ANSI C asctime
		"Mon, 2 Jan 2006 15:04:05 GMT",  // single-digit day
		"Mon,  2 Jan 2006 15:04:05 GMT", // double-space before day
	}
	for _, fmt := range formats {
		if t, err := time.Parse(fmt, s); err == nil {
			return t
		}
	}
	return time.Time{}
}

// validHTTPTimeField checks the HH:MM:SS fields are 2-digit: rejects "0:00:00", accepts "00:00:00".
func validHTTPTimeField(s string) bool {
	idx := strings.Index(s, ":")
	if idx < 2 {
		return true // no colon or too early — let time.Parse decide
	}
	if s[idx-2] < '0' || s[idx-2] > '9' {
		return false // 1-digit hour: the char 2 positions before ':' is not a digit
	}
	return true
}

// normalizeTZ uppercases a trailing "gmt" so "gmt" and "Gmt" become "GMT".
func normalizeTZ(s string) string {
	if len(s) >= 3 {
		tail := s[len(s)-3:]
		if strings.EqualFold(tail, "gmt") {
			s = s[:len(s)-3] + "GMT"
		}
	}
	return s
}

// statusMessage returns the standard HTTP status text for a status code.
//
//nolint:gocyclo // switch-case is inherently branchy
func statusMessage(code int) string {
	switch code {
	case 200:
		return "OK"
	case 201:
		return "Created"
	case 204:
		return "No Content"
	case 206:
		return "Partial Content"
	case 301:
		return "Moved Permanently"
	case 302:
		return "Found"
	case 304:
		return "Not Modified"
	case 307:
		return "Temporary Redirect"
	case 308:
		return "Permanent Redirect"
	case 400:
		return "Bad Request"
	case 401:
		return "Unauthorized"
	case 403:
		return "Forbidden"
	case 404:
		return "Not Found"
	case 405:
		return "Method Not Allowed"
	case 406:
		return "Not Acceptable"
	case 413:
		return "Request Entity Too Large"
	case 416:
		return "Range Not Satisfiable"
	case 429:
		return "Too Many Requests"
	case 500:
		return "Internal Server Error"
	case 502:
		return "Bad Gateway"
	case 503:
		return "Service Unavailable"
	case 504:
		return "Gateway Timeout"
	default:
		return "Unknown"
	}
}

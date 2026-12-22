package cdn

import (
	"crypto/rand"
	"encoding/binary"
	"strconv"
	"time"
)

const (
	// MaxInCallRetries is how many times a purge call is repeated on the spot after a
	// transport error, a 429 or a 5xx.
	MaxInCallRetries = 2
	// MaxRetryAfter caps the wait a provider asks for before the next call. A mistyped or
	// hostile value such as Retry-After: 999999999 would otherwise park the caller for years.
	MaxRetryAfter = 60 * time.Second
	jitterRatio   = 0.25
	// float53 is 2^53: a uint64 masked to 53 bits and divided by it is uniform in [0, 1).
	float53 = 1 << 53
)

// httpTimeFormat is the format of an HTTP-date (RFC 9110 §5.6.7), the one Retry-After uses.
const httpTimeFormat = "Mon, 02 Jan 2006 15:04:05 GMT"

// RetryAfter converts a Retry-After header value, delta-seconds or an HTTP-date, into the
// wait left at now, capped at MaxRetryAfter. A value it cannot read gives 0.
func RetryAfter(value string, now time.Time) time.Duration {
	if value == "" {
		return 0
	}
	var wait time.Duration
	if seconds, err := strconv.Atoi(value); err == nil {
		wait = time.Duration(seconds) * time.Second
	} else if at, err := time.Parse(httpTimeFormat, value); err == nil {
		wait = at.Sub(now)
	} else {
		return 0
	}
	return min(max(wait, 0), MaxRetryAfter)
}

// RetryAfterSeconds converts a timestamp in Unix seconds, the form the Fastly-RateLimit-Reset
// header uses, into the wait left at now, capped at MaxRetryAfter. A value it cannot read gives
// 0.
func RetryAfterSeconds(value []byte, now time.Time) time.Duration {
	seconds, err := strconv.ParseInt(string(value), 10, 64)
	if err != nil {
		return 0
	}
	return min(max(time.Unix(seconds, 0).Sub(now), 0), MaxRetryAfter)
}

// Jitter moves a delay by at most a quarter in either direction, so callers that failed
// together do not retry together.
func Jitter(d time.Duration) time.Duration {
	return d + time.Duration(float64(d)*jitterRatio*(2*randomFloat64()-1))
}

func randomFloat64() float64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0.5
	}
	return float64(binary.LittleEndian.Uint64(b[:])&(float53-1)) / float53
}

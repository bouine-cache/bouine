package cloudflare

import (
	"errors"
	"fmt"
	"time"

	cfsdk "github.com/cloudflare/cloudflare-go/v4"

	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/pkg/header"
)

// httpStatusCoder is implemented by *cfsdk.Error and also by test fakes.
type httpStatusCoder interface {
	error
	HTTPStatus() int
}

// tryDecision is the outcome of a purge call: try again after delay, or stop with finalError.
type tryDecision struct {
	finalError   error
	attempt      int
	delay        time.Duration
	defaultDelay time.Duration
	shouldTry    bool
}

func firstTry(defaultDelay time.Duration) tryDecision {
	return tryDecision{shouldTry: true, defaultDelay: defaultDelay}
}

// next decides what follows a failed call. Transport errors, 429 and 5xx are retried
// cdn.MaxInCallRetries times; a 429 waits the Retry-After the API asked for.
func (d tryDecision) next(err error) tryDecision {
	var statusCode int
	var retryAfter time.Duration

	var apiErr *cfsdk.Error
	if errors.As(err, &apiErr) {
		statusCode = apiErr.StatusCode
		if apiErr.Response != nil {
			retryAfter = cdn.RetryAfter(apiErr.Response.Header.Get(header.RetryAfter), time.Now())
		}
	} else {
		var sc httpStatusCoder
		if !errors.As(err, &sc) {
			// Network error (DNS, connection refused, TCP reset, TLS handshake, timeout):
			// transient, so the purge is worth sending again.
			if d.attempt < cdn.MaxInCallRetries {
				return tryDecision{
					shouldTry: true, attempt: d.attempt + 1,
					delay:        cdn.Jitter(d.defaultDelay),
					defaultDelay: d.defaultDelay,
				}
			}
			return tryDecision{finalError: fmt.Errorf("cloudflare: network error after %d retries: %w", d.attempt, err)}
		}
		statusCode = sc.HTTPStatus()
	}

	switch {
	case statusCode == 429 && d.attempt < cdn.MaxInCallRetries:
		delay := retryAfter
		if delay <= 0 {
			delay = d.defaultDelay
		}
		return tryDecision{
			shouldTry: true, attempt: d.attempt + 1,
			delay: cdn.Jitter(delay), defaultDelay: d.defaultDelay,
		}
	case statusCode == 429:
		return tryDecision{finalError: &RateLimitError{RetryAfter: retryAfter}}
	case statusCode >= 500 && d.attempt < cdn.MaxInCallRetries:
		return tryDecision{
			shouldTry: true, attempt: d.attempt + 1,
			delay: cdn.Jitter(d.defaultDelay), defaultDelay: d.defaultDelay,
		}
	default:
		return tryDecision{finalError: fmt.Errorf("cloudflare: API error %d: %w", statusCode, err)}
	}
}

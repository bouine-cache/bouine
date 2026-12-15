package cache

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/valyala/fasthttp"
)

// isUpstreamTimeout reports whether an origin fetch error is a timeout: fasthttp ErrTimeout,
// context/os deadline sentinels, else a message match (must agree with origin's timeout label).
func isUpstreamTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, fasthttp.ErrTimeout) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	if errors.Is(err, ErrFetchShed) {
		return false // shed: fetch was never dispatched, not a timeout
	}
	s := err.Error()
	return strings.Contains(s, "timeout") || strings.Contains(s, "deadline")
}

// writeUpstreamError writes the client-facing response for a failed origin fetch: 504 Gateway
// Timeout (RFC 9110 §15.6.5) on timeout, 502 otherwise; shed 503s never route here.
func writeUpstreamError(ctx *fasthttp.RequestCtx, err error) {
	// ctx.Error resets the response; callers write attribution headers after this returns.
	if isUpstreamTimeout(err) {
		ctx.Error("upstream timeout", fasthttp.StatusGatewayTimeout)
		return
	}
	ctx.Error("upstream error", fasthttp.StatusBadGateway)
}

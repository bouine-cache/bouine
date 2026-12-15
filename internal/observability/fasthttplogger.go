package observability

import (
	"fmt"
	"strings"
)

// fasthttpPermanentAcceptErr is the accept-loop permanent-error prefix — the
// listener is dying, not degraded. Anchored to fasthttp@v1.74.0 server.go:2137;
// matched with HasPrefix (fasthttp appends the wrapped error).
const fasthttpPermanentAcceptErr = "Permanent error when accepting new connections"

// fasthttpPipelineErr is the prefix of the only message the fasthttp.PipelineClient
// worker logs (client.go:3038); what follows is the %q-quoted peer address, then
// `"): "`, then the formatted transport error.
const fasthttpPipelineErr = "error in PipelineClient("

// fasthttpClientDebugErrs are client-side transport errors that are routine
// teardown or bouine's own retirement mechanics, forwarded at Debug so they stay
// out of Info-level pipelines: EOF (peer closing), broken pipe (local write half
// on that closed socket) — the steady drip of rolling restarts and idle reaping —
// and "peer address retired" (the PeerFetcher's parked dial after Close; the
// pipeline worker's bounded 1 Hz restart loop spins until exit by design).
// Sustained peer degradation is owned by the per-address failure breaker
// (bouine_peer_blacklisted), not logs.
var fasthttpClientDebugErrs = []string{
	"peer address retired",
	"EOF",
	"write: broken pipe",
}

// isFastHTTPClientDebugErr reports whether a client-side pipeline error is
// routine teardown noise (Debug) rather than a degraded peer (Warn).
func isFastHTTPClientDebugErr(errText string) bool {
	for _, s := range fasthttpClientDebugErrs {
		if strings.Contains(errText, s) {
			return true
		}
	}
	return false
}

// FastHTTPLogger implements fasthttp.Logger by re-emitting fasthttp's printf-style
// internal diagnostics as structured records tagged with component — without it
// they go to raw stderr, bypassing slog. Classification from known message
// shapes: listener-fatal accept errors at Error, everything else at Warn (fasthttp
// filters benign per-connection errors unless LogAllErrors, which bouine never
// sets); messages are forwarded verbatim. Only covers connections served by
// fasthttp's own worker pool — the H1 fast path (h1parser) discards per-connection
// errors by design.
type FastHTTPLogger struct {
	logger    Logger
	component string
	// clientSide marks adapters on fasthttp clients (PipelineClient workers):
	// client messages carry an inner transport error classifying the record
	// (routine teardown → Debug, degraded peer → Warn); server messages stay
	// at Warn unless the accept loop is dying (Error).
	clientSide bool
}

// NewFastHTTPLogger returns a fasthttp.Logger for server structs, tagging each
// record with component ("http", "https", "admin"); nil logger → NoopLogger.
func NewFastHTTPLogger(logger Logger, component string) FastHTTPLogger {
	return FastHTTPLogger{logger: ResolveLogger(logger), component: component}
}

// NewFastHTTPClientLogger returns a fasthttp.Logger for client structs
// (PipelineClient): known-benign transport errors log at Debug, the rest at
// Warn. nil logger → NoopLogger.
func NewFastHTTPClientLogger(logger Logger, component string) FastHTTPLogger {
	return FastHTTPLogger{logger: ResolveLogger(logger), component: component, clientSide: true}
}

// Printf implements fasthttp.Logger; called only on fasthttp error paths, never
// the hot path.
func (l FastHTTPLogger) Printf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if strings.HasPrefix(msg, fasthttpPermanentAcceptErr) {
		l.logger.Error(msg, "component", l.component)
		return
	}
	if l.clientSide {
		// The %q-quoted peer address ends at the first `"): `; unknown transport
		// errors mean a degraded peer and stay at Warn — never silence an
		// unrecognized client error shape.
		if rest, ok := strings.CutPrefix(msg, fasthttpPipelineErr); ok {
			if _, errText, ok := strings.Cut(rest, "\"): "); ok {
				if isFastHTTPClientDebugErr(errText) {
					l.logger.Debug(msg, "component", l.component)
					return
				}
			}
		}
	}
	l.logger.Warn(msg, "component", l.component)
}

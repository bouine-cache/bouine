package tracing

import (
	"context"

	"github.com/valyala/fasthttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// fasthttpHeaderCarrier adapts *fasthttp.RequestHeader to otel's
// propagation.TextMapCarrier, letting the W3C propagator inject/extract trace
// headers without converting to net/http's map form. Peek returns the first
// value (case-insensitive) and Set replaces all values — the same semantics as
// propagation.HeaderCarrier for single-valued keys like traceparent/tracestate.
type fasthttpHeaderCarrier struct {
	h *fasthttp.RequestHeader
}

// Ensure fasthttpHeaderCarrier implements propagation.TextMapCarrier.
var _ propagation.TextMapCarrier = fasthttpHeaderCarrier{}

// Get returns the value for the key, or "" when absent.
func (c fasthttpHeaderCarrier) Get(key string) string {
	return string(c.h.Peek(key))
}

// Set sets the value for the key, replacing any existing value.
func (c fasthttpHeaderCarrier) Set(key, value string) {
	c.h.Set(key, value)
}

// Keys returns all header keys; fasthttp.RequestHeader has no Keys method, so
// every header is visited and collected.
func (c fasthttpHeaderCarrier) Keys() []string {
	var keys []string
	for k := range c.h.All() {
		keys = append(keys, string(k))
	}
	return keys
}

// InjectFastHTTP stamps W3C TraceContext (traceparent/tracestate) and Baggage
// headers into req for the upstream origin. No-op when no tracer is configured
// or the context has no active span.
func InjectFastHTTP(ctx context.Context, req *fasthttp.Request) {
	if !tracerEnabled.Load() {
		return
	}
	otel.GetTextMapPropagator().Inject(ctx, fasthttpHeaderCarrier{h: &req.Header})
}

// ExtractFastHTTP extracts W3C TraceContext from an incoming request header and
// returns the enriched context; no-op when no propagator is configured.
func ExtractFastHTTP(ctx context.Context, h *fasthttp.RequestHeader) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, fasthttpHeaderCarrier{h: h})
}

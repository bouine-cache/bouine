package tracing

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// TestFasthttpHeaderCarrier pins the TextMapCarrier semantics over
// *fasthttp.RequestHeader: Get is case-insensitive (Peek), Set replaces all
// values, Keys lists every header.
func TestFasthttpHeaderCarrier(t *testing.T) {
	t.Parallel()
	var req fasthttp.Request
	req.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	req.Header.Set("X-Other", "v")

	c := fasthttpHeaderCarrier{h: &req.Header}
	assert.Equal(t, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", c.Get("traceparent"),
		"Peek is case-insensitive")
	assert.Equal(t, "", c.Get("missing"))

	c.Set("X-Other", "replaced")
	assert.Equal(t, "replaced", c.Get("X-Other"), "Set replaces existing values")
	c.Set("X-New", "n")
	assert.Equal(t, "n", c.Get("X-New"))

	keys := c.Keys()
	assert.Contains(t, keys, "Traceparent")
	assert.Contains(t, keys, "X-Other")
	assert.Contains(t, keys, "X-New")
}

// TestInjectExtractFastHTTP pins the W3C roundtrip: a span context injected
// into a fasthttp request must extract back to the same trace ID.
func TestInjectExtractFastHTTP(t *testing.T) {
	// Not parallel: this test mutates the package globals (tracerEnabled,
	// the otel propagator); non-parallel tests never overlap parallel ones.
	prevProp := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prevProp) })

	prevEnabled := tracerEnabled.Load()
	tracerEnabled.Store(true)
	t.Cleanup(func() { tracerEnabled.Store(prevEnabled) })

	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	require.NoError(t, err)
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	var req fasthttp.Request
	InjectFastHTTP(ctx, &req)
	assert.Equal(t, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		string(req.Header.Peek("traceparent")), "inject stamps the W3C traceparent")

	// Disabled tracer: no-op.
	tracerEnabled.Store(false)
	var req2 fasthttp.Request
	InjectFastHTTP(ctx, &req2)
	assert.Empty(t, req2.Header.Peek("traceparent"), "no tracer configured → no injection")
	tracerEnabled.Store(true)

	var in fasthttp.Request
	in.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	out := ExtractFastHTTP(context.Background(), &in.Header)
	got := trace.SpanContextFromContext(out)
	assert.Equal(t, traceID, got.TraceID(), "extract recovers the trace ID")
	assert.Equal(t, spanID, got.SpanID())
	assert.True(t, got.IsSampled())
}

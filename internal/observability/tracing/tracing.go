// Package tracing provides OpenTelemetry span instrumentation for the data-plane
// layers: each layer wraps its inbound handler with one span, so traces show
// L1 → L2 → L4 → L5 as nested children. A nil tracer is always safe — all helpers
// no-op when the SDK is not configured.
package tracing

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/valyala/fasthttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.27.0"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "bouine"

// shutdownTimeout bounds the tracer provider flush on process exit.
const shutdownTimeout = 5 * time.Second

// Span re-exports otel's trace.Span so L3 code can hold and end spans without
// importing go.opentelemetry.io directly (depguard).
type Span = trace.Span

// otelUserValueKey is where FastHTTPMiddleware stores the server span context:
// Background-based, so safe to retain past handler return (unlike RequestCtx).
const otelUserValueKey = "otel.ctx"

// tracerEnabled is set when InitTracer configures a real exporter; when false,
// StartSpan no-ops without touching the OTel global tracer, saving ~3 allocations
// per fetch on the miss path.
var tracerEnabled atomic.Bool

// Enabled reports whether InitTracer configured a real exporter. Data-plane
// fast paths read it to decline spans they cannot parent correctly (no
// middleware ran to extract the client context); the middleware itself keeps
// its own zero-alloc inline check.
func Enabled() bool {
	return tracerEnabled.Load()
}

// hoistMode records what InitTracer's sampler deterministically drops, so the
// middleware and origin-span helpers skip attribute building and the SDK Start
// call for requests the sampler provably will not record. It is the mirror of
// the sampler InitTracer installs and is only written by InitTracer: a directly
// installed provider (tests, tracingtest) leaves it at hoistNone, degrading to
// unconditional SDK calls.
type hoistMode int32

const (
	// hoistNone mirrors AlwaysSample: every span records, nothing to hoist.
	hoistNone hoistMode = iota
	// hoistAll mirrors NeverSample: nothing records, ever.
	hoistAll
	// hoistUnsampledParent mirrors ParentBased(TraceIDRatioBased): an unsampled
	// parent (remote or local) deterministically drops the child, so the whole
	// span pipeline can be skipped for it.
	hoistUnsampledParent
)

var samplerHoist atomic.Int32

// Tracer returns the global tracer under the bouine instrumentation name.
func Tracer() trace.Tracer {
	return otel.Tracer(tracerName)
}

// FastHTTPMiddleware wraps a fasthttp.RequestHandler with an OTel span named
// spanName, inheriting trace context from the incoming W3C TraceContext headers.
// The sampler's drop decision is hoisted ahead of attribute building (finding F4):
// where the drop is provable (NeverSample; ParentBased with an unsampled parent)
// the SDK Start call is skipped too; for indeterminate cases (root spans under a
// ratio sampler) the span starts bare and sets attributes only when recording.
// No tracer configured → the handler runs untouched.
func FastHTTPMiddleware(spanName string, next fasthttp.RequestHandler) fasthttp.RequestHandler {
	t := Tracer()
	return func(ctx *fasthttp.RequestCtx) {
		if !tracerEnabled.Load() {
			next(ctx)
			return
		}
		scheme := "http"
		if ctx.IsTLS() {
			scheme = "https"
		}
		// Extract on context.Background(), NOT the RequestCtx: fasthttp resets the
		// ctx after the handler returns, and a RequestCtx in the span's parent chain
		// would let the ReverseProxy transport goroutine (which outlives the handler)
		// touch freed RequestCtx memory.
		extractedCtx := ExtractFastHTTP(context.Background(), &ctx.Request.Header)
		switch hoistMode(samplerHoist.Load()) {
		case hoistAll:
			// NeverSample drops every span but still publishes the parent context so
			// downstream origin spans keep the (unsampled) trace-id chain.
			ctx.SetUserValue(otelUserValueKey, extractedCtx)
			next(ctx)
			return
		case hoistUnsampledParent:
			// An unsampled remote parent deterministically drops the child; keep
			// publishing extractedCtx so children and logs can still read the trace ID
			// without a span being created.
			if sc := trace.SpanContextFromContext(extractedCtx); sc.IsRemote() && !sc.IsSampled() {
				ctx.SetUserValue(otelUserValueKey, extractedCtx)
				next(ctx)
				return
			}
		}
		spanCtx, span := t.Start(extractedCtx, spanName,
			trace.WithSpanKind(trace.SpanKindServer),
		)
		if span.IsRecording() {
			span.SetAttributes(
				attribute.String("http.method", string(ctx.Method())),
				attribute.String("http.scheme", scheme),
				attribute.String("http.host", string(ctx.Host())),
				attribute.String("http.path", string(ctx.Path())),
			)
		}
		defer span.End()
		ctx.SetUserValue(otelUserValueKey, spanCtx)
		next(ctx)
	}
}

// SpanContextFromRequest returns the span context stored by FastHTTPMiddleware,
// or Background when the request never passed through it; never the RequestCtx.
func SpanContextFromRequest(ctx *fasthttp.RequestCtx) context.Context {
	if c, ok := ctx.UserValue(otelUserValueKey).(context.Context); ok {
		return c
	}
	return context.Background()
}

// StartOriginSpan starts the "bouine.origin" span for an origin fetch, parented
// on the client's trace; method/path are []byte so the disabled path converts
// nothing, route is the bounded route label (never the raw path). The sampler-drop
// hoist mirrors FastHTTPMiddleware (finding F4): provable drops skip the span
// pipeline, indeterminate parents start bare and set attributes only when
// recording.
func StartOriginSpan(parent context.Context, method, path []byte, pool, route string) (context.Context, trace.Span) {
	if !tracerEnabled.Load() {
		return parent, trace.SpanFromContext(parent)
	}
	switch hoistMode(samplerHoist.Load()) {
	case hoistAll:
		return parent, trace.SpanFromContext(parent)
	case hoistUnsampledParent:
		if sc := trace.SpanContextFromContext(parent); sc.IsValid() && !sc.IsSampled() {
			return parent, trace.SpanFromContext(parent)
		}
	}
	ctx, span := Tracer().Start(parent, "bouine.origin")
	if span.IsRecording() {
		attrs := make([]attribute.KeyValue, 0, 4)
		attrs = append(attrs,
			attribute.String("http.method", string(method)),
			attribute.String("http.path", string(path)),
		)
		if pool != "" {
			attrs = append(attrs, attribute.String("upstream_pool", pool))
		}
		if route != "" {
			attrs = append(attrs, attribute.String("http.route", route))
		}
		span.SetAttributes(attrs...)
	}
	return ctx, span
}

// StartSpan starts a child span in ctx and returns the enriched context; the
// caller must call span.End(). No tracer configured → no-op, zero allocation.
func StartSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	if !tracerEnabled.Load() {
		return ctx, trace.SpanFromContext(ctx)
	}
	ctx, span := Tracer().Start(ctx, name,
		trace.WithAttributes(attrs...),
	)
	return ctx, span
}

// TracerEnabled reports whether InitTracer configured a real tracer; hot paths
// use it to skip span-creation overhead when tracing is off.
func TracerEnabled() bool {
	return tracerEnabled.Load()
}

// RecordError records err on span and sets the status to Error; nil-safe.
func RecordError(span trace.Span, err error) {
	if err == nil || span == nil {
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

// InitTracer configures the global OTel TracerProvider from cfg; empty endpoint
// keeps the no-op provider. The returned shutdown function must be called on
// process exit to flush buffered spans.
func InitTracer(ctx context.Context, cfg TracingConfig) (func(), error) {
	if cfg.Endpoint == "" {
		return func() {}, nil
	}
	tracerEnabled.Store(true)
	// otlptracehttp.WithEndpoint wants host:port without a scheme; strip a
	// http(s):// prefix some env vars and YAML configs carry.
	endpoint := strings.TrimPrefix(cfg.Endpoint, "https://")
	endpoint = strings.TrimPrefix(endpoint, "http://")
	exp, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint(endpoint),
		otlptracehttp.WithInsecure(), // use http:// by default; caller can override with https://
	)
	if err != nil {
		return func() {}, fmt.Errorf("otlp exporter: %w", err)
	}

	// ParentBased(TraceIDRatioBased) fixes trace stitching for chains that arrive
	// sampled (CDN → L1 → L2): the bare TraceIDRatioBased ignored the sampled flag
	// and could silently drop hops (finding F4/D2). The hoist mode published
	// alongside is the mirror of this choice; both must change together.
	sample := sdktrace.AlwaysSample()
	hoist := hoistNone
	if cfg.SamplingRate > 0 && cfg.SamplingRate < 1 {
		sample = sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SamplingRate))
		hoist = hoistUnsampledParent
	} else if cfg.SamplingRate == 0 {
		sample = sdktrace.NeverSample()
		hoist = hoistAll
	}
	samplerHoist.Store(int32(hoist))

	svcName := cfg.ServiceName
	if svcName == "" {
		svcName = "bouine"
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithSampler(sample),
		sdktrace.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName(svcName),
		)),
	)
	otel.SetTracerProvider(tp)
	// Install W3C TraceContext + Baggage globally so InjectHTTP can stamp outbound
	// upstream requests with traceparent headers.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	// Shutdown flushes past the init ctx's lifetime: fresh context, explicit deadline.
	shutdown := func() { //nolint:contextcheck // daemon-lifetime shutdown, init ctx must not be captured
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		_ = tp.Shutdown(shutdownCtx)
	}
	return shutdown, nil
}

// TracingConfig holds the OTel export configuration loaded from YAML.
//
//nolint:revive // TracingConfig name is intentional; avoids ambiguity with config.TracingConfig
type TracingConfig struct {
	// Endpoint is the OTLP/HTTP collector endpoint, e.g. "http://otel-collector:4318".
	// Empty string disables exporting (no-op tracer).
	Endpoint string `yaml:"endpoint"`
	// ServiceName is the service.name resource attribute. Defaults to "bouine".
	ServiceName string `yaml:"service_name"`
	// SamplingRate is a float in [0, 1]. 0 = never sample, 1 = always sample (default).
	SamplingRate float64 `yaml:"sampling_rate"`
}

// EnableForTest toggles span creation for tests that install their own tracer
// provider; production code must use InitTracer.
func EnableForTest(enabled bool) {
	tracerEnabled.Store(enabled)
}

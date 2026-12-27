package observability

import (
	"bufio"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/header"
)

// TestFastHTTPMiddleware_DoesNotBlockOnStreamedBody pins the fix for the SSE
// hang: the metrics tail must never materialize the response body. The tail
// used to call ctx.Response.Body(), which reads the whole body stream into
// memory before the socket write — on an endless stream (SSE) the middleware
// blocked forever and the client received nothing; on any streamed miss the
// client's first byte waited for the full body. The handler installs a body
// stream that parks; the middleware must return while the stream is parked.
func TestFastHTTPMiddleware_DoesNotBlockOnStreamedBody(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := NewDataPlaneMetrics(reg)

	streamParked := make(chan struct{})
	release := make(chan struct{})
	defer close(release)

	h := m.FastHTTPMiddleware(func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.XCache, "MISS")
		ctx.SetStatusCode(fasthttp.StatusOK)
		ctx.Response.SetBodyStreamWriter(func(w *bufio.Writer) {
			close(streamParked)
			<-release // hold the stream open like an endless event stream
			_, _ = w.Write([]byte("data: x\n\n"))
			_ = w.Flush()
		})
	})

	ctx := &fasthttp.RequestCtx{}
	ctx.Request.SetRequestURI("/sse")
	ctx.Request.Header.SetMethod("GET")

	done := make(chan struct{})
	go func() {
		h(ctx)
		close(done)
	}()

	select {
	case <-streamParked:
	case <-time.After(5 * time.Second):
		t.Fatal("body stream never started")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("middleware blocked on a parked body stream: the tail materialized the streamed body (SSE would hang)")
	}
}

// TestResponseBytesOut pins the size reporting contract of the metrics tail:
// buffered bodies report the exact length; streamed bodies report the declared
// Content-Length (exact for content-length framed fills) and never read the
// stream; chunked/unknown-length streams (SSE, compressed fills) report 0.
func TestResponseBytesOut(t *testing.T) {
	t.Parallel()

	t.Run("buffered body reports exact length", func(t *testing.T) {
		t.Parallel()
		resp := &fasthttp.Response{}
		resp.SetBody([]byte("hello"))
		assert.Equal(t, float64(5), responseBytesOut(resp))
	})

	t.Run("streamed body with declared length reports the length without reading", func(t *testing.T) {
		t.Parallel()
		resp := &fasthttp.Response{}
		// Production order: the stream writer is staged, then the cache layer
		// restores the declared length (stageBodyStreamWriter) — the metrics
		// tail sees a streamed response that still carries Content-Length.
		resp.SetBodyStreamWriter(func(w *bufio.Writer) {
			// Never writes: the size must come from the header, not the stream.
		})
		resp.Header.SetContentLength(37)
		assert.Equal(t, float64(37), responseBytesOut(resp))
	})

	t.Run("chunked stream reports zero", func(t *testing.T) {
		t.Parallel()
		resp := &fasthttp.Response{}
		resp.SetBodyStreamWriter(func(w *bufio.Writer) {
			_, _ = w.Write([]byte("data: x\n\n"))
			_ = w.Flush()
		})
		// SetBodyStreamWriter resets ContentLength to -1 (chunked framing).
		require.Less(t, resp.Header.ContentLength(), 0)
		assert.Equal(t, float64(0), responseBytesOut(resp))
	})
}

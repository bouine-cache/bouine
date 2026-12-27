package cache

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/header"
)

// streamCLFastClient exposes the origin body as a stream with a KNOWN Content-Length,
// mirroring what the production PoolFastClient produces when resp.StreamBody=true (the
// same mechanism doFetchStream relies on for cacheable misses). contentLocation, when
// non-empty, sets Content-Location (which must force the full-buffer path).
type streamCLFastClient struct {
	handler         fasthttp.RequestHandler
	contentLocation string
}

func (c *streamCLFastClient) Do(ctx context.Context, req *fasthttp.Request, resp *fasthttp.Response) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var rctx fasthttp.RequestCtx
	req.CopyTo(&rctx.Request)
	c.handler(&rctx)
	rctx.Response.Header.CopyTo(&resp.Header)
	resp.SetStatusCode(rctx.Response.StatusCode())
	bodyBytes := append([]byte(nil), rctx.Response.Body()...)
	if c.contentLocation != "" {
		resp.Header.Set(header.ContentLocation, c.contentLocation)
	}
	// SetBodyStream sets both IsBodyStream()=true and Content-Length=len (known length).
	resp.SetBodyStream(bytes.NewReader(bodyBytes), len(bodyBytes))
	return nil
}

func (c *streamCLFastClient) DoDeadline(req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	return c.Do(context.Background(), req, resp)
}

func newStreamCLHandler(t *testing.T, upstream fasthttp.RequestHandler, contentLocation string, maxBytes int64) *Handler {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{MaxBytes: 1 << 20, NumShards: 2})
	return NewHandler(HandlerConfig{
		Upstream:         upstream,
		FastClient:       &streamCLFastClient{handler: upstream, contentLocation: contentLocation},
		Store:            store,
		MaxResponseBytes: maxBytes,
	})
}

// Known Content-Length, within maxResponseBytes, no Content-Location => the origin body is
// streamed to the client (not full-buffered) and delivered intact with fixed-length framing.
func TestInvalidateAndProxyStreamsKnownLengthBody(t *testing.T) {
	t.Parallel()
	body := strings.Repeat("z", 2048)
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "private, no-store")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte(body))
	}
	h := newStreamCLHandler(t, upstream, "", 1<<20)

	ctx := testCtx("POST", "http://example.com/cf/d/1")
	serveRequest(h, ctx)

	require.Equal(t, 200, respCode(ctx))
	require.True(t, ctx.Response.IsBodyStream(), "expected the STREAMING path (SetBodyStream), got buffer path")

	// Verify via WriteTo — the same call the server write loop / writeFallThroughResponse
	// uses in production, so this asserts the actual wire framing, not just Body().
	var buf bytes.Buffer
	_, err := ctx.Response.WriteTo(&buf)
	require.NoError(t, err)
	raw := buf.String()
	assert.Contains(t, raw, body, "streamed body must be delivered intact on the wire")
	assert.Contains(t, raw, "Content-Length: 2048", "fixed-length framing should be preserved")
	assert.NotContains(t, raw, "Transfer-Encoding: chunked", "known-length body should not be chunked")
}

// Content-Location present => canStream false => the existing full-buffer path must still
// deliver the body correctly (reusable-POST storage needs the buffered body).
func TestInvalidateAndProxyBuffersWhenContentLocation(t *testing.T) {
	t.Parallel()
	body := strings.Repeat("w", 1024)
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "private, no-store")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte(body))
	}
	h := newStreamCLHandler(t, upstream, "/cf/d/1", 1<<20)

	ctx := testCtx("POST", "http://example.com/cf/d/1")
	serveRequest(h, ctx)

	require.Equal(t, 200, respCode(ctx))
	require.False(t, ctx.Response.IsBodyStream(), "expected the BUFFER path, got streaming path")
	assert.Equal(t, body, respBody(ctx), "buffer path must still deliver the body")
}

// Over maxResponseBytes with a known Content-Length => clean 502 before any streaming.
func TestInvalidateAndProxyOverMaxKnownLength502(t *testing.T) {
	t.Parallel()
	body := strings.Repeat("x", 2048)
	upstream := func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set(header.CacheControl, "private, no-store")
		ctx.SetStatusCode(200)
		_, _ = ctx.Write([]byte(body))
	}
	h := newStreamCLHandler(t, upstream, "", 1024) // max 1024 < body 2048

	ctx := testCtx("POST", "http://example.com/cf/d/1")
	serveRequest(h, ctx)

	assert.Equal(t, fasthttp.StatusBadGateway, respCode(ctx), "over-limit known-CL POST must 502 cleanly")
}

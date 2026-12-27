package cache

import (
	"bufio"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bouine-cache/bouine/internal/storage"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// streamedFastClient is a test FastClient that answers every fetch with a
// body-stream response carrying an explicit Content-Length — the production
// shape every doFetchStream fetch produces (client StreamBody=true): header
// parsed with known CL, body still unread on a stream. The buffered
// testFastClient (Response.CopyTo) cannot reach the stream branches.
type streamedFastClient struct {
	// cl is the declared Content-Length; -1 leaves it unset (chunked).
	cl int
	// body is what the origin stream actually yields; shorter than cl
	// reproduces a truncated body.
	body   string
	status int
	// ctype optionally overrides the response Content-Type.
	ctype string
}

func (c *streamedFastClient) Do(_ context.Context, _ *fasthttp.Request, resp *fasthttp.Response) error {
	status := c.status
	if status == 0 {
		status = 200
	}
	// SetBodyStream resets the body (and the header content length), so the
	// declared CL is applied after the stream is installed — mirroring the
	// real client, where the parsed head carries the origin's CL.
	resp.SetBodyStreamWriter(func(w *bufio.Writer) {
		_, _ = w.WriteString(c.body)
	})
	if c.ctype != "" {
		resp.Header.Set(header.ContentType, c.ctype)
	} else {
		resp.Header.Set(header.ContentType, "text/plain")
	}
	if c.cl >= 0 {
		resp.Header.SetContentLength(c.cl)
	}
	resp.SetStatusCode(status)
	return nil
}

func (c *streamedFastClient) DoDeadline(req *fasthttp.Request, resp *fasthttp.Response, deadline time.Time) error {
	return c.Do(context.Background(), req, resp)
}

// bypassHandlerWith builds the cookie-bypass handler around a scripted
// streamed fetch result.
func bypassHandlerWith(t *testing.T, fc *streamedFastClient) *Handler {
	t.Helper()
	store := storage.NewHotStore(storage.HotConfig{
		MaxBytes:  1 << 20,
		NumShards: 2,
	})
	return NewHandler(HandlerConfig{
		Upstream:       func(ctx *fasthttp.RequestCtx) {},
		FastClient:     fc,
		Store:          store,
		BypassOnCookie: true,
	})
}

// cookiedBypassCtx returns a request the cookie gate bypasses.
func cookiedBypassCtx() *fasthttp.RequestCtx {
	ctx := testCtx("GET", "http://example.com/api")
	ctx.Request.Header.Set(header.Cookie, "sid=user-b")
	return ctx
}

// A small known-length streamed bypass response must be served buffered with
// identity framing: one read into an exact-size buffer instead of the
// SetBodyStreamWriter + chunked machinery. This is the dominant bypass shape
// (tiny no-store API responses) and the core of the bypass leg of the
// origin-fetch overhead fix.
func TestBypassBuffer_SmallKnownLengthServedBuffered(t *testing.T) {
	t.Parallel()
	const body = "bypass small body" // 17 bytes
	h := bypassHandlerWith(t, &streamedFastClient{cl: len(body), body: body})

	ctx := cookiedBypassCtx()
	h.ServeRequest(ctx)

	require.Equal(t, 200, respCode(ctx))
	assert.Equal(t, "BYPASS", respHeader(ctx, header.XCache))
	assert.False(t, ctx.Response.IsBodyStream(), "small known-CL bypass must not stream")
	assert.Equal(t, len(body), ctx.Response.Header.ContentLength(), "identity framing: declared CL matches the buffered body")
	assert.Equal(t, body, string(ctx.Response.Body()))
}

// Event-stream responses keep the streaming shape whatever their length: the
// buffered branch would defer events to EOF and break SSE semantics.
func TestBypassBuffer_EventStreamStaysStreamed(t *testing.T) {
	t.Parallel()
	const body = "data: hi\n\n" // 11 bytes
	h := bypassHandlerWith(t, &streamedFastClient{
		cl:    len(body),
		body:  body,
		ctype: "text/event-stream",
	})

	ctx := cookiedBypassCtx()
	h.ServeRequest(ctx)

	require.Equal(t, 200, respCode(ctx))
	assert.Equal(t, "BYPASS", respHeader(ctx, header.XCache))
	assert.True(t, ctx.Response.IsBodyStream(), "event-stream bypass must stream")
}

// Bodies larger than the bypass buffer bound keep the streaming shape.
func TestBypassBuffer_LargeBodyStaysStreamed(t *testing.T) {
	t.Parallel()
	body := strings.Repeat("x", bypassBufferMaxBytes+1)
	h := bypassHandlerWith(t, &streamedFastClient{cl: len(body), body: body})

	ctx := cookiedBypassCtx()
	h.ServeRequest(ctx)

	require.Equal(t, 200, respCode(ctx))
	assert.True(t, ctx.Response.IsBodyStream(), "over-bound bypass must stream")
}

// Unknown-length (chunked) origins keep the streaming shape.
func TestBypassBuffer_UnknownLengthStaysStreamed(t *testing.T) {
	t.Parallel()
	h := bypassHandlerWith(t, &streamedFastClient{cl: -1, body: "no length"})

	ctx := cookiedBypassCtx()
	h.ServeRequest(ctx)

	require.Equal(t, 200, respCode(ctx))
	assert.True(t, ctx.Response.IsBodyStream(), "unknown-CL bypass must stream")
}

// A truncated origin (declared CL beyond what the stream yields) delivers the
// bytes that arrived with framing reset to what is actually held — never a
// declared CL longer than the body (which would hang the client waiting for
// the missing bytes).
func TestBypassBuffer_TruncatedBodyResetsFraming(t *testing.T) {
	t.Parallel()
	h := bypassHandlerWith(t, &streamedFastClient{cl: 40, body: "only ten!!"})

	ctx := cookiedBypassCtx()
	h.ServeRequest(ctx)

	require.Equal(t, 200, respCode(ctx))
	assert.False(t, ctx.Response.IsBodyStream())
	assert.Equal(t, len("only ten!!"), ctx.Response.Header.ContentLength(),
		"declared CL must match the delivered bytes on truncation")
	assert.Equal(t, "only ten!!", string(ctx.Response.Body()))
}

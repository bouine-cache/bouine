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

// streamedFastClient answers with a known-CL body-stream response — the
// production doFetchStream shape; the buffered testFastClient cannot reach
// the stream branches.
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

// A small known-length streamed bypass response serves buffered with identity
// framing (the dominant bypass shape).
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

// Event-stream responses keep the streaming shape (buffering would defer
// events to EOF).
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

// A truncated origin delivers the bytes that arrived with the declared CL
// reset to what is held — never a CL longer than the body.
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

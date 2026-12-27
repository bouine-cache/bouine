package cache

import (
	"bufio"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// TestStageBodyStreamWriter_PreservesDeclaredContentLength pins the client
// framing contract of streamed responses: fasthttp's SetBodyStreamWriter
// resets the response to chunked framing (ContentLength -1), so a fill whose
// length the origin declared would silently leave the proxy as chunked —
// extra bytes of framing per response, an extra terminator write, and a
// changed wire contract for clients. stageBodyStreamWriter restores the
// staged Content-Length; genuinely unknown lengths stay chunked.
func TestStageBodyStreamWriter_PreservesDeclaredContentLength(t *testing.T) {
	t.Parallel()

	t.Run("declared length keeps identity framing", func(t *testing.T) {
		t.Parallel()
		ctx := &fasthttp.RequestCtx{}
		// The head is staged first (origin headers copied by streamMiss),
		// so the declared length is already on the response.
		ctx.Response.Header.SetContentLength(37)
		stageBodyStreamWriter(ctx, func(w *bufio.Writer) {
			_, _ = w.Write(make([]byte, 37))
			_ = w.Flush()
		})
		require.True(t, ctx.Response.IsBodyStream(), "the response must stay streamed")
		assert.Equal(t, 37, ctx.Response.Header.ContentLength(),
			"a declared Content-Length must survive staging the stream writer")
	})

	t.Run("unknown length stays chunked", func(t *testing.T) {
		t.Parallel()
		ctx := &fasthttp.RequestCtx{}
		// SSE / compressed fills / chunked origins: the staged head declares
		// chunked framing (ContentLength -1), never a fixed length.
		ctx.Response.Header.SetContentLength(-1)
		stageBodyStreamWriter(ctx, func(w *bufio.Writer) {})
		require.True(t, ctx.Response.IsBodyStream())
		assert.Less(t, ctx.Response.Header.ContentLength(), 0,
			"no declared length must keep chunked framing")
	})
}

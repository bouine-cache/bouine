package h1parser

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/api"

	"github.com/valyala/fasthttp"
)

// TestWriteResponseBuffers_MatchesFasthttpWireBytes pins the framing
// equivalence of the vectorized fall-through write (net.Buffers writev)
// against fasthttp's Response.WriteTo reference serialization, across the
// response shapes the fall-through path can produce. A framing divergence
// here is a wrong-response-to-client bug (desync on keep-alive).
func TestWriteResponseBuffers_MatchesFasthttpWireBytes(t *testing.T) {
	body := []byte("payload-body-0123456789")
	bigBody := bytes.Repeat([]byte("0123456789abcdef"), 2000) // 32 KiB: exceeds the old 4 KiB bufio, several write() calls

	cases := []struct {
		name    string
		handler func(ctx *fasthttp.RequestCtx)
	}{
		{"200 with body", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusOK)
			ctx.SetBody(body)
		}},
		{"200 with 32KiB body", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusOK)
			ctx.SetBody(bigBody)
		}},
		{"200 empty body", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusOK)
		}},
		{"201 with custom headers", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusCreated)
			ctx.Response.Header.Set("X-Cache", "MISS")
			ctx.Response.Header.Set("Surrogate-Key", "a b c")
			ctx.SetBody(body)
		}},
		{"304 no body", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusNotModified)
			ctx.Response.Header.Set("ETag", `"abc"`)
		}},
		{"204 no content", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusNoContent)
		}},
		{"500 with body", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusInternalServerError)
			ctx.SetBody(body)
		}},
		{"HEAD skip body", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusOK)
			ctx.Response.SkipBody = true
			ctx.SetBody(body) // CL must reflect the GET body, body must not be sent
		}},
		{"connection close", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusOK)
			ctx.Response.Header.SetConnectionClose()
			ctx.SetBody(body)
		}},
		{"body stream", func(ctx *fasthttp.RequestCtx) {
			ctx.SetStatusCode(fasthttp.StatusOK)
			ctx.Response.SetBodyStream(bytes.NewReader(body), len(body))
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parser := New(nil, tc.handler, WithNowFunc(time.Now))

			// Reference wire bytes from fasthttp itself.
			refCtx := &fasthttp.RequestCtx{}
			refCtx.Init2(nil, nil, false)
			tc.handler(refCtx)
			var refBuf bytes.Buffer
			_, refErr := refCtx.Response.WriteTo(&refBuf)
			require.NoError(t, refErr)

			clientConn, serverConn := dialTCPPair(t)
			defer clientConn.Close()

			req := &api.RawRequest{
				Method:      "GET",
				Path:        "/miss",
				HTTPVersion: "HTTP/1.1",
				Host:        "example.com",
				Headers: [api.MaxRawHeaders]api.RawHeader{
					{Key: "Host", Value: "example.com"},
				},
				NHeaders: 1,
			}

			done := make(chan struct{}, 1)
			go func() {
				_, _, _ = parser.handleFallThrough(serverConn, req, nil)
				_ = serverConn.Close()
				done <- struct{}{}
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("handleFallThrough did not return within 5s")
			}

			clientConn.SetReadDeadline(time.Now().Add(5 * time.Second))
			got, err := io.ReadAll(clientConn)
			require.NoError(t, err)

			// Date header differs between the two serializations (second
			// granularity); normalize it before comparing.
			normalize := func(b []byte) []byte {
				return bytes.ReplaceAll(b, []byte("Date: "), []byte("Date: X"))
			}
			// Strip the actual date value (RFC1123 GMT) up to CRLF.
			stripDate := func(b []byte) []byte {
				i := bytes.Index(b, []byte("\r\nDate: "))
				if i < 0 {
					return normalize(b)
				}
				j := bytes.Index(b[i:], []byte("\r\n"))
				return append(append([]byte{}, b[:i]...), b[i+j:]...)
			}
			assert.Equal(t, string(stripDate(refBuf.Bytes())), string(stripDate(got)),
				"wire bytes must match fasthttp's WriteTo serialization")
		})
	}
}

// TestWriteResponseBuffers_PipelinedKeepAlive sends a fall-through request
// followed by a pipelined fast-path request on the same connection and
// verifies both responses arrive intact — the vectorized write must not
// consume or leak bytes across the keep-alive boundary.
func TestWriteResponseBuffers_PipelinedKeepAlive(t *testing.T) {
	missBody := []byte("fallthrough-body")
	hitBody := []byte("hit-body")

	fallback := func(ctx *fasthttp.RequestCtx) {
		if bytes.HasPrefix(ctx.Path(), []byte("/miss")) {
			ctx.SetBody(missBody)
			return
		}
		ctx.SetBody(hitBody)
	}
	fastPath := &stubFastPath{resp: &api.FastPathResponse{
		StatusCode: 200,
		Buffers:    net.Buffers{[]byte("HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\n"), hitBody},
	}}

	parser := New(fastPath, fallback, WithNowFunc(time.Now))

	clientConn, serverConn := dialTCPPair(t)
	defer clientConn.Close()

	go func() { _ = parser.Serve(serverConn) }()

	pipeline := "GET /miss HTTP/1.1\r\nHost: example.com\r\n\r\n" +
		"GET /hit HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n"
	_, err := clientConn.Write([]byte(pipeline))
	require.NoError(t, err)

	clientConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReader(clientConn)
	var bodies []string
	for i := 0; i < 2; i++ {
		resp := &fasthttp.Response{}
		require.NoError(t, resp.Read(br), "read response %d", i)
		assert.Equal(t, 200, resp.StatusCode())
		bodies = append(bodies, string(resp.Body()))
	}
	assert.Equal(t, []string{string(missBody), string(hitBody)}, bodies,
		"fall-through then pipelined hit must both arrive intact")
}

type stubFastPath struct {
	resp *api.FastPathResponse
}

func (s *stubFastPath) TryHit(req *api.RawRequest, now time.Time) (*api.FastPathResponse, bool) {
	if bytes.HasPrefix([]byte(req.Path), []byte("/hit")) {
		return s.resp, true
	}
	return nil, false
}

func (s *stubFastPath) Release(resp *api.FastPathResponse) {}

var _ = bufio.NewReader // keep bufio import if unused paths change

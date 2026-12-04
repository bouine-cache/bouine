package server

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/valyala/fasthttp"
)

// TestListener_BodyReadBounds pins the listener defaults and overrides
// for the body read bound, on both listener kinds.
func TestListener_BodyReadBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		cfg         ListenerConfig
		wantTimeout time.Duration
		wantBodyCap int
	}{
		{name: "defaults", wantTimeout: DefaultReadTimeout, wantBodyCap: DefaultMaxRequestBodySize},
		{
			name:        "configured",
			cfg:         ListenerConfig{ReadTimeout: 10 * time.Second, MaxRequestBody: 1 << 20},
			wantTimeout: 10 * time.Second,
			wantBodyCap: 1 << 20,
		},
	}
	builds := map[string]func(ListenerConfig) *Listener{"http": NewHTTP, "https": NewHTTPS}
	for _, tc := range tests {
		for kind, build := range builds {
			t.Run(tc.name+" "+kind, func(t *testing.T) {
				t.Parallel()

				srv := build(tc.cfg)
				assert.Equal(t, tc.wantTimeout, srv.readTimeout)
				assert.Equal(t, tc.wantBodyCap, srv.maxRequestBody)
				assert.Equal(t, tc.wantBodyCap, srv.inner.MaxRequestBodySize,
					"the cap also governs the listener without the fast path")
			})
		}
	}
}

// serveListenerRequest boots a listener with cfg, sends one raw request
// and returns the response status, or 0 when the connection closed
// without a response. Without fastPath the listener serves without the
// H1 fast path.
func serveListenerRequest(t *testing.T, cfg ListenerConfig, request string, fastPath bool) int {
	t.Helper()

	cfg.Addr = "127.0.0.1:0"
	cfg.Handler = func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusOK) }
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg.FastMetrics = &mockFastPathMetrics{}
	if fastPath {
		cfg.FastPath = &mockFastPathHandler{}
	}
	srv := NewHTTP(cfg)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ctx) }()
	waitForAddr(t, srv)
	t.Cleanup(func() { cancel(); <-errCh })

	conn, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Write([]byte(request))
	require.NoError(t, err)

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp := &fasthttp.Response{}
	if resp.Read(bufio.NewReader(conn)) != nil {
		return 0
	}
	return resp.StatusCode()
}

// TestServe_BodyReadBounds pins the wiring from the listener to the H1
// fast path, where the request body is read: the configured cap and read
// timeout are the ones enforced. The cap also applies when the listener
// runs without the fast path.
func TestServe_BodyReadBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		cfg        ListenerConfig
		request    string
		fastPath   bool
		wantStatus int
	}{
		{
			name:       "body within the cap is served",
			request:    "POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 9\r\nConnection: close\r\n\r\n123456789",
			fastPath:   true,
			wantStatus: fasthttp.StatusOK,
		},
		{
			name:       "declared length over the cap gets 413",
			cfg:        ListenerConfig{MaxRequestBody: 8},
			request:    "POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 1073741824\r\nConnection: close\r\n\r\n",
			fastPath:   true,
			wantStatus: fasthttp.StatusRequestEntityTooLarge,
		},
		{
			name:       "chunked body over the cap gets 413",
			cfg:        ListenerConfig{MaxRequestBody: 8},
			request:    "POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n9\r\n123456789\r\n0\r\n\r\n",
			fastPath:   true,
			wantStatus: fasthttp.StatusRequestEntityTooLarge,
		},
		{
			name:     "stalled body is cut off by the read timeout",
			cfg:      ListenerConfig{ReadTimeout: 100 * time.Millisecond},
			request:  "POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 9\r\nConnection: close\r\n\r\n123",
			fastPath: true,
			// No response: the connection is closed.
		},
		{
			name:       "declared length over the cap gets 413 without the fast path",
			cfg:        ListenerConfig{MaxRequestBody: 8},
			request:    "POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 9\r\nConnection: close\r\n\r\n123456789",
			wantStatus: fasthttp.StatusRequestEntityTooLarge,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.wantStatus, serveListenerRequest(t, tc.cfg, tc.request, tc.fastPath))
		})
	}
}

// TestListenerErrorHandler pins the statuses of the listener that runs
// without the fast path: 413 for an over-limit body, and the statuses
// of fasthttp's default handler for the other request errors.
func TestListenerErrorHandler(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "over-limit body", err: fasthttp.ErrBodyTooLarge, want: fasthttp.StatusRequestEntityTooLarge},
		{name: "oversized header", err: &fasthttp.ErrSmallBuffer{}, want: fasthttp.StatusRequestHeaderFieldsTooLarge},
		{name: "read timeout", err: &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}, want: fasthttp.StatusRequestTimeout},
		{name: "malformed request", err: io.ErrUnexpectedEOF, want: fasthttp.StatusBadRequest},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var ctx fasthttp.RequestCtx
			listenerErrorHandler(&ctx, tc.err)
			assert.Equal(t, tc.want, ctx.Response.StatusCode())
		})
	}
}

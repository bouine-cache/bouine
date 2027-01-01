package server

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/testutil/tlsutil"
	"github.com/bouine-cache/bouine/pkg/api"
)

// decliningFastPath never produces a hit, so every request takes the
// parser's fall-through to the fallback handler — the path whose
// fasthttp.RequestCtx must still detect the TLS transport.
type decliningFastPath struct{}

func (f *decliningFastPath) TryHit(_ *api.RawRequest, _ time.Time) (*api.FastPathResponse, bool) {
	return nil, false
}

func (f *decliningFastPath) Release(_ *api.FastPathResponse) {}

// noopFastMetrics satisfies api.FastPathMetrics for tests that never hit.
type noopFastMetrics struct{}

func (noopFastMetrics) RecordHit(string, string, string, string, int, int, time.Duration) {}
func (noopFastMetrics) IncrementSmugglingRejected()                                       {}
func (noopFastMetrics) IncrementConnRejection()                                           {}

// TestHTTPS_FastPathFallThroughTLSDetection pins the fall-through TLS
// contract end-to-end through the real accept chain (tls.Listener →
// trackedConn → h1parser fall-through): the fasthttp RequestCtx the fallback
// runs with must report IsTLS()=true. fasthttp detects TLS by type-asserting
// the ctx conn (tlsConnection unwraps only its own perIPConn), so a
// Serve-side tracking wrapper passed to Init2 defeats the assert — the
// fallback then keys and stores misses under the http|… scheme while the
// fast path looks up https|…, and TLS hits never happen (TestTLS_Termination
// regressed exactly this way in CI-invisible fashion: the plain-fallback
// listener tests don't run the fast path).
func TestHTTPS_FastPathFallThroughTLSDetection(t *testing.T) {
	t.Parallel()
	tlsCfg := tlsutil.ServerConfig(t)

	var gotTLS atomic.Bool
	srv := NewHTTPS(ListenerConfig{
		Addr:        "127.0.0.1:0",
		Scheme:      "https",
		FastPath:    &decliningFastPath{},
		FastMetrics: noopFastMetrics{},
		Handler: func(ctx *fasthttp.RequestCtx) {
			gotTLS.Store(ctx.IsTLS())
			ctx.SetStatusCode(200)
			ctx.SetBodyString("slow")
		},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		TLSConfig: tlsCfg,
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ctx) }()
	waitForAddr(t, srv)

	client := &fasthttp.Client{
		TLSConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test
	}
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI("https://" + srv.Addr() + "/")
	if err := client.Do(req, resp); err != nil {
		cancel()
		t.Fatalf("GET: %v", err)
	}
	if resp.StatusCode() != 200 || string(resp.Body()) != "slow" {
		cancel()
		t.Fatalf("status=%d body=%q", resp.StatusCode(), resp.Body())
	}
	require.True(t, gotTLS.Load(),
		"fall-through RequestCtx must detect the TLS transport: a tracking wrapper reaching ctx.Init2 defeats fasthttp's type assert, and the fallback stores TLS misses under the http-scheme cache key the fast path never looks up")

	cancel()
	require.NoError(t, <-errCh)
}

// TestHTTP_FastPathFallThroughNonTLS pins the plain-http parity: over the
// fast path's fall-through the ctx must stay non-TLS.
func TestHTTP_FastPathFallThroughNonTLS(t *testing.T) {
	t.Parallel()

	var gotTLS atomic.Bool
	srv := NewHTTP(ListenerConfig{
		Addr:        "127.0.0.1:0",
		Scheme:      "http",
		FastPath:    &decliningFastPath{},
		FastMetrics: noopFastMetrics{},
		Handler: func(ctx *fasthttp.RequestCtx) {
			gotTLS.Store(ctx.IsTLS())
			ctx.SetStatusCode(200)
			ctx.SetBodyString("slow")
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ctx) }()
	waitForAddr(t, srv)

	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.SetRequestURI("http://" + srv.Addr() + "/")
	if err := fasthttp.Do(req, resp); err != nil {
		cancel()
		t.Fatalf("GET: %v", err)
	}
	require.Equal(t, 200, resp.StatusCode())
	require.False(t, gotTLS.Load(), "plain-http fall-through must not report TLS")

	cancel()
	require.NoError(t, <-errCh)
}

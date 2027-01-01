package server

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/tlsutil"

	"github.com/valyala/fasthttp"
)

func serveAndWait(t *testing.T, srv *Listener) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ctx) }()
	waitForAddr(t, srv)
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-errCh:
			require.NoError(t, err, "serve")
		case <-time.After(5 * time.Second):
			t.Error("listener did not stop within 5s")
		}
	})
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func h2PriorKnowledgeClient() *http.Client {
	protocols := &http.Protocols{}
	protocols.SetUnencryptedHTTP2(true)
	protocols.SetHTTP1(false)
	return &http.Client{
		Transport: &http.Transport{
			Protocols: protocols,
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, network, addr)
			},
		},
	}
}

// TestHTTP2_CleartextPriorKnowledge serves HTTP/2 and HTTP/1.1 on the same
// plaintext listener and checks both protocols answer.
func TestHTTP2_CleartextPriorKnowledge(t *testing.T) {
	t.Parallel()
	srv := NewHTTP(ListenerConfig{
		Addr:        "127.0.0.1:0",
		Handler:     echo200(),
		Logger:      discardLogger(),
		EnableHTTP2: true,
	})
	serveAndWait(t, srv)

	resp, err := h2PriorKnowledgeClient().Get("http://" + srv.Addr() + "/")
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "hello", string(body))
	require.Equal(t, "HTTP/2.0", resp.Proto)

	// HTTP/1.1 still answers on the same listener.
	client := &fasthttp.Client{}
	req := fasthttp.AcquireRequest()
	h1resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(h1resp)
	req.SetRequestURI("http://" + srv.Addr() + "/")
	require.NoError(t, client.Do(req, h1resp))
	require.Equal(t, 200, h1resp.StatusCode())
	require.Equal(t, "hello", string(h1resp.Body()))
}

// TestHTTP2_TLSALPN negotiates h2 over TLS via ALPN and falls back to
// HTTP/1.1 for a client that only offers http/1.1.
func TestHTTP2_TLSALPN(t *testing.T) {
	t.Parallel()
	srv := NewHTTPS(ListenerConfig{
		Addr:        "127.0.0.1:0",
		Handler:     echo200(),
		Logger:      discardLogger(),
		TLSConfig:   tlsutil.ServerConfig(t),
		EnableHTTP2: true,
	})
	serveAndWait(t, srv)

	h2client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test
			ForceAttemptHTTP2: true,
		},
	}
	resp, err := h2client.Get("https://" + srv.Addr() + "/")
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "hello", string(body))
	require.Equal(t, "HTTP/2.0", resp.Proto)

	// An HTTP/1.1-only client still gets HTTP/1.1.
	h1client := &fasthttp.Client{
		TLSConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test
	}
	req := fasthttp.AcquireRequest()
	h1resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(h1resp)
	req.SetRequestURI("https://" + srv.Addr() + "/")
	require.NoError(t, h1client.Do(req, h1resp))
	require.Equal(t, 200, h1resp.StatusCode())
	require.Equal(t, "hello", string(h1resp.Body()))
}

// TestHTTP2_ConcurrentStreams multiplexes requests over one h2 connection.
func TestHTTP2_ConcurrentStreams(t *testing.T) {
	t.Parallel()
	srv := NewHTTP(ListenerConfig{
		Addr:        "127.0.0.1:0",
		Handler:     echo200(),
		Logger:      discardLogger(),
		EnableHTTP2: true,
	})
	serveAndWait(t, srv)

	h2client := h2PriorKnowledgeClient()
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := h2client.Get("http://" + srv.Addr() + "/")
			if err != nil {
				errs <- err
				return
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				errs <- err
				return
			}
			if resp.Proto != "HTTP/2.0" || resp.StatusCode != 200 || string(body) != "hello" {
				errs <- errUnexpectedProto{}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent stream: %v", err)
	}
}

type errUnexpectedProto struct{}

func (errUnexpectedProto) Error() string { return "unexpected proto, status or body" }

// TestHTTP2_FastPathDualStack runs the H1 fast path with HTTP/2 enabled:
// h2 prior-knowledge requests are handed to fasthttp, HTTP/1.1 requests go
// to the fast-path parser, on the same cleartext port.
func TestHTTP2_FastPathDualStack(t *testing.T) {
	t.Parallel()
	srv := NewHTTP(ListenerConfig{
		Addr:        "127.0.0.1:0",
		Handler:     echo200(),
		Logger:      discardLogger(),
		FastPath:    &mockFastPathHandler{},
		FastMetrics: &mockFastPathMetrics{},
		EnableHTTP2: true,
	})
	serveAndWait(t, srv)

	resp, err := h2PriorKnowledgeClient().Get("http://" + srv.Addr() + "/")
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "hello", string(body))
	require.Equal(t, "HTTP/2.0", resp.Proto)

	// HTTP/1.1 still takes the fast path on the same listener.
	client := &fasthttp.Client{}
	req := fasthttp.AcquireRequest()
	h1resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(h1resp)
	req.SetRequestURI("http://" + srv.Addr() + "/")
	require.NoError(t, client.Do(req, h1resp))
	require.Equal(t, 200, h1resp.StatusCode())
	require.Equal(t, "hello", string(h1resp.Body()))
}

// TestHTTP2_FastPathTLSALPN runs the fast path on a TLS listener with
// HTTP/2 enabled: ALPN decides per connection.
func TestHTTP2_FastPathTLSALPN(t *testing.T) {
	t.Parallel()
	srv := NewHTTPS(ListenerConfig{
		Addr:        "127.0.0.1:0",
		Handler:     echo200(),
		Logger:      discardLogger(),
		TLSConfig:   tlsutil.ServerConfig(t),
		FastPath:    &mockFastPathHandler{},
		FastMetrics: &mockFastPathMetrics{},
		EnableHTTP2: true,
	})
	serveAndWait(t, srv)

	h2client := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test
			ForceAttemptHTTP2: true,
		},
	}
	resp, err := h2client.Get("https://" + srv.Addr() + "/")
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "hello", string(body))
	require.Equal(t, "HTTP/2.0", resp.Proto)

	h1client := &fasthttp.Client{
		TLSConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test
	}
	req := fasthttp.AcquireRequest()
	h1resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(h1resp)
	req.SetRequestURI("https://" + srv.Addr() + "/")
	require.NoError(t, h1client.Do(req, h1resp))
	require.Equal(t, 200, h1resp.StatusCode())
	require.Equal(t, "hello", string(h1resp.Body()))
}

// TestSniffH2Preface_H1 verifies a plain HTTP/1 request is detected as h1
// after its first bytes, without waiting for the full preface length.
func TestSniffH2Preface_H1(t *testing.T) {
	t.Parallel()
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	go func() {
		_, _ = client.Write([]byte("GET / HTTP/1.1\r\nHost: x\r\n\r\n"))
		_, _ = client.Write([]byte("GET /next HTTP/1.1\r\nHost: x\r\n\r\n"))
		_ = client.Close()
	}()
	conn, isH2 := sniffH2Preface(server, time.Second)
	require.False(t, isH2)
	buf := make([]byte, 512)
	n, err := conn.Read(buf)
	require.NoError(t, err)
	require.Contains(t, string(buf[:n]), "GET / HTTP/1.1")
}

// TestSniffH2Preface_H2 verifies the client preface is detected even when
// it arrives split across writes, and replayed for the h2 server to re-read.
func TestSniffH2Preface_H2(t *testing.T) {
	t.Parallel()
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	go func() {
		_, _ = client.Write([]byte(h2ClientPreface[:10]))
		_, _ = client.Write([]byte(h2ClientPreface[10:]))
	}()
	conn, isH2 := sniffH2Preface(server, time.Second)
	require.True(t, isH2)
	buf := make([]byte, len(h2ClientPreface))
	_, err := io.ReadFull(conn, buf)
	require.NoError(t, err)
	require.Equal(t, h2ClientPreface, string(buf))
}

// TestSniffH2Preface_Empty verifies a closed connection yields h1 and an
// empty replay.
func TestSniffH2Preface_Empty(t *testing.T) {
	t.Parallel()
	client, server := net.Pipe()
	_ = client.Close()
	conn, isH2 := sniffH2Preface(server, time.Second)
	require.False(t, isH2)
	_, err := conn.Read(make([]byte, 8))
	require.Error(t, err)
}

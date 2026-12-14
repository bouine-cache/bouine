// Package fasthttptest provides helpers to start fasthttp.Server instances
// on ephemeral ports for use in tests, replacing httptest.NewServer.
package fasthttptest

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

// shutdownTimeout bounds Server.Close: fasthttp's graceful shutdown waits
// for open connections to go idle, and a leaked or stuck client connection
// would otherwise hang Close forever (observed as a 2-minute test-package
// timeout in CI). The deadline converts the hang into a drain failure and
// a forced listener close.
const shutdownTimeout = 2 * time.Second

// Server is a minimal fasthttp test server with the same lifecycle
// semantics as httptest.Server: call Close when done.
type Server struct {
	ln     net.Listener
	server *fasthttp.Server
	Addr   string
}

// NewServer starts a fasthttp.Server on 127.0.0.1:0 with the given handler
// and returns it. The caller must call Close when finished.
func NewServer(t testing.TB, handler fasthttp.RequestHandler) *Server {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &fasthttp.Server{
		Handler:     handler,
		IdleTimeout: 50 * time.Millisecond,
	}
	go func() { _ = srv.Serve(ln) }()
	return &Server{Addr: ln.Addr().String(), server: srv, ln: ln}
}

// NewTLSServer starts a fasthttp.Server with TLS on 127.0.0.1:0.
// The caller must call Close when finished.
func NewTLSServer(t testing.TB, handler fasthttp.RequestHandler, tlsCfg *tls.Config) *Server {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tlsLn := tls.NewListener(ln, tlsCfg)
	srv := &fasthttp.Server{Handler: handler, TLSConfig: tlsCfg, IdleTimeout: 50 * time.Millisecond}
	go func() { _ = srv.Serve(tlsLn) }()
	return &Server{Addr: ln.Addr().String(), server: srv, ln: ln}
}

// Close shuts down the server gracefully within shutdownTimeout and
// closes the listener. A drain that outlives the deadline (a client
// connection stuck mid-request, e.g. one parked in a dial queue) falls
// through to the listener close instead of hanging the test.
func (s *Server) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	_ = s.server.ShutdownWithContext(ctx)
	_ = s.ln.Close()
}

// Get issues a GET against url with a fresh fasthttp client and
// returns the acquired response. The caller must release it.
func Get(t testing.TB, url string) (*fasthttp.Response, error) {
	t.Helper()
	client := &fasthttp.Client{}
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	req.SetRequestURI(url)
	req.Header.SetMethod("GET")
	if err := client.Do(req, resp); err != nil {
		fasthttp.ReleaseRequest(req)
		fasthttp.ReleaseResponse(resp)
		return nil, err
	}
	fasthttp.ReleaseRequest(req)
	return resp, nil
}

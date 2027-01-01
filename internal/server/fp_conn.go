package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/internal/platform"
	"github.com/bouine-cache/bouine/internal/server/h1parser"

	"github.com/valyala/fasthttp/http2"
)

// serveFastPath accepts connections and routes them to the h1parser for
// zero-alloc cache-hit serving; on miss the h1parser calls the fallback
// handler directly. Shutdown mirrors fasthttp.Server.Shutdown: the tracker
// closes idle keep-alive connections immediately and in-flight ones once
// their response completes, so wg.Wait returns without waiting for idle
// deadlines.
func (s *Listener) serveFastPath(ctx context.Context, ln net.Listener) error {
	scheme := s.scheme
	if scheme == "" {
		scheme = "http"
	}

	tracker := newConnTracker()
	parser := h1parser.New(
		s.fastPath,
		s.inner.Handler,
		h1parser.WithScheme(scheme),
		// CoarseNow: vDSO-serviced time.Now on Linux (no syscall trap); a prior
		// revision used CLOCK_REALTIME_COARSE, which trapped 3x per hit request
		// and 5x per miss (see platform_linux.go).
		h1parser.WithNowFunc(platform.CoarseNow),
		h1parser.WithIdleReadTimeout(s.idleTimeout),
		h1parser.WithReadTimeout(s.readTimeout),
		h1parser.WithMaxBodySize(s.maxRequestBody),
		h1parser.WithWriteTimeout(safetyNetWriteTimeout),
		h1parser.WithMetricsHook(s.fastMetrics.RecordHit),
		h1parser.WithSmugglingHook(s.fastMetrics.IncrementSmugglingRejected),
		h1parser.WithConnStateHook(tracker.stateChanged),
	)

	var wg sync.WaitGroup

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				break
			}
			continue
		}

		tracker.add(conn)
		wg.Add(1)
		go func(c net.Conn) { //nolint:contextcheck // parser manages its own deadlines
			defer wg.Done()
			defer tracker.remove(c)
			s.handleFastPathConn(c, parser)
		}(conn)
	}

	// The accept loop only exits on listener close, so remaining connections
	// are idle or in-flight — never future ones.
	tracker.drain()
	wg.Wait()
	return nil
}

// handleFastPathConn routes one accepted connection: HTTP/2 goes to
// http2.ServeConn (ALPN-negotiated on TLS, client-preface-detected on
// cleartext), everything else to the h1parser. H2 connections stay
// idle-flagged in the shutdown tracker, so a drain closes them rather
// than waiting out the h2 idle timeout; in-flight h2 streams are cut.
func (s *Listener) handleFastPathConn(conn net.Conn, parser *h1parser.Parser) {
	defer func() { _ = conn.Close() }()

	if parser == nil {
		return
	}

	if tlsConn, ok := conn.(*tls.Conn); ok {
		if err := tlsConn.HandshakeContext(context.Background()); err != nil {
			return
		}
		if s.enableHTTP2 && tlsConn.ConnectionState().NegotiatedProtocol == "h2" {
			_ = http2.ServeConn(s.inner, tlsConn, http2.ServerConfig{})
			return
		}
	} else if s.enableHTTP2 {
		sniffed, isH2 := sniffH2Preface(conn, s.readTimeout)
		conn = sniffed
		if isH2 {
			_ = http2.ServeConn(s.inner, conn, http2.ServerConfig{})
			return
		}
	}

	// All parser.Serve errors are per-connection (EOF, close, malformed
	// request, timeout, smuggling, write failure) — dropped, never listener-level.
	_ = parser.Serve(conn) //nolint:contextcheck // parser manages its own deadlines
}

// h2ClientPreface is the cleartext HTTP/2 prior-knowledge preface
// (RFC 9113 §2.2), the same bytes fasthttp's own protocol detection matches.
const h2ClientPreface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"

// sniffH2Preface peeks a cleartext connection's first bytes for the HTTP/2
// client preface, never reading past the first mismatching byte so a short
// HTTP/1 request is not held for the full peek. The returned connection
// replays the peeked bytes, so the h2 server re-reads the preface and the
// h1parser sees the request as if nothing was consumed.
func sniffH2Preface(conn net.Conn, readTimeout time.Duration) (net.Conn, bool) {
	buf := make([]byte, len(h2ClientPreface))
	if readTimeout > 0 {
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
	}
	n := 0
	for n < len(buf) {
		k, err := conn.Read(buf[n:])
		n += k
		if k > 0 && !bytes.HasPrefix([]byte(h2ClientPreface), buf[:n]) {
			break
		}
		if n == len(buf) {
			_ = conn.SetReadDeadline(time.Time{})
			return replayConn{Conn: conn, r: io.MultiReader(bytes.NewReader(buf), conn)}, true
		}
		if err != nil {
			break
		}
	}
	_ = conn.SetReadDeadline(time.Time{})
	return replayConn{Conn: conn, r: io.MultiReader(bytes.NewReader(buf[:n]), conn)}, false
}

// replayConn prepends peeked bytes to a connection's read stream.
type replayConn struct {
	net.Conn
	r io.Reader
}

func (c replayConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// serveMultiFastPath runs the fast-path accept loop across multiple
// SO_REUSEPORT listeners (called from serveMulti).
func (s *Listener) serveMultiFastPath(ctx context.Context, listeners []net.Listener) error {
	multiCtx, multiCancel := context.WithCancel(ctx)
	defer multiCancel()

	errCh := make(chan error, len(listeners))
	var wg sync.WaitGroup
	for _, ln := range listeners {
		wg.Add(1)
		go func(l net.Listener) {
			defer wg.Done()
			if err := s.serveFastPath(multiCtx, l); err != nil && !errors.Is(err, net.ErrClosed) {
				errCh <- err
			}
		}(ln)
	}

	var firstErr error
	select {
	case <-ctx.Done():
	case firstErr = <-errCh:
		multiCancel()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// connTracker holds the fast-path listener's live connections with their
// idle/in-flight state, so shutdown can close idle connections while letting
// in-flight responses finish (see serveFastPath). stateChanged is lock-free:
// the active flag lives behind a sync.Map, so the hot path costs two atomic
// stores per request, not a process-wide mutex.
type connTracker struct {
	conns    sync.Map // net.Conn -> *connEntry
	draining atomic.Bool
}

type connEntry struct {
	active atomic.Bool
}

func newConnTracker() *connTracker {
	return &connTracker{}
}

func (t *connTracker) add(c net.Conn) {
	t.conns.Store(c, &connEntry{})
}

func (t *connTracker) remove(c net.Conn) {
	t.conns.Delete(c)
}

// stateChanged is the h1parser conn-state hook; during drain, a connection
// going idle is closed right away so it never parks on the next keep-alive read.
func (t *connTracker) stateChanged(c net.Conn, active bool) {
	if v, ok := t.conns.Load(c); ok {
		v.(*connEntry).active.Store(active)
	}
	// Re-check after storing: if drain saw active=false before our store and
	// closed the conn, a request may already be in flight. The double-check
	// narrows the window to the store itself; a Close racing an in-flight
	// write fails the write — same outcome as an idle close at shutdown.
	if !active && t.draining.Load() {
		if v, ok := t.conns.Load(c); ok && !v.(*connEntry).active.Load() {
			_ = c.Close()
		}
	}
}

// drain marks the tracker draining and closes every idle connection;
// in-flight ones are closed by stateChanged when they go idle. The close
// decision re-checks active AFTER draining is set, so a connection that
// turned in-flight between the Range read and the Close is not killed
// mid-request; double closes are harmless.
func (t *connTracker) drain() {
	t.draining.Store(true)
	t.conns.Range(func(k, v any) bool {
		if !v.(*connEntry).active.Load() && t.draining.Load() {
			_ = k.(net.Conn).Close()
		}
		return true
	})
}

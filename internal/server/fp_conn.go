package server

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"sync/atomic"

	"github.com/bouine-cache/bouine/internal/platform"
	"github.com/bouine-cache/bouine/internal/server/h1parser"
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

// handleFastPathConn routes one accepted connection to the h1parser; TLS
// connections handshake first. All connections go to the h1parser — HTTP/2
// is not supported.
func (s *Listener) handleFastPathConn(conn net.Conn, parser *h1parser.Parser) {
	defer func() { _ = conn.Close() }()

	if parser == nil {
		return
	}

	if tlsConn, ok := conn.(*tls.Conn); ok {
		if err := tlsConn.HandshakeContext(context.Background()); err != nil {
			return
		}
	}

	// All parser.Serve errors are per-connection (EOF, close, malformed
	// request, timeout, smuggling, write failure) — dropped, never listener-level.
	_ = parser.Serve(conn) //nolint:contextcheck // parser manages its own deadlines
}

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

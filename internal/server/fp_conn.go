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
	nowFn := s.nowFunc
	if nowFn == nil {
		// Standalone listeners (tests, tools) fall back to the direct
		// vDSO clock; the engine injects its shared cached clock.
		nowFn = platform.CoarseNow
	}
	parser := h1parser.New(
		s.fastPath,
		s.inner.Handler,
		h1parser.WithScheme(scheme),
		// CoarseNow-class clock: second-scale uses only (Age/Date headers,
		// TTL evaluation, deadline refresh thresholds of 2s/1min); the
		// engine's cached variant bounds staleness at 1ms (see
		// platform.CoarseClock). The hit-duration metric is µs-scale and
		// reads time.Now directly in serveFastHit — never route it here.
		h1parser.WithNowFunc(nowFn),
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

		// TCP_QUICKACK lives here (on the raw conn) rather than in
		// Parser.Serve: the tracker wraps the conn below, and the
		// setsockopt helper type-asserts *net.TCPConn — the wrapper would
		// silently turn it into a no-op. Accept-time is equivalent: both
		// run before the first request is parsed.
		platform.SetTCPQuickAckConn(conn)

		tc := &trackedConn{Conn: conn}
		tracker.add(tc)
		wg.Add(1)
		go func(c *trackedConn) { //nolint:contextcheck // parser manages its own deadlines
			defer wg.Done()
			defer tracker.remove(c)
			s.handleFastPathConn(c, parser)
		}(tc)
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

	// Unwrap for the TLS handshake: production conns arrive as *trackedConn
	// (added at accept); direct test callers pass raw conns.
	raw := conn
	if tc, ok := conn.(*trackedConn); ok {
		raw = tc.Conn
	}
	if tlsConn, ok := raw.(*tls.Conn); ok {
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

// trackedConn wraps an accepted fast-path connection with its connTracker
// entry, so the per-request conn-state hook flips an atomic on the conn
// itself instead of hashing the net.Conn interface key through a sync.Map
// (Go's sync.Map is a HashTrieMap; the interface-key hash + trie walk was
// ~1.6% of hit-path CPU in the pr-top5perf profile). The wrapper delegates
// every net.Conn method; drain enumerates wrappers through the cold-path
// map below.
type trackedConn struct {
	net.Conn
	active atomic.Bool
}

// Unwrap exposes the accepted conn for the fast-path response write:
// h1parser unwraps before net.Buffers.WriteTo so the stdlib writev fast
// path (an unexported interface only net package types satisfy) is not
// defeated by this wrapper — writing through it would cost three Write
// syscalls per hit instead of one writev. Conn-state tracking still flows
// through the wrapper: stateChanged type-asserts *trackedConn, and
// deadlines delegate to the same conn.
func (c *trackedConn) Unwrap() net.Conn { return c.Conn }

// connTracker holds the fast-path listener's live connections with their
// idle/in-flight state, so shutdown can close idle connections while letting
// in-flight responses finish (see serveFastPath). The hot path is lock-free:
// stateChanged stores the active flag on the *trackedConn the parser was
// served with — two atomic ops per request, no map. The sync.Map is only for
// drain's enumeration (accept/close are cold paths).
type connTracker struct {
	conns    sync.Map // *trackedConn -> same *trackedConn
	draining atomic.Bool
}

func newConnTracker() *connTracker {
	return &connTracker{}
}

func (t *connTracker) add(c *trackedConn) {
	t.conns.Store(c, c)
}

func (t *connTracker) remove(c *trackedConn) {
	t.conns.Delete(c)
}

// stateChanged is the h1parser conn-state hook; during drain, a connection
// going idle is closed right away so it never parks on the next keep-alive read.
func (t *connTracker) stateChanged(c net.Conn, active bool) {
	tc, ok := c.(*trackedConn)
	if !ok {
		// The parser is only ever served tracked conns (serveFastPath wraps
		// at accept); a foreign conn has no entry — same no-op the map
		// lookup miss produced before.
		return
	}
	tc.active.Store(active)
	// Re-check after storing: if drain saw active=false before our store and
	// closed the conn, a request may already be in flight. The double-check
	// narrows the window to the store itself; a Close racing an in-flight
	// write fails the write — same outcome as an idle close at shutdown.
	if !active && t.draining.Load() && !tc.active.Load() {
		_ = tc.Close()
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
		if tc, ok := v.(*trackedConn); ok && !tc.active.Load() && t.draining.Load() {
			_ = tc.Close()
		}
		return true
	})
}

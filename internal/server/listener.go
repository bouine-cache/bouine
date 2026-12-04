package server

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bouine-cache/bouine/internal/observability"
	"github.com/bouine-cache/bouine/internal/platform"
	"github.com/bouine-cache/bouine/internal/server/h1parser"
	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// maxServerConcurrency caps the number of concurrent connections the
// fasthttp.Server will handle simultaneously. fasthttp's default is
// 256 * 1024 (effectively unlimited), which allows unbounded goroutine
// creation under load spikes — each connection spawns a goroutine with
// its own stack and buffers. A high but finite cap prevents goroutine
// exhaustion while leaving ample headroom for traffic bursts.
const maxServerConcurrency = 256 * 1024

// safetyNetWriteTimeout is a generous write deadline that acts as a
// last-resort guard against slowloris-style clients that read 1 byte/s.
// It is NOT the primary origin-fetch timeout — that is bounded per-fetch
// by fetch_timeout and per-transport by response_header_timeout. This
// safety net only fires for truly stuck connections that would otherwise
// hold a goroutine and its buffers indefinitely.
//
// fetch_timeout (config) must be strictly less than this value.
// Config validation (config.maxFetchTimeout) enforces this at load
// time. The two constants are duplicated across packages because the
// layering rules (L1 and L2 cannot depend on each other) prevent a
// shared import. If you change one, change the other.
const safetyNetWriteTimeout = 5 * time.Minute

// sseWriteTimeout is the per-request write deadline fasthttp applies to
// requests that announced SSE intent (Accept: text/event-stream) when the
// data plane runs without the H1 fast path (inner.Serve mode). The default
// safetyNetWriteTimeout is absolute for the whole response write, which
// would cut every event stream after 5 minutes. fasthttp offers no idle
// re-arm seam on this path, so the deadline is simply extended to an hour
// (a bound, not unbounded — SSE clients reconnect on stream end per the
// WHATWG contract). The H1 fast path does not need this: its fall-through
// write re-arms the deadline per Write (h1parser.idleWriteConn).
const sseWriteTimeout = time.Hour

// sseHeaderReceived is the fasthttp.Server HeaderReceived hook: requests
// that announced SSE intent get the extended write deadline; every other
// request keeps the server defaults (a zero RequestConfig field falls
// back to the server-level value).
func sseHeaderReceived(h *fasthttp.RequestHeader) fasthttp.RequestConfig {
	if header.AcceptsEventStream(h.Peek(header.Accept)) {
		return fasthttp.RequestConfig{WriteTimeout: sseWriteTimeout}
	}
	return fasthttp.RequestConfig{}
}

// quickAckListener wraps a net.Listener so that each accepted connection
// gets TCP_QUICKACK set immediately. This tells the kernel to ACK
// received packets without delay, reducing perceived latency for
// keep-alive clients. On non-Linux platforms SetTCPQuickAckConn is a
// no-op, so the wrapper has zero overhead.
type quickAckListener struct {
	net.Listener
}

func newQuickAckListener(ln net.Listener) net.Listener {
	return &quickAckListener{Listener: ln}
}

func (l *quickAckListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	platform.SetTCPQuickAckConn(conn)
	return conn, nil
}

// setSocketOptions applies Linux-specific TCP optimizations to the
// listener socket: TCP_FASTOPEN (data in SYN, -1 RTT) and
// TCP_DEFER_ACCEPT (defer accept until data arrives). Both are no-ops
// on non-Linux platforms via the platform package.
func setSocketOptions(log observability.Logger, fastOpen, deferAccept, reusePort bool) func(string, string, syscall.RawConn) error {
	return func(network, address string, c syscall.RawConn) error {
		var fatalErr error
		if err := c.Control(func(fd uintptr) {
			if fastOpen {
				if err := platform.SetTCPFastOpen(int(fd), 16); err != nil {
					log.Warn("listener socket option failed", "option", "tcp_fast_open", "error", err)
				} else {
					log.Info("listener socket option enabled", "option", "tcp_fast_open")
				}
			}
			if deferAccept {
				if err := platform.SetTCPDeferAccept(int(fd), 1); err != nil {
					log.Warn("listener socket option failed", "option", "tcp_defer_accept", "error", err)
				} else {
					log.Info("listener socket option enabled", "option", "tcp_defer_accept")
				}
			}
			if reusePort {
				if err := platform.SetReusePort(int(fd)); err != nil {
					log.Warn("listener socket option failed", "option", "so_reuseport", "error", err)
					fatalErr = err
				} else {
					log.Info("listener socket option enabled", "option", "so_reuseport")
				}
			}
		}); err != nil {
			fatalErr = err
		}
		return fatalErr
	}
}

// ListenerConfig controls a single listener.
//
// MaxConnections, when > 0, caps the number of simultaneously open
// data-plane connections. Excess connections are accepted then
// immediately closed with a 503 response, preventing FD exhaustion
// under slowloris or connection-flood attacks.
// IdleTimeout is the keep-alive idle timeout; zero applies
// DefaultIdleTimeout. The same value drives the H1 fast-path parser's
// idle read deadline so the two never drift apart. ReadTimeout and
// MaxRequestBody bound each request's body read; zero applies the
// built-in defaults.
type ListenerConfig struct {
	Logger         observability.Logger
	FastPath       api.FastPathHandler
	FastMetrics    api.FastPathMetrics
	Handler        fasthttp.RequestHandler
	TLSConfig      *tls.Config
	Addr           string
	Scheme         string
	Name           string
	MaxConnections int
	IdleTimeout    time.Duration
	// ReadTimeout bounds how long reading a single request's header and
	// body may take (fasthttp ReadTimeout); zero applies
	// DefaultReadTimeout (30s).
	ReadTimeout time.Duration
	// MaxRequestBody caps the body of one request, in bytes. Larger
	// requests receive 413. Zero applies DefaultMaxRequestBodySize.
	MaxRequestBody int
	TCPFastOpen    bool
	TCPDeferAccept bool
	ReusePort      bool
}

// Listener wraps a fasthttp.Server with lifecycle methods matching
// the supervised-group contract. Each protocol has its own instance.
//
// Stable.
// state); the tool's interleaved order saves 8 bytes on a cold struct.
//
//nolint:govet // fieldalignment: grouped by role (deps, config, runtime
type Listener struct {
	logger         observability.Logger
	inner          *fasthttp.Server
	fastPath       api.FastPathHandler
	fastMetrics    api.FastPathMetrics
	resolved       atomic.Value // stores string
	addr           string
	name           string
	scheme         string
	maxConns       int
	idleTimeout    time.Duration
	readTimeout    time.Duration
	maxRequestBody int
	tcpFastOpen    bool
	tcpDeferAccept bool
	reusePort      bool
}

// DefaultIdleTimeout is the keep-alive idle timeout for data-plane
// listeners: how long a connection with no in-flight request stays open.
// Mirrors h1parser's default; listen.idle_timeout overrides both.
const DefaultIdleTimeout = 120 * time.Second

// DefaultReadTimeout bounds how long reading a single request's header
// and body may take (fasthttp ReadTimeout). listen.read_timeout
// overrides it.
const DefaultReadTimeout = 30 * time.Second

// resolveIdleTimeout applies the built-in default when the operator has
// not configured listen.idle_timeout.
func resolveIdleTimeout(v time.Duration) time.Duration {
	if v == 0 {
		return DefaultIdleTimeout
	}
	return v
}

// resolveReadTimeout applies the built-in default when the operator has
// not configured listen.read_timeout.
func resolveReadTimeout(v time.Duration) time.Duration {
	if v == 0 {
		return DefaultReadTimeout
	}
	return v
}

// DefaultMaxRequestBodySize caps the body of one request when the
// operator has not set listen.max_request_body.
const DefaultMaxRequestBodySize = h1parser.DefaultMaxBodySize

func resolveMaxRequestBody(v int) int {
	if v <= 0 {
		return DefaultMaxRequestBodySize
	}
	return v
}

// listenerErrorHandler answers an over-limit request body with 413, as
// the H1 fast path does. It serves the listener that runs without the
// fast path, where fasthttp's default handler would answer 400. The
// other request errors keep the statuses of that default.
func listenerErrorHandler(ctx *fasthttp.RequestCtx, err error) {
	var smallHeader *fasthttp.ErrSmallBuffer
	var netErr *net.OpError
	switch {
	case errors.Is(err, fasthttp.ErrBodyTooLarge):
		ctx.Error("Request body too large", fasthttp.StatusRequestEntityTooLarge)
	case errors.As(err, &smallHeader):
		ctx.Error("Too big request header", fasthttp.StatusRequestHeaderFieldsTooLarge)
	case errors.As(err, &netErr) && netErr.Timeout():
		ctx.Error("Request timeout", fasthttp.StatusRequestTimeout)
	default:
		ctx.Error("Error when parsing request", fasthttp.StatusBadRequest)
	}
}

// NewHTTP creates a plaintext HTTP/1.1 listener.
//
// Stable.
func NewHTTP(cfg ListenerConfig) *Listener {
	cfg.Logger = observability.ResolveLogger(cfg.Logger)
	idle := resolveIdleTimeout(cfg.IdleTimeout)

	srv := &fasthttp.Server{
		Handler:               cfg.Handler,
		ReadTimeout:           resolveReadTimeout(cfg.ReadTimeout),
		MaxRequestBodySize:    resolveMaxRequestBody(cfg.MaxRequestBody),
		ErrorHandler:          listenerErrorHandler,
		WriteTimeout:          safetyNetWriteTimeout,
		IdleTimeout:           idle,
		ReadBufferSize:        64 << 10,
		Concurrency:           maxServerConcurrency,
		NoDefaultServerHeader: true,
		NoDefaultContentType:  true,
		NoDefaultDate:         true,
		CloseOnShutdown:       true,
		HeaderReceived:        sseHeaderReceived,
		// Route fasthttp's internal error diagnostics (accept failures,
		// per-connection serve errors) into slog instead of its raw
		// stderr default logger; see FastHTTPLogger.
		Logger: observability.NewFastHTTPLogger(cfg.Logger, "http"),
	}
	return &Listener{
		inner:          srv,
		addr:           cfg.Addr,
		name:           "http",
		logger:         cfg.Logger,
		maxConns:       cfg.MaxConnections,
		idleTimeout:    idle,
		readTimeout:    resolveReadTimeout(cfg.ReadTimeout),
		maxRequestBody: resolveMaxRequestBody(cfg.MaxRequestBody),
		tcpFastOpen:    cfg.TCPFastOpen,
		tcpDeferAccept: cfg.TCPDeferAccept,
		reusePort:      cfg.ReusePort,
		fastPath:       cfg.FastPath,
		fastMetrics:    cfg.FastMetrics,
		scheme:         cfg.Scheme,
	}
}

// NewHTTPS creates an HTTP/1.1 TLS listener.
//
// Stable.
func NewHTTPS(cfg ListenerConfig) *Listener {
	cfg.Logger = observability.ResolveLogger(cfg.Logger)
	if cfg.TLSConfig == nil {
		cfg.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	cfg.TLSConfig.NextProtos = append(cfg.TLSConfig.NextProtos, "http/1.1")

	srv := &fasthttp.Server{
		Handler:               cfg.Handler,
		ReadTimeout:           resolveReadTimeout(cfg.ReadTimeout),
		MaxRequestBodySize:    resolveMaxRequestBody(cfg.MaxRequestBody),
		ErrorHandler:          listenerErrorHandler,
		WriteTimeout:          safetyNetWriteTimeout,
		IdleTimeout:           resolveIdleTimeout(cfg.IdleTimeout),
		ReadBufferSize:        64 << 10,
		Concurrency:           maxServerConcurrency,
		NoDefaultServerHeader: true,
		NoDefaultContentType:  true,
		NoDefaultDate:         true,
		CloseOnShutdown:       true,
		TLSConfig:             cfg.TLSConfig,
		HeaderReceived:        sseHeaderReceived,
		// Route fasthttp's internal error diagnostics into slog instead
		// of its raw stderr default logger; see FastHTTPLogger.
		Logger: observability.NewFastHTTPLogger(cfg.Logger, "https"),
	}
	return &Listener{
		inner:          srv,
		addr:           cfg.Addr,
		name:           "https",
		logger:         cfg.Logger,
		maxConns:       cfg.MaxConnections,
		idleTimeout:    resolveIdleTimeout(cfg.IdleTimeout),
		readTimeout:    resolveReadTimeout(cfg.ReadTimeout),
		maxRequestBody: resolveMaxRequestBody(cfg.MaxRequestBody),
		tcpFastOpen:    cfg.TCPFastOpen,
		tcpDeferAccept: cfg.TCPDeferAccept,
		reusePort:      cfg.ReusePort,
		fastPath:       cfg.FastPath,
		fastMetrics:    cfg.FastMetrics,
		scheme:         cfg.Scheme,
	}
}

// Serve starts the listener and blocks until ctx is cancelled. When
// SO_REUSEPORT is enabled and supported, N parallel accept loops (one
// per GOMAXPROCS) share the same port, distributing connections via
// kernel-level hashing. Otherwise a single accept loop is used.
//
// Stable.
func (s *Listener) Serve(ctx context.Context) error {
	if s.reusePort && platform.ReusePortSupported {
		return s.serveMulti(ctx)
	}
	return s.serveSingle(ctx)
}

// fastPathEnabled reports whether the fast-path H1 parser is active.
func (s *Listener) fastPathEnabled() bool {
	return s.fastPath != nil
}

// logReusePortStart logs the listener startup with reuse-port info.
func (s *Listener) logReusePortStart(addr string, n int) {
	if s.fastPathEnabled() {
		s.logger.Info("listener started with H1 fast path + SO_REUSEPORT",
			"name", s.name, "addr", addr, "listeners", n)
	} else {
		s.logger.Info("listener started with SO_REUSEPORT",
			"name", s.name, "addr", addr, "listeners", n)
	}
}

// serveSingle runs a single accept loop — the traditional listener model.
func (s *Listener) serveSingle(ctx context.Context) error {
	lc := net.ListenConfig{
		Control: setSocketOptions(s.logger, s.tcpFastOpen, s.tcpDeferAccept, false),
		// KeepAlive: -1 skips the runtime's accept-time TCP keep-alive
		// setsockopt batch — measured 5 setsockopt syscalls per accepted
		// connection on Linux (SO_KEEPALIVE + TCP_KEEPIDLE/INTVL/CNT).
		// Dead peers are reaped by the h1parser's idle read deadline
		// (listen.idle_timeout) at coarser granularity; NGINX likewise
		// leaves client keep-alive off unless so_keepalive is configured.
		KeepAlive: -1,
	}
	ln, err := lc.Listen(ctx, "tcp", s.addr)
	if err != nil {
		return err
	}
	s.resolved.Store(ln.Addr().String())

	if s.maxConns > 0 {
		ln = newConnLimitListener(ln, s.maxConns, s.logger, s.fastMetrics)
	}

	s.logger.Info("listener started",
		"name", s.name,
		"addr", s.resolved.Load().(string))

	if s.name == "https" {
		ln = tls.NewListener(ln, s.inner.TLSConfig)
	}

	if s.fastPathEnabled() {
		s.logger.Info("listener started with H1 fast path",
			"name", s.name,
			"addr", s.resolved.Load().(string))
		return s.serveFastPath(ctx, ln)
	}

	errCh := make(chan error, 1)
	go func() { errCh <- s.inner.Serve(newQuickAckListener(ln)) }()

	select {
	case <-ctx.Done():
		_ = ln.Close()
		_ = s.inner.Shutdown()
		return nil
	case err := <-errCh:
		if err != nil && !errors.Is(err, fasthttp.ErrConnectionClosed) {
			return err
		}
		return nil
	}
}

// serveMulti creates N=runtime.GOMAXPROCS(0) listeners with SO_REUSEPORT
// so the kernel distributes incoming connections across them. All N
// listeners share a single connection-limit semaphore. If the first
// listener creation fails (e.g. SO_REUSEPORT unsupported at runtime),
// it falls back to serveSingle.
//
//nolint:gocyclo // 17: multi-protocol serving is branchy
func (s *Listener) serveMulti(ctx context.Context) error {
	n := runtime.GOMAXPROCS(0)

	var sem chan struct{}
	if s.maxConns > 0 {
		sem = make(chan struct{}, s.maxConns)
	}

	control := setSocketOptions(s.logger, s.tcpFastOpen, s.tcpDeferAccept, true)
	lc := net.ListenConfig{
		Control: control,
		// See serveSingle: skip accept-time keep-alive setsockopts.
		KeepAlive: -1,
	}

	listeners := make([]net.Listener, 0, n)
	var firstAddr string

	for range n {
		ln, err := lc.Listen(ctx, "tcp", s.addr)
		if err != nil {
			for _, l := range listeners {
				_ = l.Close()
			}
			if len(listeners) == 0 {
				s.logger.Warn("reuse_port: listener creation failed, falling back to single listener",
					"error", err)
				return s.serveSingle(ctx)
			}
			s.logger.Warn("reuse_port: partial creation, using fewer listeners",
				"created", len(listeners), "requested", n, "error", err)
			break
		}
		if firstAddr == "" {
			firstAddr = ln.Addr().String()
		}
		if s.maxConns > 0 {
			ln = newConnLimitListenerWithSem(ln, sem, s.logger, s.fastMetrics)
		}
		if s.name == "https" {
			ln = tls.NewListener(ln, s.inner.TLSConfig)
		}
		listeners = append(listeners, ln)
	}

	s.resolved.Store(firstAddr)
	s.logReusePortStart(firstAddr, len(listeners))

	if s.fastPathEnabled() {
		return s.serveMultiFastPath(ctx, listeners)
	}

	errCh := make(chan error, len(listeners))
	for _, ln := range listeners {
		go func(l net.Listener) {
			if err := s.inner.Serve(newQuickAckListener(l)); err != nil && !errors.Is(err, fasthttp.ErrConnectionClosed) {
				errCh <- err
			}
		}(ln)
	}

	select {
	case <-ctx.Done():
		for _, l := range listeners {
			_ = l.Close()
		}
		_ = s.inner.Shutdown()
		return nil
	case err := <-errCh:
		for _, l := range listeners {
			_ = l.Close()
		}
		_ = s.inner.Shutdown()
		return err
	}
}

// Shutdown gracefully stops the listener, waiting for in-flight
// requests to complete. Safe to call concurrently with Serve.
func (s *Listener) Shutdown(_ context.Context) error {
	// Serve's ctx.Done branch may have already closed the listener
	// and called inner.Shutdown concurrently. A double-close surfaces
	// as net.ErrClosed — the listener is in the desired state, so
	// suppress the benign error instead of logging it as shutdown noise.
	if err := s.inner.Shutdown(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

// Name returns the protocol label ("http", "https").
func (s *Listener) Name() string { return s.name }

// Addr returns the resolved listen address after Serve has been called.
func (s *Listener) Addr() string {
	if v := s.resolved.Load(); v != nil {
		return v.(string)
	}
	return s.addr
}

// connRejectionWarnInterval bounds the warn-log rate on the connection
// refusal path: one line per interval, with the count of suppressed
// rejections folded into the next line. A connection flood used to cost
// one structured-log line per refusal (24,040 lines in one measured
// run) — the refusal path itself became the expense exactly when the
// process was busiest. The bouine_conn_rejections_total counter stays
// exact; only the log is sampled.
const connRejectionWarnInterval = 10 * time.Second

// connLimitListener wraps a net.Listener with a semaphore that caps
// the number of concurrently accepted connections. When the limit is
// reached, new connections are closed immediately to prevent FD
// exhaustion under connection-flood attacks (e.g. slowloris).
type connLimitListener struct {
	net.Listener
	sem chan struct{}
	log observability.Logger
	// metrics receives one IncrementConnRejection per refused
	// connection (exact, unlike the rate-limited warn log). nil-safe.
	metrics api.FastPathMetrics
	// nowFn and warnEvery bound the warn-log rate; injectable for tests
	// (no sleeps in tests).
	nowFn      func() time.Time
	warnEvery  time.Duration
	open       int32        // atomic, for observability only
	lastWarn   atomic.Int64 // unix nano of the last emitted warn line
	suppressed atomic.Int64 // rejections since the last emitted line
}

// maxConnsError represents a connection-limit-reached error. It implements
// net.Error with Temporary()=true. Accept now loops internally instead of
// returning this error, but the type is kept for testing.
type maxConnsError struct{}

func (maxConnsError) Error() string   { return "max_connections reached" }
func (maxConnsError) Timeout() bool   { return false }
func (maxConnsError) Temporary() bool { return true }

func newConnLimitListener(inner net.Listener, max int, log observability.Logger, metrics api.FastPathMetrics) net.Listener {
	return newConnLimitListenerWithSem(inner, make(chan struct{}, max), log, metrics)
}

func newConnLimitListenerWithSem(inner net.Listener, sem chan struct{}, log observability.Logger, metrics api.FastPathMetrics) net.Listener {
	return &connLimitListener{
		Listener:  inner,
		sem:       sem,
		log:       log,
		metrics:   metrics,
		nowFn:     time.Now,
		warnEvery: connRejectionWarnInterval,
	}
}

func (l *connLimitListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.sem <- struct{}{}:
			atomic.AddInt32(&l.open, 1)
			return &connLimitConn{Conn: conn, sem: l.sem, open: &l.open}, nil
		default:
			// Limit reached — send 503 then close, and loop to accept
			// the next connection. This avoids returning a temporary
			// error that fasthttp.Server.Serve would treat as permanent
			// (it only checks Timeout, not Temporary).
			_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			_, _ = conn.Write([]byte("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))
			_ = conn.Close()
			l.reject()
		}
	}
}

// reject accounts for one refused connection: the exact counter
// increment, and a warn-log line rate-limited to one per warnEvery.
// Concurrent refusals serialize on the lastWarn CAS; the losers land in
// suppressed and are reported on the next emitted line.
func (l *connLimitListener) reject() {
	if l.metrics != nil {
		l.metrics.IncrementConnRejection()
	}
	now := l.nowFn().UnixNano()
	last := l.lastWarn.Load()
	if now-last >= int64(l.warnEvery) && l.lastWarn.CompareAndSwap(last, now) {
		l.log.Warn("connection rejected: max_connections reached",
			"suppressed_since_last", l.suppressed.Swap(0))
		return
	}
	l.suppressed.Add(1)
}

// connLimitConn releases the semaphore slot when the connection is
// closed, ensuring accurate accounting even if the server doesn't
// explicitly close connections.
type connLimitConn struct {
	net.Conn
	sem  chan struct{}
	open *int32
	once sync.Once
}

func (c *connLimitConn) Close() error {
	c.once.Do(func() {
		<-c.sem
		atomic.AddInt32(c.open, -1)
	})
	return c.Conn.Close()
}

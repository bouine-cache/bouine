// Package h1parser implements a zero-allocation HTTP/1.1 request parser
// for the cache hit fast path: requests parse from a net.Conn into a
// stack-allocated RawRequest, bypassing fasthttp's pooled machinery on
// hits; on fall-through a *fasthttp.RequestCtx is built and the fallback
// handler called directly — no byte reconstruction or net/http handoff.
//
// Unstable.
package h1parser

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// readBufferSize is the pooled read buffer size; 16 KB covers 99.9%+ of
// real-world request headers — larger requests fall through to the fallback.
const readBufferSize = 16 * 1024

// oversizeBufferSize is the fallback bufio.Reader size: the 16 KiB already
// buffered plus the wire remainder must fit, and the per-header caps
// (AGENTS.md §6) bound the head at 64 KiB.
const oversizeBufferSize = 64 * 1024

// refreshThreshold is the minimum remaining read-deadline window below which
// Serve re-arms it — one setsockopt per interval, not per request.
const refreshThreshold = 2 * time.Second

// writeRefreshThreshold is the minimum remaining write-deadline window below
// which serveHit re-arms the safety net (mirrors the read-refresh strategy):
// each hit gets at least this much write budget; the full window (p.writeTime,
// 5 minutes) is far larger.
const writeRefreshThreshold = time.Minute

// DefaultReadTimeout bounds how long reading one request's body may take
// on the fall-through path.
const DefaultReadTimeout = 30 * time.Second

// DefaultMaxBodySize caps one request's body (fasthttp's default); a declared
// Content-Length within it is pre-allocated, so it is also what one idle
// connection can pin in memory.
const DefaultMaxBodySize = 4 << 20

// Parser parses HTTP/1.1 requests from a net.Conn and dispatches to
// the fast path or falls through to the fasthttp.RequestHandler.
type Parser struct {
	fastPath      api.FastPathHandler
	fallback      fasthttp.RequestHandler
	nowFunc       func() time.Time
	metricsHook   func(pool, trafficClass, cacheResult, source string, status, bytesOut int, duration time.Duration)
	smugglingHook func()
	// connState is invoked around each request; the listener uses it to
	// distinguish idle from in-flight connections during graceful shutdown
	// (fasthttp.Server.Shutdown parity).
	connState func(conn net.Conn, active bool)
	// fallReaderPool caches 16 KiB readers for fall-through replays — a fresh
	// reader per fall-through was ~50% of all allocated bytes under load;
	// reset on checkout and release (AGENTS.md §7) so entries never pin a
	// connection; reuse is safe: fasthttp copies header values out of the
	// peek buffer into its own buckets.
	fallReaderPool sync.Pool

	// oversizeReaderPool caches the 64 KiB readers for the oversize-header
	// fallback (handleFallThroughRaw); separate pool so the common path
	// does not pay 64 KiB per entry.
	oversizeReaderPool sync.Pool

	// headBufPool caches the serialized fall-through response heads for the
	// vectorized write (writeResponseBuffers): fasthttp's Response.WriteTo
	// copies head+body through a 4 KiB bufio and issues one write() per fill,
	// while net.Buffers.WriteTo sends head+body in a single writev with no
	// copy. Oversized heads (> maxPooledHeadBytes) are not returned.
	headBufPool sync.Pool

	scheme    string
	idleRead  time.Duration
	writeTime time.Duration

	// readTimeout bounds the fall-through body read; maxBodySize caps it.
	// Zero removes either bound.
	readTimeout time.Duration
	maxBodySize int
}

// New creates a Parser; a nil fastPath sends every request to fallback,
// which must not be nil.
func New(fastPath api.FastPathHandler, fallback fasthttp.RequestHandler, opts ...Option) *Parser {
	p := &Parser{
		fastPath:    fastPath,
		fallback:    fallback,
		nowFunc:     time.Now,
		idleRead:    120 * time.Second, // matches the fasthttp IdleTimeout; nginx uses 65s
		writeTime:   5 * time.Minute,
		readTimeout: DefaultReadTimeout,
		maxBodySize: DefaultMaxBodySize,
	}
	for _, opt := range opts {
		opt(p)
	}
	p.fallReaderPool.New = func() any { return bufio.NewReaderSize(eofReader{}, readBufferSize) }
	p.oversizeReaderPool.New = func() any { return bufio.NewReaderSize(eofReader{}, oversizeBufferSize) }
	p.headBufPool.New = func() any { b := make([]byte, 0, 2048); return &b }
	return p
}

// maxPooledHeadBytes caps what headBufPool retains; larger serialized heads
// are garbage-collected instead of pinning memory per pooled entry.
const maxPooledHeadBytes = 64 << 10

// Option configures a Parser.
type Option func(*Parser)

// WithNowFunc sets the time function (default time.Now).
func WithNowFunc(fn func() time.Time) Option {
	return func(p *Parser) { p.nowFunc = fn }
}

// WithIdleReadTimeout sets the read deadline for parsing a request.
func WithIdleReadTimeout(d time.Duration) Option {
	return func(p *Parser) { p.idleRead = d }
}

// WithWriteTimeout sets the write deadline for responses.
func WithWriteTimeout(d time.Duration) Option {
	return func(p *Parser) { p.writeTime = d }
}

// WithReadTimeout sets how long reading one request's body may take;
// zero removes the bound.
func WithReadTimeout(d time.Duration) Option {
	return func(p *Parser) { p.readTimeout = d }
}

// WithMaxBodySize caps the body of one request, in bytes; zero removes the cap.
func WithMaxBodySize(n int) Option {
	return func(p *Parser) { p.maxBodySize = n }
}

// WithScheme sets the URL scheme ("http" or "https") used to build cache
// keys; the listener sets it based on whether the connection is TLS.
func WithScheme(scheme string) Option {
	return func(p *Parser) { p.scheme = scheme }
}

// WithMetricsHook sets a callback invoked after each fast-path hit.
func WithMetricsHook(fn func(pool, trafficClass, cacheResult, source string, status, bytesOut int, duration time.Duration)) Option {
	return func(p *Parser) { p.metricsHook = fn }
}

// WithSmugglingHook sets a callback invoked on HTTP smuggling detection.
func WithSmugglingHook(fn func()) Option {
	return func(p *Parser) { p.smugglingHook = fn }
}

// WithConnStateHook sets a callback invoked around each request (active=true
// after head parse, false once the response is written); it runs on every
// request, including hits, and must not allocate (zero-alloc hit budget).
func WithConnStateHook(fn func(conn net.Conn, active bool)) Option {
	return func(p *Parser) { p.connState = fn }
}

// markActive reports the connection as serving a request. Zero-alloc.
func (p *Parser) markActive(conn net.Conn) {
	if p.connState != nil {
		p.connState(conn, true)
	}
}

// markIdle reports the connection as back to idle keep-alive. Zero-alloc.
func (p *Parser) markIdle(conn net.Conn) {
	if p.connState != nil {
		p.connState(conn, false)
	}
}

// serveResult tells the Serve keep-alive loop what to do next.
type serveResult int

const (
	// serveContinue means the connection is ready for the next request.
	serveContinue serveResult = iota
	// serveClose means the connection must be closed and Serve returns.
	serveClose
	// serveContinueLeftover: ready for the next request and the caller must
	// adopt the leftover as the next parse prefix (pipelined bytes a
	// fallback-served request's reader buffered past its body).
	serveContinueLeftover
)

// refreshReadDeadline re-arms the read deadline when the remaining window
// drops below refreshThreshold — one setsockopt per interval, not per request.
func (p *Parser) refreshReadDeadline(conn net.Conn, deadline *time.Time) error {
	if remaining := deadline.Sub(p.nowFunc()); remaining >= refreshThreshold {
		return nil
	}
	*deadline = p.nowFunc().Add(p.idleRead)
	return conn.SetReadDeadline(*deadline)
}

// rearmAfterFallThrough restores the parser's deadline ownership after the
// fallback ran: read deadline re-armed (slowloris protection), write tracker
// reset so the next hit re-arms it.
func (p *Parser) rearmAfterFallThrough(conn net.Conn, deadline *time.Time, wd *time.Time) error {
	*deadline = p.nowFunc().Add(p.idleRead)
	if err := conn.SetReadDeadline(*deadline); err != nil {
		return err
	}
	*wd = time.Time{}
	return nil
}

// serveFallThroughRequest runs the fallback for a parsed request and reports
// whether the connection may continue; smuggling requests get 400 (RFC 9110
// §6.6.2) and always close — ambiguous framing is unsafe for keep-alive reuse.
func (p *Parser) serveFallThroughRequest(conn net.Conn, req *api.RawRequest, excess []byte, deadline *time.Time, wd *time.Time) (serveResult, []byte, error) {
	if req == nil {
		// Oversize headers (>16 KiB): excess holds the buffered prefix; hand it
		// to the fallback via a prefix conn. The fallback owns the read state
		// afterwards, so the connection closes.
		if len(excess) == 0 {
			return serveClose, nil, nil
		}
		p.handleFallThroughRaw(conn, excess)
		return serveClose, nil, nil
	}
	if smugglingDetected(req) {
		_ = writeBadRequest(conn)
		return serveClose, nil, nil
	}
	close, leftover, err := p.handleFallThrough(conn, req, excess)
	if err != nil {
		return serveClose, nil, err
	}
	if close {
		return serveClose, nil, nil
	}
	if err := p.rearmAfterFallThrough(conn, deadline, wd); err != nil {
		return serveClose, nil, err
	}
	return serveContinueLeftover, leftover, nil
}

// Serve handles one connection: a keep-alive loop dispatching hits to the
// fast path and misses to the fallback, until Connection: close, a read
// error, or the idle deadline.
func (p *Parser) Serve(conn net.Conn) error {
	// No explicit SetKeepAlive/SetNoDelay: Go's TCPConn constructor already
	// applies TCP_NODELAY and the accept path enables TCP keep-alive — the
	// explicit calls were duplicate setsockopt syscalls. TCP_QUICKACK is
	// applied by the fast-path accept loop on the raw conn (fp_conn.go):
	// production conns arrive wrapped in *server.trackedConn for conn-state
	// tracking, and the setsockopt helper's *net.TCPConn assert would no-op
	// on the wrapper.
	var readBuf [readBufferSize]byte

	// scratch is the per-connection request struct — a fresh RawRequest per
	// request (~4 KB) was 99.3% of hit-path bytes, driving ~63 GC cycles/s.
	// Header strings alias readBuf, so nothing may retain a request beyond
	// its iteration (the fall-through contract already required that).
	var scratch api.RawRequest

	// Initial read deadline; refreshed lazily only when the remaining window
	// drops below the threshold, avoiding a setsockopt per request.
	deadline := p.nowFunc().Add(p.idleRead)
	if err := conn.SetReadDeadline(deadline); err != nil {
		return err
	}

	// writeDeadline mirrors the read refresh for the hit-path write safety
	// net; zero means "not armed". Fall-through paths own the OS write
	// deadline, so the tracker resets to zero after each one.
	var writeDeadline time.Time

	// excess carries pipelined bytes past the previous header terminator into
	// the next parse, so a hit followed by a pipelined request loops the fast
	// path instead of falling through.
	var excess []byte
	for {
		if err := p.refreshReadDeadline(conn, &deadline); err != nil {
			return err
		}

		req, fallThrough, next, err := p.parseRequest(conn, &readBuf, &scratch, excess)
		if err != nil {
			return err
		}
		excess = next
		p.markActive(conn)
		if fallThrough {
			res, left, err := p.serveFallThroughRequest(conn, req, excess, &deadline, &writeDeadline)
			excess = adoptLeftover(res, left, excess)
			if res == serveClose || err != nil {
				return err
			}
			p.markIdle(conn)
			continue
		}

		// On a miss serveFastHit runs the fallback itself (fastPathMissResult),
		// so its result is final; serveFastMiss below runs only when
		// p.fastPath is nil.
		if p.fastPath != nil {
			res, left, err := p.serveFastHit(conn, req, excess, &deadline, &writeDeadline)
			excess = adoptLeftover(res, left, excess)
			if err != nil {
				return err
			}
			if res == serveClose {
				return nil
			}
			// Either way the next prefix is already held: the parser's excess on
			// a hit, the fallback reader's leftover on a miss.
			p.markIdle(conn)
			continue
		}

		// Miss path (only when no fast path is wired): run the fallback handler.
		res, left, err := p.serveFastMiss(conn, req, excess, &deadline, &writeDeadline)
		excess = adoptLeftover(res, left, excess)
		if res == serveClose || err != nil {
			return err
		}
		p.markIdle(conn)
	}
}

// adoptLeftover picks the next request's prefix after one loop iteration:
// a fallback result (serveContinueLeftover) consumed the parser excess as
// the request body, so the leftover replaces it; hits keep the parser
// excess, everything else clears it.
func adoptLeftover(res serveResult, left, parserExcess []byte) []byte {
	if res == serveContinueLeftover {
		return left
	}
	if res == serveContinue {
		return parserExcess
	}
	return nil
}

// serveFastMiss runs the blocking fallback for a request the fast path
// declined, then re-arms the parser's deadlines; serveClose ends the connection.
func (p *Parser) serveFastMiss(conn net.Conn, req *api.RawRequest, excess []byte, deadline *time.Time, wd *time.Time) (serveResult, []byte, error) {
	close, leftover, ftErr := p.handleFallThrough(conn, req, excess)
	if ftErr != nil {
		return serveClose, nil, ftErr
	}
	if close {
		return serveClose, nil, nil
	}
	// Re-arm the read deadline for the next keep-alive request.
	*deadline = p.nowFunc().Add(p.idleRead)
	if err := conn.SetReadDeadline(*deadline); err != nil {
		return serveClose, nil, err
	}
	// handleFallThrough cleared the OS write deadline; reset the tracker so the
	// next hit re-arms it.
	*wd = time.Time{}
	return serveContinueLeftover, leftover, nil
}

// serveFastHit tries the fast path for a parsed request; a hit serves the
// response directly, a miss delegates to fastPathMissResult (which runs the
// fallback and returns its outcome).
func (p *Parser) serveFastHit(conn net.Conn, req *api.RawRequest, excess []byte, deadline *time.Time, wd *time.Time) (serveResult, []byte, error) {
	now := p.nowFunc()
	// The hit-duration metric is µs-scale — the consumer histogram
	// (bouine_request_duration_seconds) buckets at 0.5ms/1ms — so it must
	// not read nowFunc: the engine injects a 1ms-cached CoarseClock there
	// for the second-scale uses (TTL/Age evaluation, deadline refresh
	// thresholds), and a quantized clock flattens every sub-millisecond hit
	// to a 0 duration. These two reads are the only precise clock reads on
	// the hit path (~50ns) and are taken only when a hook will consume
	// them; TryHit and the deadline logic stay on the cached clock.
	var hitStart time.Time
	if p.metricsHook != nil {
		hitStart = time.Now()
	}
	resp, hit := p.fastPath.TryHit(req, now)
	if !hit || resp == nil {
		// Miss sentinel: the caller runs the miss path via serveFallThroughRequest.
		return p.fastPathMissResult(conn, req, excess, deadline, wd)
	}
	if err := p.serveHit(conn, resp, now, wd); err != nil {
		p.fastPath.Release(resp)
		return serveClose, nil, err
	}
	if p.metricsHook != nil {
		dur := time.Since(hitStart)
		p.metricsHook(resp.Pool, resp.TrafficClass, resp.CacheResult,
			resp.Source, resp.StatusCode, resp.BytesOut, dur)
		req.Source = resp.Source
	}
	closeConn := resp.CloseConn
	p.fastPath.Release(resp)
	if closeConn {
		// Connection: close (RFC 9112 §9.6) was echoed in the response —
		// the connection must not be reused after it.
		return serveClose, nil, nil
	}
	if len(excess) == 0 {
		return serveContinue, nil, nil
	}
	// Pipelined bytes past this header block: a qualified GET/HEAD never
	// carries body framing (CL/TE would have set DisqualifyFastPath), so the
	// excess is always the next request head — serveContinue lets the loop
	// re-parse it and try the fast path again.
	return serveContinue, nil, nil
}

// fastPathMissResult runs the fallback for a request the fast path declined
// (miss, conditional, range) and converts the fall-through outcome into a
// serveResult.
func (p *Parser) fastPathMissResult(conn net.Conn, req *api.RawRequest, excess []byte, deadline *time.Time, wd *time.Time) (serveResult, []byte, error) {
	close, leftover, err := p.handleFallThrough(conn, req, excess)
	if err != nil {
		return serveClose, nil, err
	}
	if close {
		return serveClose, nil, nil
	}
	if err := p.rearmAfterFallThrough(conn, deadline, wd); err != nil {
		return serveClose, nil, err
	}
	// Always serveContinueLeftover on the miss path (even with an empty
	// leftover) so the loop adopts `left` as the next prefix instead of
	// reusing the hit-path excess.
	return serveContinueLeftover, leftover, nil
}

// badRequestResponse is the pre-serialized 400 written on smuggling
// detection (RFC 9110 §6.6.2).
var badRequestResponse = []byte("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")

// writeBadRequest writes the pre-serialized 400 and closes — ambiguous
// framing is unsafe for keep-alive reuse.
func writeBadRequest(conn net.Conn) error {
	_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := conn.Write(badRequestResponse)
	return err
}

// contentTooLargeResponse is the pre-serialized 413 for over-cap bodies.
var contentTooLargeResponse = []byte("HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")

// writeContentTooLarge answers an over-limit body with 413.
func writeContentTooLarge(conn net.Conn) error {
	_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := conn.Write(contentTooLargeResponse)
	return err
}

// writeBodyReadError answers a failed body read: 413 for an over-limit body,
// nothing for any other failure (e.g. a timed-out client).
func writeBodyReadError(conn net.Conn, err error) {
	if errors.Is(err, fasthttp.ErrBodyTooLarge) {
		_ = writeContentTooLarge(conn)
	}
}

// parseRequest reads and parses one request from conn; the result aliases
// scratch and readBuf (valid only until the next parseRequest on this
// connection). prefix carries pipelined bytes left by the previous request.
func (p *Parser) parseRequest(conn net.Conn, readBuf *[readBufferSize]byte, scratch *api.RawRequest, prefix []byte) (*api.RawRequest, bool, []byte, error) {
	buf := readBuf[:0]
	if len(prefix) > 0 {
		// Pipelined bytes are a suffix of readBuf, so the copy may overlap
		// (copy handles that); skip the first read.
		n := copy(buf[:cap(buf)], prefix)
		buf = buf[:n]
	}

	headerEnd := -1
	for {
		if len(buf) > 0 {
			// Buffered bytes may already hold the next terminator — scan
			// before reading more.
			if idx := findHeaderEnd(buf); idx >= 0 {
				headerEnd = idx
				break
			}
		}
		n, err := conn.Read(buf[len(buf):cap(buf)])
		if n > 0 {
			buf = buf[:len(buf)+n]
		}
		if err != nil {
			if err == io.EOF && len(buf) > 0 {
				break
			}
			return nil, true, nil, err
		}
		if idx := findHeaderEnd(buf); idx >= 0 {
			headerEnd = idx
			break
		}
		if len(buf) >= cap(buf) {
			// Headers exceeded readBufferSize: hand the buffered bytes back so
			// the caller wraps the conn with oversizeHeaderConn and the
			// fallback parses the full request instead of dropping it.
			return nil, true, buf, nil
		}
	}

	req, fallThrough, excess, err := p.parseBuffer(buf, headerEnd, scratch)
	if err != nil || fallThrough {
		return req, fallThrough, excess, err
	}
	return req, false, excess, nil
}

// parseBuffer parses one request from a fully-read header block; headerEnd
// is just past the \r\n\r\n terminator, or -1 when the buffer ended at EOF
// without one. The result aliases scratch and buf, valid only until the next
// parse call.
func (p *Parser) parseBuffer(buf []byte, headerEnd int, scratch *api.RawRequest) (*api.RawRequest, bool, []byte, error) {
	req := scratch
	// Soft reset: assign scalars instead of zeroing the struct — the
	// [100]RawHeader array (~3.3 KB) is never read past NHeaders, and a
	// struct-literal memset would evict ~56 cache lines the header writes
	// immediately refill; parseHeaders re-derives every flag field.
	req.Method = ""
	req.Path = ""
	req.Query = ""
	req.Host = ""
	req.HTTPVersion = ""
	req.CacheControlRaw = ""
	req.ScanFlags = 0
	req.NHeaders = 0
	req.ConnectionClose = false
	req.OwnerMiss = false
	req.OwnerGateReject = false
	req.OwnerShed = false
	req.OwnerResolver = nil
	req.Source = ""
	req.Scheme = p.scheme
	if err := parseRequestLine(buf, req); err != nil {
		return nil, true, nil, err
	}
	if err := parseHeaders(buf, req); err != nil {
		return nil, true, nil, err
	}

	if smugglingDetected(req) {
		if p.smugglingHook != nil {
			p.smugglingHook()
		}
		return req, true, nil, nil
	}

	var excess []byte
	if headerEnd >= 0 && headerEnd < len(buf) {
		excess = buf[headerEnd:]
	}
	return req, false, excess, nil
}

// headerTerm is hoisted to a package var: a per-call []byte("\r\n\r\n")
// escapes to the heap once PGO raises the inline budget (+1 allocs/op on
// the hit path with the committed profile); a shared slice stays
// allocation-free at any inline depth.
var headerTerm = []byte("\r\n\r\n")

// findHeaderEnd searches for the \r\n\r\n terminator in buf.
func findHeaderEnd(buf []byte) int {
	idx := bytes.Index(buf, headerTerm)
	if idx < 0 {
		return -1
	}
	return idx + 4
}

// parseRequestLine parses the first line: "METHOD SP PATH SP VERSION\r\n".
func parseRequestLine(buf []byte, req *api.RawRequest) error {
	lineEnd := 0
	for lineEnd < len(buf) && buf[lineEnd] != '\r' {
		lineEnd++
	}
	if lineEnd >= len(buf)-1 || buf[lineEnd+1] != '\n' {
		return errors.New("h1parser: malformed request line")
	}
	line := buf[:lineEnd]
	// A bare LF in the request line rides into Method/Path/Version; the
	// direct paths re-serialize those fields verbatim, handing the origin a
	// second request line. Decline the fast path (the fallback's parser
	// rejects the request), exactly like a bare LF in a header value.
	if bytes.IndexByte(line, '\n') >= 0 {
		req.ScanFlags |= api.DisqualifyFastPath
	}

	sp1 := 0
	for sp1 < len(line) && line[sp1] != ' ' {
		sp1++
	}
	if sp1 == len(line) {
		return errors.New("h1parser: missing path")
	}
	req.Method = header.BytesToString(line[:sp1])

	sp2 := sp1 + 1
	for sp2 < len(line) && line[sp2] != ' ' {
		sp2++
	}
	if sp2 == len(line) {
		return errors.New("h1parser: missing version")
	}
	fullPath := header.BytesToString(line[sp1+1 : sp2])

	if q := indexByte(fullPath, '?'); q >= 0 {
		req.Path = fullPath[:q]
		req.Query = fullPath[q+1:]
	} else {
		req.Path = fullPath
	}

	req.HTTPVersion = header.BytesToString(line[sp2+1:])

	return nil
}

// parseHeaders parses header lines after the request line, deriving in the
// same pass everything downstream needs — Host (first wins), Cache-Control
// raw (last wins), scan flags (per api.ScanFlagForHeader), and the Connection
// close token — so no consumer re-scans the header array on the hit path
// (the fused scan).
func parseHeaders(buf []byte, req *api.RawRequest) error {
	pos := skipRequestLine(buf)

	for pos < len(buf) {
		if buf[pos] == '\r' && pos+1 < len(buf) && buf[pos+1] == '\n' {
			break
		}

		lineEnd := pos
		malformed := false
		for lineEnd < len(buf)-1 {
			c := buf[lineEnd]
			if c == '\r' {
				if buf[lineEnd+1] == '\n' {
					break
				}
				malformed = true
			} else if c == '\n' {
				malformed = true
			}
			lineEnd++
		}
		if lineEnd >= len(buf)-1 {
			break
		}
		// A bare LF or stray CR inside a header line stays inside the value
		// bytes; every re-serializer that emits the value verbatim (the
		// direct paths' origin head) would hand the origin a hidden line —
		// request smuggling against LF-tolerant origins. Decline the fast
		// path; the fallback's parser rejects the request instead.
		if malformed {
			req.ScanFlags |= api.DisqualifyFastPath
		}

		if buf[pos] == ' ' || buf[pos] == '\t' {
			return errors.New("h1parser: obs-fold not supported")
		}

		if req.NHeaders >= api.MaxRawHeaders {
			return errors.New("h1parser: too many headers")
		}

		appendHeader(req, buf[pos:lineEnd])

		pos = lineEnd + 2
	}

	// Connection: close (RFC 9110 §7.6.1 / RFC 9112 §9.6): appendHeader sets
	// the flag from any close token (!ConnectionClose guard skips decided
	// requests), so it needs no reset here.
	return nil
}

// ParseHeadersForTest exposes the real production header parser to other
// packages' test suites (cross-parser parity tests in internal/cache);
// not for production use.
func ParseHeadersForTest(buf []byte, req *api.RawRequest) error {
	return parseHeaders(buf, req)
}

// connectionCloseValue reports whether a Connection value carries a "close"
// token (RFC 9110 §7.6.1); zero allocation — tokens alias the read buffer.
func connectionCloseValue(val string) bool {
	if val == "" {
		return false
	}
	for _, token := range splitHeaderTokens(val) {
		if api.EqualFold(token, "close") {
			return true
		}
	}
	return false
}

// skipRequestLine advances past the first \r\n in buf.
func skipRequestLine(buf []byte) int {
	pos := 0
	for pos < len(buf)-1 && (buf[pos] != '\r' || buf[pos+1] != '\n') {
		pos++
	}
	return pos + 2
}

// smugglingDetected checks CL+TE together or duplicate Content-Length per
// RFC 9110 §6.6.2 and AGENTS.md §6 (both derived by the fused scan);
// hand-built requests that skip RecomputeScanFlags must call it first.
func smugglingDetected(req *api.RawRequest) bool {
	f := req.ScanFlags
	if f&api.FlagHasCL != 0 && f&api.FlagHasTE != 0 {
		return true
	}
	return f&api.FlagDuplicateCL != 0
}

// appendHeader parses one header line and folds the scan-flag/Host/
// Cache-Control/Connection-close derivation into the same pass (W2: no
// consumer re-scans the array); name dispatch is length-guarded before
// EqualFold — matched names have distinct lengths, so non-matches pay
// only a length compare.
func appendHeader(req *api.RawRequest, line []byte) {
	// IndexByte finds the first ':' exactly as the previous char walk did
	// (absent → -1 ≡ colon == len(line) → return; present at 0 → empty
	// key, same as before) — SIMD-accelerated in the runtime where the
	// walk paid one bounds-checked byte compare per name byte.
	colon := bytes.IndexByte(line, ':')
	if colon < 0 {
		return
	}

	key := header.BytesToString(line[:colon])
	valStart := colon + 1
	for valStart < len(line) && (line[valStart] == ' ' || line[valStart] == '\t') {
		valStart++
	}
	value := header.BytesToString(line[valStart:])

	req.Headers[req.NHeaders] = api.RawHeader{
		Key:   key,
		Value: value,
	}
	req.NHeaders++

	// Decide from the pre-merge flag state (merging first would make every
	// Host look like a duplicate); the second CL sets FlagDuplicateCL,
	// matching RecomputeScanFlags' saturated count (2+ duplicates are
	// smuggling either way).
	flags := api.ScanFlagForHeader(key, value)
	hostSeen := req.ScanFlags&api.FlagHostSeen != 0
	if flags&api.FlagHasCL != 0 && req.ScanFlags&api.FlagHasCL != 0 {
		flags |= api.FlagDuplicateCL
	}
	req.ScanFlags |= flags
	switch {
	case flags&api.FlagHostSeen != 0 && !hostSeen:
		req.Host = value
	case api.EqualFold(key, header.CacheControl):
		// Last Cache-Control wins, matching the pre-fusion scan.
		req.CacheControlRaw = value
	case flags&api.FlagHasConnection != 0 && !req.ConnectionClose:
		req.ConnectionClose = connectionCloseValue(value)
	}
}

// serveHit writes the fast path response via net.Buffers.WriteTo (single
// writev syscall on *net.TCPConn); the write deadline arms lazily — only on
// the first hit and when the remaining window drops below writeRefreshThreshold.
// The caller must Release resp after this returns.
func (p *Parser) serveHit(conn net.Conn, resp *api.FastPathResponse, now time.Time, wd *time.Time) error {
	if wd.IsZero() || wd.Sub(now) < writeRefreshThreshold {
		*wd = now.Add(p.writeTime)
		if err := conn.SetWriteDeadline(*wd); err != nil {
			return err
		}
	}
	// Write through the unwrapped conn (see unwrapConn): a Serve-side
	// wrapper would defeat net.Buffers.WriteTo's writev fast path — its
	// unexported stdlib interface assert only net package types satisfy —
	// degrading the hit to one Write syscall per buffer (three per hit:
	// status line, header block, body; see api.FastPathResponse.Buffers).
	// Deadlines still arm through conn — the wrapper delegates — and the
	// conn-state hook keeps receiving the wrapper.
	_, err := resp.Buffers.WriteTo(unwrapConn(conn))
	return err
}

// connUnwrapper is implemented by net.Conn wrappers that expose the
// underlying connection so the fast-path response write can reach the raw
// *net.TCPConn (see serveHit). Wrappers that do not implement it are written
// through directly, as before.
type connUnwrapper interface {
	Unwrap() net.Conn
}

// unwrapConn returns the conn beneath any Serve-side wrapper implementing
// connUnwrapper, or conn itself. Two consumers must see the raw conn:
//
//   - net.Buffers.WriteTo's writev fast path asserts an unexported stdlib
//     interface (net.buffersWriter) satisfied only by net package types —
//     writing through a wrapper degrades every hit to one Write syscall per
//     buffer (serveHit).
//   - fasthttp's RequestCtx.IsTLS() asserts the ctx conn too (its
//     tlsConnection unwraps only fasthttp's own perIPConn): a wrapper handed
//     to Init2 makes the fall-through treat TLS requests as plain http —
//     the fallback then keys and stores them under the http|… scheme while
//     the fast path looks up https|…, so TLS hits never happen, and
//     X-Forwarded-Proto / Location purge URLs mis-attribute the transport.
//
// Wrappers that do not implement connUnwrapper are returned unchanged.
func unwrapConn(conn net.Conn) net.Conn {
	if u, ok := conn.(connUnwrapper); ok {
		return u.Unwrap()
	}
	return conn
}

// eofReader is what pooled readers are Reset to on release: it never yields
// data (a reader can never serve stale bytes before its next checkout) and
// the Reset drops the previous prefixConn (and its net.Conn) reference.
type eofReader struct{}

func (eofReader) Read([]byte) (int, error) { return 0, io.EOF }

// acquireReader checks out a pooled reader re-pointed at rd; Reset discards
// leftover buffered bytes (pipelined bytes must never leak into the next
// parse) and keeps the buffer, so allocation happens only when the pool is cold.
func acquireReader(pool *sync.Pool, rd io.Reader) *bufio.Reader {
	br := pool.Get().(*bufio.Reader)
	br.Reset(rd)
	return br
}

// releaseReader returns br fully reset — buffered bytes discarded and the
// reader reference dropped so no pooled entry pins a prefixConn (and through
// it a net.Conn) past its request's lifetime (AGENTS.md §7: always reset on put).
func releaseReader(pool *sync.Pool, br *bufio.Reader) {
	br.Reset(eofReader{})
	pool.Put(br)
}

// handleFallThrough serves a miss by replaying the buffered request bytes
// through a prefixConn, so fasthttp's parser re-reads the request with full
// body framing (Content-Length, chunked, trailers, Expect: 100-continue)
// from the live socket. Returns (close, leftover, err): close=true ends the
// keep-alive loop; leftover is pipelined bytes the reader consumed past this
// request's body (only possible without CL/TE framing) — feed it back as the
// next parse prefix or the next pipelined request is silently dropped.
func (p *Parser) handleFallThrough(conn net.Conn, req *api.RawRequest, excess []byte) (bool, []byte, error) {
	if req == nil {
		return false, nil, errors.New("h1parser: nil request on fall-through")
	}

	head := rebuildRequestHead(req, excess)

	clientClose := isConnectionClose(req)

	// Reset deadlines so the fallback handler manages its own timeouts; a
	// body read arms its own below.
	_ = conn.SetReadDeadline(time.Time{})
	_ = conn.SetWriteDeadline(time.Time{})

	var ctx fasthttp.RequestCtx
	// The ctx must see the raw conn (see unwrapConn): fasthttp's IsTLS()
	// type-asserts it, and the fallback's cache key scheme, X-Forwarded-Proto
	// and Location purge URLs all derive from that flag — a Serve-side
	// wrapper handed here silently attributes TLS requests to plain http and
	// stores them where the fast path never looks (TestTLS_Termination).
	ctx.Init2(unwrapConn(conn), nil, false)

	rc := &prefixConn{Conn: conn, prefix: head}
	// 16 KiB matches readBufferSize: the rebuilt head plus buffered excess
	// can reach that size and fasthttp errors with "small read buffer"
	// otherwise. Pooled — see fallReaderPool — so this is a checkout.
	br := acquireReader(&p.fallReaderPool, rc)
	if err := ctx.Request.Header.Read(br); err != nil {
		// Malformed beyond what the fast parser rejected: connection state is
		// indeterminate — close, no error to propagate.
		releaseReader(&p.fallReaderPool, br)
		return true, nil, nil //nolint:nilerr // close-connection outcome, not an error to propagate
	}
	if err := p.readFallThroughBody(conn, &ctx.Request, br); err != nil {
		// A refused, oversized or interrupted body leaves the connection
		// indeterminate — close, not an error to propagate.
		writeBodyReadError(conn, err)
		releaseReader(&p.fallReaderPool, br)
		return true, nil, nil //nolint:nilerr // close-connection outcome, not an error to propagate
	}

	// Capture pipelined bytes the reader buffered past this body before the
	// reset; only an unframed request can leave any (a CL/TE body is consumed
	// exactly, so nothing beyond it belongs to this request).
	leftover := make([]byte, br.Buffered())
	_, _ = br.Read(leftover)
	releaseReader(&p.fallReaderPool, br)

	// Transfer the peer-branch hints so handleCacheMiss skips duplicate owner
	// lookups/peer RPCs and reuses the fetched resolver; only set when the
	// peer branch ran.
	transferOwnerMissHint(&ctx, req)

	p.fallback(&ctx)

	close, err := p.writeFallThroughResponse(conn, &ctx, clientClose)
	return close, leftover, err
}

// writeFallThroughResponse writes the fallback response and reports whether
// the connection may continue; shared by both fall-through paths.
func (p *Parser) writeFallThroughResponse(conn net.Conn, ctx *fasthttp.RequestCtx, clientClose bool) (bool, error) {
	// Propagate Connection: close to the response: fasthttp's serve loop
	// does this automatically (server.go:2678), but the fall-through paths
	// bypass that loop.
	if clientClose {
		ctx.Response.Header.SetConnectionClose()
	}

	// Streamed bodies (SSE, unbuffered passthrough) manage their own
	// lifetime: an absolute deadline would cut every long-lived stream at
	// p.writeTime. Wrap so each Write re-arms the deadline (idle semantics):
	// a flowing stream lives, a stalled client still drops after one budget
	// (slowloris net preserved).
	//
	// The buffered path must see the raw conn (see unwrapConn):
	// writeResponseBuffers sends head+body via net.Buffers.WriteTo, whose
	// writev fast path asserts an unexported stdlib interface satisfied only
	// by net package types — through the Serve-side tracking wrapper the
	// write degrades to one Write syscall per buffer, so the response goes
	// out as two TCP segments (head, then body) instead of one. That both
	// negates cd13cf36's single-writev goal and makes single-Read clients
	// observe header-only responses (TestServeFastPath_H1Request flaked in
	// CI exactly this way).
	writeConn := unwrapConn(conn)
	if ctx.Response.IsBodyStream() {
		writeConn = &idleWriteConn{Conn: conn, budget: p.writeTime}
		// Flush the head as soon as it is staged instead of batching it with
		// the body in fasthttp's write bufio: a streamed response's first byte
		// is TTFB-critical (SSE events, slow-origin fills). Chunked bodies
		// already flush per chunk inside fasthttp (writeChunk); content-length
		// framed ones batch to the bufio size, so without this the client
		// would see nothing until the first body flush or stream end.
		ctx.Response.ImmediateHeaderFlush = true
	}
	if err := conn.SetWriteDeadline(p.nowFunc().Add(p.writeTime)); err != nil {
		return false, err
	}
	if err := p.writeResponseBuffers(writeConn, &ctx.Response); err != nil {
		return false, err
	}

	// Honour a handler-set Connection: close too.
	return clientClose || ctx.Response.Header.ConnectionClose(), nil
}

// writeResponseBuffers writes a buffered (non-stream) fallback response as
// head+body in a single writev (net.Buffers.WriteTo), replacing fasthttp's
// WriteTo, which copies head+body through a pooled 4 KiB bufio and issues one
// write() syscall per 4 KiB fill. It mirrors fasthttp Response.write's framing
// decisions exactly: SetContentLength is a no-op on 1xx/204/304 (mustSkipContentLength),
// and SkipBody responses (HEAD) keep the header-only WriteTo path. Streamed
// bodies (SSE, passthrough) and any chunked/trailer edge also keep WriteTo,
// so framing on the wire is byte-identical to the fasthttp path.
func (p *Parser) writeResponseBuffers(w io.Writer, resp *fasthttp.Response) error {
	if resp.IsBodyStream() || resp.SkipBody {
		_, err := resp.WriteTo(w)
		return err
	}
	body := resp.Body()
	resp.Header.SetContentLength(len(body)) // no-op for 1xx/204/304, as in Response.write
	if cl := resp.Header.ContentLength(); cl < 0 || cl != len(body) {
		// Chunked/trailer framing — keep fasthttp's chunked writer.
		_, err := resp.WriteTo(w)
		return err
	}
	bufPtr := p.headBufPool.Get().(*[]byte)
	head := resp.Header.AppendBytes((*bufPtr)[:0])
	var arr [2][]byte // stack backing: net.Buffers must not escape to the heap
	arr[0], arr[1] = head, body
	bufs := net.Buffers(arr[:])
	_, err := bufs.WriteTo(w)
	if cap(head) <= maxPooledHeadBytes {
		*bufPtr = head[:0]
		p.headBufPool.Put(bufPtr)
	}
	return err
}

// transferOwnerMissHint forwards the fast path's peer-branch hints
// (OwnerMiss, OwnerGateReject, OwnerShed) and the metadata-only Vary
// resolver (ADR-0068) to the fallback so handleCacheMiss skips duplicate
// owner lookups/peer RPCs and runs two-step variant resolution without
// repeating the identical bare ask.
func transferOwnerMissHint(ctx *fasthttp.RequestCtx, req *api.RawRequest) {
	if req.OwnerMiss {
		ctx.SetUserValue(api.OwnerMissContextKey, true)
	}
	if req.OwnerGateReject {
		ctx.SetUserValue(api.OwnerGateRejectContextKey, true)
	}
	if req.OwnerShed {
		ctx.SetUserValue(api.OwnerShedContextKey, true)
	}
	if req.OwnerResolver != nil {
		ctx.SetUserValue(api.OwnerResolverContextKey, req.OwnerResolver)
	}
	if req.Source != "" {
		ctx.SetUserValue(header.XBouineSource, req.Source)
	}
}

// rebuildRequestHead rebuilds the wire bytes of the parsed head so fasthttp
// can re-read it. Bytes go into a fresh buffer (miss path only) because
// readBuf is reused by the next request once the handler returns; Host is
// re-emitted first so the fallback sees one even if the original block lacked it.
func rebuildRequestHead(req *api.RawRequest, excess []byte) []byte {
	head := make([]byte, 0, 256+len(req.Path)+len(req.Query)+len(req.Host))
	head = append(head, req.Method...)
	head = append(head, ' ')
	head = append(head, req.Path...)
	if req.Query != "" {
		head = append(head, '?')
		head = append(head, req.Query...)
	}
	head = append(head, ' ')
	head = append(head, req.HTTPVersion...)
	head = append(head, '\r', '\n')
	head = append(head, "Host: "...)
	head = append(head, req.Host...)
	head = append(head, '\r', '\n')
	for i := 0; i < req.NHeaders; i++ {
		if api.EqualFold(req.Headers[i].Key, header.Host) {
			// Already re-emitted above from req.Host; replaying the original would
			// duplicate it — fasthttp rejects multiple Host headers.
			continue
		}
		head = append(head, req.Headers[i].Key...)
		head = append(head, ": "...)
		head = append(head, req.Headers[i].Value...)
		head = append(head, '\r', '\n')
	}
	head = append(head, '\r', '\n')
	if len(excess) > 0 {
		head = append(head, excess...)
	}
	return head
}

// handleFallThroughRaw serves a request whose headers exceeded the 16 KiB
// read buffer: buffered holds the bytes already consumed, the rest is still
// on the wire; the fallback parses the complete request with proper framing.
// The connection always closes after the response — the fallback owns the
// read state, so pipelining across the boundary is unsafe.
//
//nolint:nilerr // malformed/unreadable oversize requests close the connection; nothing to propagate
func (p *Parser) handleFallThroughRaw(conn net.Conn, buffered []byte) {
	// Reset deadlines so the fallback handler manages its own timeouts.
	_ = conn.SetReadDeadline(time.Time{})
	_ = conn.SetWriteDeadline(time.Time{})

	var ctx fasthttp.RequestCtx
	// Raw conn for the same reason as handleFallThrough: IsTLS() must
	// survive the wrapper (see unwrapConn).
	ctx.Init2(unwrapConn(conn), nil, false)

	rc := &prefixConn{Conn: conn, prefix: buffered}
	// The buffered bytes alone can approach 16 KiB, so the reader must hold
	// them plus the wire remainder or fasthttp fails with "small read
	// buffer". Pooled — see oversizeReaderPool.
	br := acquireReader(&p.oversizeReaderPool, rc)
	defer releaseReader(&p.oversizeReaderPool, br)
	if err := ctx.Request.Header.Read(br); err != nil {
		_ = writeBadRequest(conn)
		return
	}
	if err := p.readFallThroughBody(conn, &ctx.Request, br); err != nil {
		if errors.Is(err, fasthttp.ErrBodyTooLarge) {
			_ = writeContentTooLarge(conn)
		} else {
			_ = writeBadRequest(conn)
		}
		return
	}

	p.fallback(&ctx)
	// clientClose=true: the fallback owned the read state afterwards, so
	// this connection always closes.
	_, _ = p.writeFallThroughResponse(conn, &ctx, true)
}

// readFallThroughBody reads a request body on a fall-through path; a request
// waiting for 100 Continue is answered while nothing is sent yet (413 when
// the declared length is over the cap). Bounded by maxBodySize and readTimeout.
func (p *Parser) readFallThroughBody(conn net.Conn, req *fasthttp.Request, br *bufio.Reader) error {
	if req.MayContinue() {
		if p.bodyExceedsLimit(req.Header.ContentLength()) {
			return fasthttp.ErrBodyTooLarge
		}
		if _, err := conn.Write([]byte("HTTP/1.1 100 Continue\r\n\r\n")); err != nil {
			return err
		}
	}
	if requestHasBody(&req.Header) {
		p.armBodyRead(conn)
	}
	return req.ContinueReadBody(br, p.maxBodySize, true)
}

// armBodyRead sets the read deadline for one request body; zero leaves the
// read unbounded.
func (p *Parser) armBodyRead(conn net.Conn) {
	var deadline time.Time
	if p.readTimeout > 0 {
		deadline = p.nowFunc().Add(p.readTimeout)
	}
	_ = conn.SetReadDeadline(deadline)
}

// requestHasBody reports whether a parsed request head declares a body.
func requestHasBody(hdr *fasthttp.RequestHeader) bool {
	length := hdr.ContentLength()
	return length > 0 || length == -1
}

// bodyExceedsLimit reports whether a declared Content-Length is over the
// body cap; an unknown length (-1) is left to the read itself to enforce.
func (p *Parser) bodyExceedsLimit(contentLength int) bool {
	return p.maxBodySize > 0 && contentLength > p.maxBodySize
}

// idleWriteConn re-arms the write deadline before every Write, turning an
// absolute budget into an idle one: absolute deadlines cut long-lived
// streams (SSE) mid-delivery, while re-arming keeps flowing streams alive
// and still drops a fully stalled client after one budget (slowloris net).
// Only the fall-through write path uses this; the hit path's writev is untouched.
type idleWriteConn struct {
	net.Conn
	budget time.Duration
}

func (c *idleWriteConn) Write(p []byte) (int, error) {
	// SetWriteDeadline resolves to the embedded conn (not overridden);
	// c.Conn.Write is deliberate — this Write IS the override, so the
	// selector avoids infinite recursion.
	_ = c.SetWriteDeadline(time.Now().Add(c.budget))
	return c.Conn.Write(p)
}

// prefixConn serves Read calls from prefix before falling through to the
// wrapped conn, letting the fallback re-parse buffered bytes then read body
// bytes from the socket with correct framing.
type prefixConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixConn) Read(b []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(b, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(b)
}

// indexByte is a simple byte search.
func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}

// isConnectionClose reports a Connection: close token (RFC 9110 §7.6.1) via
// the fused-scan flag instead of a header-array scan. Hand-built requests
// that set Headers directly must derive the flag themselves.
func isConnectionClose(req *api.RawRequest) bool {
	return req.ConnectionClose
}

// splitHeaderTokens splits a comma-separated header value into trimmed
// tokens; no allocation — it returns subslices of the input.
func splitHeaderTokens(val string) []string {
	var tokens []string
	for len(val) > 0 {
		comma := indexByte(val, ',')
		var token string
		if comma < 0 {
			token = val
			val = ""
		} else {
			token = val[:comma]
			val = val[comma+1:]
		}
		// Trim OWS (optional whitespace).
		for len(token) > 0 && (token[0] == ' ' || token[0] == '\t') {
			token = token[1:]
		}
		for len(token) > 0 && (token[len(token)-1] == ' ' || token[len(token)-1] == '\t') {
			token = token[:len(token)-1]
		}
		if token != "" {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

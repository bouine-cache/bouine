package origin

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// The raw direct fetch (api.DirectFetcher, the fetch twin of the h1 fast
// path): one pooled connection, one Write of the prebuilt request, one
// response-head read, one body read — no client object, no request/response
// headers, no per-fetch re-serialization. Target selection, per-target
// metrics, and passive health mirror doSingleFetch exactly.

// directHeadMaxBytes caps the origin response head a direct fetch reads; a
// larger head is a shape decline (the ordinary client serves those origins).
const directHeadMaxBytes = 32 << 10

// directMaxIdle bounds the per-target idle list; a stale connection (the
// origin closed it while idle) is handled by the single retry, like the
// ordinary client's broken-connection retry.
const directMaxIdle = 128

// directMaxInterimHeads bounds the 1xx heads skipped while reading the final
// response; beyond it the fetch declines by the interim's status.
const directMaxInterimHeads = 8

// directMaxPooledBytes bounds scratch buffers returned to the pool.
const directMaxPooledBytes = 64 << 10

// directIdleConns holds idle direct-fetch connections (LIFO reuse).
type directIdleConns struct {
	idle []net.Conn
	mu   sync.Mutex
}

// directBufPool recycles the per-fetch scratch buffers (request bytes and
// head-read accumulation).
var directBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, 4096)
		return &buf
	},
}

var (
	crlf     = []byte("\r\n")
	crlfcrlf = []byte("\r\n\r\n")
	// The fasthttp str* constants are unexported; local equivalents keep the
	// scan allocation-free.
	strContentLength    = []byte("Content-Length")
	strTransferEncoding = []byte("Transfer-Encoding")
	strContentType      = []byte("Content-Type")
	strConnection       = []byte("Connection")
	strCloseToken       = []byte("close")
	httpPrefix1x        = []byte("HTTP/1.")
)

// errDirectMalformed marks an unparseable origin response head.
var errDirectMalformed = errors.New("direct fetch: malformed origin response")

// DoDirectFetch performs the raw direct fetch: pick a target, fetch on a
// pooled raw connection, record metrics and passive health exactly like the
// ordinary client. Hedge-configured pools decline via
// api.ErrDirectFetchUnsupported; unservable response shapes via
// api.ErrDirectFetchShape (the fetch itself is still recorded by its status).
func (c *PoolFastClient) DoDirectFetch(fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	if c.hedgeTimeout > 0 {
		return nil, api.ErrDirectFetchUnsupported
	}
	t := c.pool.pick()
	if t == nil {
		return nil, errors.New("no healthy upstream")
	}
	// The raw fetch speaks plaintext HTTP/1.1 only: a TLS upstream would
	// receive cleartext request bytes on its secure port. Decline; the
	// ordinary client owns the TLS handshake.
	if t.url != nil && t.url.Scheme != "" && t.url.Scheme != "http" {
		return nil, api.ErrDirectFetchUnsupported
	}
	activeGauge := t.activeGaugeCached(c.pool.Name)
	activeGauge.Inc()
	defer activeGauge.Dec()
	originStart := time.Now()

	res, err := t.directFetch(c.pool, fr)
	if res != nil {
		res.Delay = time.Since(originStart)
	}
	if err != nil && !errors.Is(err, api.ErrDirectFetchShape) {
		reason := classifyConnError(err)
		if t.metrics != nil {
			t.metrics.incConnectionError(c.pool.Name, t.addr, reason)
			t.metrics.observeRequestDuration(c.pool.Name, t.addr, reason, time.Since(originStart).Seconds())
		}
		if threshold := c.pool.consecutive5xx.Load(); threshold > 0 {
			t.recordPassiveError(int(threshold), c.pool.logger, c.pool.Name, "connection error", reason)
		}
		return nil, err
	}
	// Shape declines still reached the origin: record the completed fetch by
	// its status (a malformed head has none) so metrics and passive health see
	// the same fetch the ordinary path — which the caller re-fetches through —
	// would have produced.
	if res != nil && res.Status > 0 {
		statusStr := strconv.Itoa(res.Status)
		t.observer(c.pool.Name, statusStr).Observe(time.Since(originStart).Seconds())
		if threshold := c.pool.consecutive5xx.Load(); threshold > 0 {
			if res.Status >= 500 {
				t.recordPassive5xx(int(threshold), c.pool.logger, c.pool.Name, statusStr)
			} else {
				t.notePassiveSuccess()
			}
		}
	} else if err != nil {
		if t.metrics != nil {
			t.metrics.incConnectionError(c.pool.Name, t.addr, "error")
		}
	}
	return res, err
}

// directFetch runs the raw fetch against t.addr with one retry when a reused
// idle connection dies before yielding any response byte (a stale-connection
// death — EOF or reset — never a deadline: an expired fetch is not retryable).
func (t *Target) directFetch(p *Pool, fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	res, readAny, err := t.directFetchOnce(p, fr, true)
	if err == nil || readAny || !retryableStaleConn(err) {
		return res, err
	}
	res, _, err = t.directFetchOnce(p, fr, false)
	return res, err
}

// retryableStaleConn reports whether a zero-byte error is a dead reused
// connection (safe to refetch an idempotent request on a fresh one) rather
// than an expired deadline or a genuine dial failure.
func retryableStaleConn(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return false
	}
	if errors.Is(err, io.EOF) {
		return true
	}
	return classifyConnError(err) == "reset"
}

// directFetchOnce performs one attempt; readAny reports whether any response
// byte arrived (gates the single retry). Every failure path closes the
// connection (a dead or unsynchronized connection must never return to the
// idle list); only a fully consumed, origin-kept response parks it.
func (t *Target) directFetchOnce(p *Pool, fr api.DirectFetchRequest, allowIdle bool) (*api.DirectFetchResult, bool, error) {
	conn, dialErr := t.acquireDirectConn(allowIdle, fr.Deadline)
	if conn == nil {
		return nil, false, fmt.Errorf("dial %s: %w", t.addr, dialErr)
	}
	if err := t.writeDirectRequest(conn, p, fr); err != nil {
		t.finishDirectConn(conn, true)
		return nil, false, err
	}

	hr, err := readDirectHead(conn)
	if err != nil {
		t.finishDirectConn(conn, true)
		if hr.status > 0 {
			return &api.DirectFetchResult{Status: hr.status}, true, err
		}
		return nil, hr.readAny, err
	}
	// A bare status line (a head with zero header lines) inverts the slice
	// bounds; an empty lines slice covers it.
	headEnd := hr.headEnd - len(crlfcrlf)
	var lines []byte
	if headEnd > hr.lineEnd {
		lines = hr.buf[hr.lineEnd:headEnd]
	}

	cl, te, eventStream, originClose, clDup := scanDirectHead(lines)
	if clDup {
		// A duplicate Content-Length is ambiguous framing (RFC 9110 §6.6.2) —
		// the ordinary client refuses it too.
		directBufPool.Put(hr.bufPtr)
		t.finishDirectConn(conn, true)
		return &api.DirectFetchResult{Status: hr.status}, true, errDirectMalformed
	}
	// 1xx/204/304 are structurally bodyless (RFC 9110 §15.3.5, §15.4.5):
	// no body read and no length requirement, whatever a stray
	// Content-Length claims — the ordinary client treats them the same.
	bodyless := hr.status < 200 || hr.status == 204 || hr.status == 304
	if te || eventStream || (!bodyless && (cl < 0 || cl > fr.MaxBody)) {
		directBufPool.Put(hr.bufPtr)
		t.finishDirectConn(conn, true)
		return &api.DirectFetchResult{Status: hr.status}, true, api.ErrDirectFetchShape
	}
	if bodyless {
		cl = 0
	}

	body, bodyErr := readDirectBody(conn, hr.buf[hr.headEnd:], cl)
	if bodyErr != nil {
		directBufPool.Put(hr.bufPtr)
		t.finishDirectConn(conn, true)
		return nil, true, bodyErr
	}
	head := make([]byte, len(lines))
	copy(head, lines)
	dirty := originClose || len(hr.buf) > hr.headEnd+cl
	directBufPool.Put(hr.bufPtr)
	t.finishDirectConn(conn, dirty)
	return &api.DirectFetchResult{
		Status:    hr.status,
		Head:      head,
		Body:      body,
		CloseConn: originClose,
	}, true, nil
}

// writeDirectRequest serializes and writes the origin request; the scratch
// buffer is returned to the pool before the response read.
func (t *Target) writeDirectRequest(conn net.Conn, p *Pool, fr api.DirectFetchRequest) error {
	reqPtr := directBufPool.Get().(*[]byte)
	req := t.appendDirectRequest((*reqPtr)[:0], p, fr)
	if !fr.Deadline.IsZero() {
		if err := conn.SetDeadline(fr.Deadline); err != nil {
			directBufPool.Put(reqPtr)
			return err
		}
	}
	_, writeErr := conn.Write(req)
	if cap(req) <= directMaxPooledBytes {
		directBufPool.Put(reqPtr)
	}
	return writeErr
}

// readDirectBody copies the declared body out of the leftover head bytes and
// the connection; a body that stops short of the declared length is a fetch
// error — serving it would frame a truncated message as complete.
func readDirectBody(conn net.Conn, leftover []byte, cl int) ([]byte, error) {
	body := make([]byte, cl)
	n := copy(body, leftover)
	if n >= cl {
		return body, nil
	}
	m, err := io.ReadFull(conn, body[n:])
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return body[:n+m], io.ErrUnexpectedEOF
	}
	return body[:n+m], err
}

// directHeadRead is one origin response head. On a non-nil error the pooled
// buffer has already been returned (bufPtr nil); on success the caller owns
// bufPtr and must return it after its last use of buf.
type directHeadRead struct {
	bufPtr  *[]byte
	buf     []byte
	headEnd int
	status  int
	lineEnd int
	readAny bool
}

// readDirectHead reads the final response head, skipping interim 1xx heads
// (the final follows on the same connection — the ordinary client skips them
// too); 101 and more than directMaxInterimHeads interims decline by status
// with the buffer already returned.
func readDirectHead(conn net.Conn) (*directHeadRead, error) {
	hr := &directHeadRead{}
	bufPtr := directBufPool.Get().(*[]byte)
	buf := (*bufPtr)[:0]
	scanFrom := 0
	interims := 0
	for {
		// The buffered bytes are scanned before every read: an interim and
		// the final head usually arrive together.
		term := bytes.Index(buf[scanFrom:], crlfcrlf)
		if term < 0 {
			var scratch [2048]byte
			n, err := conn.Read(scratch[:])
			buf = append(buf, scratch[:n]...)
			if term = bytes.Index(buf[scanFrom:], crlfcrlf); term < 0 {
				if len(buf)-scanFrom > directHeadMaxBytes {
					directBufPool.Put(bufPtr)
					hr.readAny = true
					if status, _, ok := parseDirectStatus(buf[scanFrom:]); ok {
						hr.status = status
						return hr, api.ErrDirectFetchShape
					}
					return hr, errDirectMalformed
				}
				if err != nil {
					directBufPool.Put(bufPtr)
					hr.readAny = len(buf) > 0
					return hr, err
				}
				continue
			}
		}
		headEnd := scanFrom + term
		status, lineEnd, ok := parseDirectStatus(buf[scanFrom:])
		if !ok {
			directBufPool.Put(bufPtr)
			hr.bufPtr = nil
			hr.buf = nil
			return hr, errDirectMalformed
		}
		if status >= 100 && status < 200 {
			// 101 switches protocols — the bytes that follow are not a
			// response head — and a flood of interims is an origin fault.
			interims++
			if status == 101 || interims > directMaxInterimHeads {
				directBufPool.Put(bufPtr)
				hr.readAny = true
				hr.status = status
				return hr, api.ErrDirectFetchShape
			}
			scanFrom = headEnd + len(crlfcrlf)
			continue
		}
		hr.bufPtr = bufPtr
		hr.buf = buf
		hr.headEnd = headEnd + len(crlfcrlf)
		hr.readAny = true
		hr.status = status
		hr.lineEnd = scanFrom + lineEnd
		return hr, nil
	}
}

// finishDirectConn clears the connection deadline (an idle connection with a
// stale deadline would break its next user) and closes or returns it.
func (t *Target) finishDirectConn(conn net.Conn, dirty bool) {
	_ = conn.SetDeadline(time.Time{})
	if dirty {
		_ = conn.Close()
		return
	}
	t.directIdle.mu.Lock()
	if len(t.directIdle.idle) >= directMaxIdle {
		t.directIdle.mu.Unlock()
		_ = conn.Close()
		return
	}
	t.directIdle.idle = append(t.directIdle.idle, conn)
	t.directIdle.mu.Unlock()
}

// appendDirectRequest serializes the whole origin request into buf: request
// line, Host line (preserve-host keeps the client's own), the caller's head
// lines, and the final CRLF.
func (t *Target) appendDirectRequest(buf []byte, p *Pool, fr api.DirectFetchRequest) []byte {
	buf = append(buf, fr.Method...)
	buf = append(buf, ' ')
	buf = append(buf, fr.Path...)
	if fr.Query != "" {
		buf = append(buf, '?')
		buf = append(buf, fr.Query...)
	}
	buf = append(buf, " HTTP/1.1\r\n"...)
	host := t.addr
	if p.preserveHost && fr.Host != "" {
		host = fr.Host
	}
	buf = append(buf, "Host: "...)
	buf = append(buf, host...)
	buf = append(buf, crlf...)
	buf = append(buf, fr.Head...)
	buf = append(buf, crlf...)
	return buf
}

// acquireDirectConn returns an idle connection or a fresh dial bounded by the
// deadline; a failed dial reports its error.
func (t *Target) acquireDirectConn(allowIdle bool, deadline time.Time) (net.Conn, error) {
	if allowIdle {
		t.directIdle.mu.Lock()
		if n := len(t.directIdle.idle); n > 0 {
			conn := t.directIdle.idle[n-1]
			t.directIdle.idle[n-1] = nil
			t.directIdle.idle = t.directIdle.idle[:n-1]
			t.directIdle.mu.Unlock()
			return conn, nil
		}
		t.directIdle.mu.Unlock()
	}
	d := net.Dialer{}
	if !deadline.IsZero() {
		d.Timeout = time.Until(deadline)
	}
	conn, err := d.Dial("tcp", t.addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return conn, nil
}

// parseDirectStatus parses "HTTP/1.x NNN ..." and returns the status plus the
// offset of the first header byte.
func parseDirectStatus(buf []byte) (int, int, bool) {
	if len(buf) < 14 || !bytes.HasPrefix(buf, httpPrefix1x) {
		return 0, 0, false
	}
	sp := bytes.IndexByte(buf, ' ')
	if sp < 8 || sp+4 > len(buf) {
		return 0, 0, false
	}
	status, err := strconv.Atoi(string(buf[sp+1 : sp+4]))
	if err != nil || status < 100 || status > 599 {
		return 0, 0, false
	}
	lineEnd := bytes.Index(buf, crlf)
	if lineEnd < 0 {
		return 0, 0, false
	}
	return status, lineEnd + 2, true
}

// scanDirectHead extracts the direct path's framing facts from the raw header
// lines: the declared Content-Length (-1 when absent or invalid), transfer-
// encoding presence, event-stream content type, the origin's connection-close
// token, and a duplicate Content-Length (ambiguous framing, RFC 9110 §6.6.2).
func scanDirectHead(lines []byte) (cl int, te, eventStream, closeConn, clDup bool) {
	cl = -1
	for len(lines) > 0 {
		lineEnd := bytes.Index(lines, crlf)
		var line []byte
		if lineEnd < 0 {
			line, lines = lines, nil
		} else {
			line, lines = lines[:lineEnd], lines[lineEnd+2:]
		}
		colon := bytes.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		valStart := colon + 1
		for valStart < len(line) && (line[valStart] == ' ' || line[valStart] == '\t') {
			valStart++
		}
		key, val := line[:colon], line[valStart:]
		switch {
		case asciiEqualFold(key, strContentLength):
			if cl >= 0 {
				clDup = true
			}
			if n, err := strconv.Atoi(string(val)); err == nil {
				cl = n
			}
		case asciiEqualFold(key, strTransferEncoding):
			te = true
		case asciiEqualFold(key, strContentType):
			eventStream = eventStream || header.IsEventStreamContentType(val)
		case asciiEqualFold(key, strConnection):
			closeConn = closeConn || hasCloseToken(val)
		}
	}
	return cl, te, eventStream, closeConn, clDup
}

// hasCloseToken reports whether a Connection header value carries "close".
func hasCloseToken(val []byte) bool {
	for len(val) > 0 {
		comma := bytes.IndexByte(val, ',')
		var tok []byte
		if comma < 0 {
			tok, val = val, nil
		} else {
			tok, val = val[:comma], val[comma+1:]
		}
		tok = bytes.Trim(tok, " \t")
		if len(tok) == 5 && asciiEqualFold(tok, strCloseToken) {
			return true
		}
	}
	return false
}

// asciiEqualFold compares two ASCII byte slices case-insensitively.
func asciiEqualFold(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		ca, cb := a[i], b[i]
		if 'A' <= ca && ca <= 'Z' {
			ca += 32
		}
		if 'A' <= cb && cb <= 'Z' {
			cb += 32
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// Compile-time interface check.
var _ api.DirectFetcher = (*PoolFastClient)(nil)

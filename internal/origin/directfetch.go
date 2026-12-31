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

// directConn wraps a pooled origin connection with the last deadline armed
// on it: a fetch whose deadline equals the armed one skips the SetDeadline
// setsockopt entirely. Any other deadline — earlier or later — must re-arm:
// skipping an earlier deadline would leave the fetch unbounded past its own
// timeout, and skipping a later one would cut it off early.
type directConn struct {
	net.Conn
	armed time.Time
}

// directIdleConns holds idle direct-fetch connections (LIFO reuse).
type directIdleConns struct {
	idle []*directConn
	mu   sync.Mutex
}

// directBufInitialCap pre-sizes the pooled scratch buffers: a typical
// origin head (~1-2 KiB with cookies) plus the body bytes that ride along
// in the first segment must fit without an append growth pass, which under
// load was the single largest allocation source on the direct-fetch path
// (~25% of all allocated bytes in the v0.9.0 CF-workload CPU/alloc profile).
const directBufInitialCap = 8 << 10

// directBufPool recycles the per-fetch scratch buffers (request bytes and
// head-read accumulation).
var directBufPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, directBufInitialCap)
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
	if err != nil && !errors.Is(err, api.ErrDirectFetchShape) && !errors.Is(err, api.ErrDirectFetchExotic) {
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
// An Own fetch retries only an idempotent method (GET, HEAD, PUT, QUERY — the
// ordinary client's retry set): re-sending a POST or DELETE that the origin
// may have already acted on would repeat the side effect.
func (t *Target) directFetch(p *Pool, fr api.DirectFetchRequest) (*api.DirectFetchResult, error) {
	res, readAny, err := t.directFetchOnce(p, fr, true)
	if err == nil || readAny || !retryableStaleConn(err) || (fr.Own && !directIdempotent(fr.Method)) {
		return res, err
	}
	res, _, err = t.directFetchOnce(p, fr, false)
	return res, err
}

// directIdempotent mirrors the ordinary client's retry set: the methods it
// re-sends on a stale connection.
func directIdempotent(method string) bool {
	switch method {
	case "GET", "HEAD", "PUT", "QUERY":
		return true
	}
	return false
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

	hr, err := readDirectHead(conn, fr.Own)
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
	// Content-Length claims — the ordinary client treats them the same. A
	// HEAD response is bodyless by method: the Content-Length line may
	// describe the GET representation, but the origin sends no body for
	// the HEAD (RFC 9110 §9.3.2).
	bodyless := hr.status < 200 || hr.status == 204 || hr.status == 304 || fr.Method == "HEAD"
	if bodyless {
		cl = 0
	}
	if fr.Own && te && !bodyless {
		// The caller cannot re-issue the request: own the response. Chunked
		// framing is decoded, bounded by MaxBody; a parse anomaly or an
		// over-cap body errors with the connection closed — the caller's
		// error surface matches the ordinary client's.
		body, chunkErr := readDirectChunked(conn, hr.buf[hr.headEnd:], fr.MaxBody)
		if chunkErr != nil {
			directBufPool.Put(hr.bufPtr)
			t.finishDirectConn(conn, true)
			return &api.DirectFetchResult{Status: hr.status}, true, chunkErr
		}
		head := make([]byte, len(lines))
		copy(head, lines)
		directBufPool.Put(hr.bufPtr)
		t.finishDirectConn(conn, true)
		return &api.DirectFetchResult{
			Status: hr.status,
			Head:   head,
			Body:   body,
			// Own-mode connections never return to the idle list: a
			// keep-alive desync past a decoded chunked body would poison the
			// next fetch silently.
			CloseConn: true,
		}, true, nil
	}
	if te || (!fr.Own && eventStream) || (!bodyless && (cl < 0 || cl > fr.MaxBody)) {
		if !fr.Own || cl >= 0 {
			// Non-Own: a shape decline, the caller re-fetches. Own with a
			// declared over-cap length: the ordinary client's
			// max-response error surface.
			directBufPool.Put(hr.bufPtr)
			t.finishDirectConn(conn, true)
			return &api.DirectFetchResult{Status: hr.status}, true, api.ErrDirectFetchShape
		}
		// Own mode with a lengthless body: close-framed — read to EOF,
		// bounded by MaxBody.
		body, eofErr := readDirectToEOF(conn, hr.buf[hr.headEnd:], fr.MaxBody)
		if eofErr != nil {
			directBufPool.Put(hr.bufPtr)
			t.finishDirectConn(conn, true)
			return &api.DirectFetchResult{Status: hr.status}, true, eofErr
		}
		head := make([]byte, len(lines))
		copy(head, lines)
		directBufPool.Put(hr.bufPtr)
		t.finishDirectConn(conn, true)
		return &api.DirectFetchResult{
			Status:    hr.status,
			Head:      head,
			Body:      body,
			CloseConn: true,
		}, true, nil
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
// buffer is returned to the pool before the response read. A request body
// (Own fetches) is appended into the same buffer — one Write carries the
// whole request.
func (t *Target) writeDirectRequest(conn *directConn, p *Pool, fr api.DirectFetchRequest) error {
	reqPtr := directBufPool.Get().(*[]byte)
	req := t.appendDirectRequest((*reqPtr)[:0], p, fr)
	if err := armDirectDeadline(conn, fr.Deadline); err != nil {
		directBufPool.Put(reqPtr)
		return err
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

// errDirectTrailerOversize bounds a chunked response's trailer section: a
// origin that never ends it would otherwise read forever.
var errDirectTrailerOversize = errors.New("direct fetch: chunked trailer section over size")

// directChunkScratch is the per-read scratch for the tolerant readers.
var directChunkScratch = sync.Pool{
	New: func() any {
		b := make([]byte, 4096)
		return &b
	},
}

// readDirectChunked decodes one chunked body (RFC 9112 §7.1) starting at the
// bytes already read past the head. It is strict: any framing anomaly is an
// error (the connection is closed by the caller — a desynced connection must
// never return to the idle list), an over-cap body is api.ErrDirectFetchShape
// (the caller's max-response surface), and a truncated body is an EOF error
// like readDirectBody's. Trailer fields are read and discarded, bounded.
func readDirectChunked(conn net.Conn, leftover []byte, max int) ([]byte, error) {
	scratchPtr := directChunkScratch.Get().(*[]byte)
	scratch := *scratchPtr
	defer directChunkScratch.Put(scratchPtr)

	body := make([]byte, 0, 4096)
	buf := leftover
	fill := func() error {
		n, err := conn.Read(scratch)
		buf = append(buf, scratch[:n]...)
		return err
	}
	line := func() ([]byte, error) {
		for {
			if i := bytes.Index(buf, crlf); i >= 0 {
				out := buf[:i]
				buf = buf[i+2:]
				return out, nil
			}
			// A chunk-size or trailer line never legitimately spans
			// the head cap: an origin that never ends its line would
			// otherwise grow the buffer without bound.
			if len(buf) > directHeadMaxBytes {
				return nil, errDirectMalformed
			}
			if err := fill(); err != nil {
				return nil, unexpectedAtEOF(err)
			}
		}
	}
	want := func(n int) ([]byte, error) {
		for len(buf) < n {
			if err := fill(); err != nil {
				return nil, unexpectedAtEOF(err)
			}
		}
		out := buf[:n]
		buf = buf[n:]
		return out, nil
	}
	for {
		sizeLine, err := line()
		if err != nil {
			return nil, err
		}
		size, ok := parseChunkSize(sizeLine)
		if !ok {
			return nil, errDirectMalformed
		}
		if size == 0 {
			return body, readDirectTrailers(line)
		}
		if len(body)+size > max {
			return nil, api.ErrDirectFetchShape
		}
		chunk, err := want(size + 2) // data + trailing CRLF
		if err != nil {
			return nil, err
		}
		if !bytes.HasSuffix(chunk, crlf) {
			return nil, errDirectMalformed
		}
		body = append(body, chunk[:size]...)
	}
}

// unexpectedAtEOF turns a mid-body EOF into the truncation error the ordinary
// client reports; every other error crosses unchanged.
func unexpectedAtEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// readDirectTrailers consumes the trailer section after the terminal zero
// chunk: header lines until an empty line (RFC 9112 §7.1.3), discarded like
// the ordinary client discards them, bounded by directHeadMaxBytes.
func readDirectTrailers(line func() ([]byte, error)) error {
	trailer := 0
	for {
		tl, err := line()
		if err != nil {
			return err
		}
		if len(tl) == 0 {
			return nil
		}
		trailer += len(tl)
		if trailer > directHeadMaxBytes {
			return errDirectTrailerOversize
		}
	}
}

// parseChunkSize parses a chunk-size line: one or more hex digits, an
// optional ";ext" suffix ignored per RFC 9112 §7.1.1, no leading/trailing
// junk.
func parseChunkSize(line []byte) (int, bool) {
	if i := bytes.IndexByte(line, ';'); i >= 0 {
		line = line[:i]
	}
	line = bytes.TrimRight(line, " \t")
	if len(line) == 0 || len(line) > 8 {
		return 0, false
	}
	n := 0
	for _, c := range line {
		var d int
		switch {
		case '0' <= c && c <= '9':
			d = int(c - '0')
		case 'a' <= c && c <= 'f':
			d = int(c-'a') + 10
		case 'A' <= c && c <= 'F':
			d = int(c-'A') + 10
		default:
			return 0, false
		}
		n = n<<4 | d
		if n > 1<<30 {
			return 0, false // absurd size: treat as malformed, not an overflow
		}
	}
	return n, true
}

// readDirectToEOF reads a close-framed body (no Content-Length, no chunked
// framing — the origin closes to delimit) starting at the bytes already read
// past the head. Over-cap is api.ErrDirectFetchShape (the caller's
// max-response surface); the connection is closed by the caller either way.
func readDirectToEOF(conn net.Conn, leftover []byte, max int) ([]byte, error) {
	body := append(make([]byte, 0, 4096), leftover...)
	scratchPtr := directChunkScratch.Get().(*[]byte)
	scratch := *scratchPtr
	defer directChunkScratch.Put(scratchPtr)
	for {
		n, err := conn.Read(scratch)
		body = append(body, scratch[:n]...)
		if len(body) > max {
			return nil, api.ErrDirectFetchShape
		}
		if err == io.EOF {
			return body, nil
		}
		if err != nil {
			return nil, err
		}
	}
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
// readDirectHead reads the response head, skipping interim 1xx heads. The
// status bound is the caller's: an Own fetch (the caller cannot re-issue the
// request) parses exotic statuses (600-999) and serves them — a POST the
// origin already acted on must see its own answer; a non-Own fetch declines
// them by shape so the ordinary client serves the status line verbatim.
func readDirectHead(conn net.Conn, own bool) (*directHeadRead, error) {
	hr := &directHeadRead{}
	bufPtr := directBufPool.Get().(*[]byte)
	buf := (*bufPtr)[:0]
	scanFrom := 0
	interims := 0
	maxStatus := 599
	if own {
		maxStatus = 999
	}
	for {
		// The buffered bytes are scanned before every read: an interim and
		// the final head usually arrive together.
		term := bytes.Index(buf[scanFrom:], crlfcrlf)
		if term < 0 || term > directHeadMaxBytes {
			// A head whose terminator sits beyond directHeadMaxBytes is over
			// cap even when the read delivered it in one go — check the term
			// offset, not just the buffered length, so a large single read
			// cannot slip a >32 KiB head past the cap.
			if term >= 0 || len(buf)-scanFrom > directHeadMaxBytes {
				directBufPool.Put(bufPtr)
				hr.readAny = true
				status, err := headOverCap(buf[scanFrom:], maxStatus, own)
				hr.status = status
				return hr, err
			}
			// Read straight into the pooled buffer's spare capacity: one
			// read can deliver the whole head (the old 2 KiB stack scratch
			// copied every byte again via append). Grow only when full.
			if len(buf) == cap(buf) {
				buf = append(buf, 0)[:len(buf)]
			}
			n, err := conn.Read(buf[len(buf):cap(buf)])
			buf = buf[:len(buf)+n]
			if err != nil && !bytes.Contains(buf[scanFrom:], crlfcrlf) {
				directBufPool.Put(bufPtr)
				hr.readAny = len(buf) > 0
				return hr, err
			}
			// Re-scan at the loop top: it applies the over-cap check to the
			// terminator offset too, which a single large read could skip.
			continue
		}
		headEnd := scanFrom + term
		status, lineEnd, ok := parseDirectStatusRanged(buf[scanFrom:], maxStatus)
		if !ok {
			return settleUnparseableHead(buf[scanFrom:], bufPtr, own)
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

// finishDirectConn closes or returns the connection to the idle list. The
// deadline is NOT cleared on return: the next checkout re-evaluates it via
// armDirectDeadline, which sets a fresh deadline before any I/O whenever the
// next fetch needs one — so an idle connection with a stale deadline can
// never break its next user, and the per-fetch clear setsockopt is gone.
func (t *Target) finishDirectConn(conn *directConn, dirty bool) {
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

// armDirectDeadline arms the fetch deadline exactly: the kernel deadline
// must equal the fetch's deadline, so the setsockopt is skipped only when the
// conn is already armed to that same deadline. An earlier deadline re-arms
// (shortens — skipping it would let the fetch run past its own timeout); a
// later deadline re-arms (extends — skipping it would time the fetch out
// early). A zero deadline clears an armed one.
func armDirectDeadline(conn *directConn, deadline time.Time) error {
	if deadline.IsZero() {
		if conn.armed.IsZero() {
			return nil
		}
		conn.armed = time.Time{}
		return conn.SetDeadline(time.Time{})
	}
	if conn.armed.Equal(deadline) {
		return nil
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return err
	}
	conn.armed = deadline
	return nil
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
	buf = append(buf, fr.Body...)
	return buf
}

// acquireDirectConn returns an idle connection or a fresh dial bounded by the
// deadline; a failed dial reports its error.
func (t *Target) acquireDirectConn(allowIdle bool, deadline time.Time) (*directConn, error) {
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
	return &directConn{Conn: conn}, nil
}

// parseDirectStatus parses "HTTP/1.x NNN ..." and returns the status plus the
// offset of the first header byte.
func parseDirectStatus(buf []byte) (int, int, bool) {
	return parseDirectStatusRanged(buf, 599)
}

// settleUnparseableHead settles a final status line the bounded parse
// rejected: a well-formed out-of-range line (600-999, non-Own) declines by
// the exotic sentinel so the ordinary client serves it verbatim; anything
// else is malformed.
func settleUnparseableHead(buf []byte, bufPtr *[]byte, own bool) (*directHeadRead, error) {
	if exotic, decline := exoticStatusDecline(buf, own); decline {
		directBufPool.Put(bufPtr)
		return &directHeadRead{readAny: true, status: exotic}, api.ErrDirectFetchExotic
	}
	directBufPool.Put(bufPtr)
	return &directHeadRead{}, errDirectMalformed
}

// headOverCap settles a head that blew past the size cap: the status (when
// parseable) still reports the decline by its class; anything else is
// malformed.
func headOverCap(buf []byte, maxStatus int, own bool) (int, error) {
	if status, _, ok := parseDirectStatusRanged(buf, maxStatus); ok {
		return status, api.ErrDirectFetchShape
	}
	if exotic, decline := exoticStatusDecline(buf, own); decline {
		return exotic, api.ErrDirectFetchExotic
	}
	return 0, errDirectMalformed
}

// exoticStatusDecline reports whether buf holds a well-formed status line
// outside the non-Own direct path's supported range (600-999): valid HTTP
// the ordinary client serves verbatim — the direct path declines it instead
// of erroring. Own fetches never decline: the caller cannot re-issue the
// request, and the exotic status is parsed and served directly.
func exoticStatusDecline(buf []byte, own bool) (int, bool) {
	if own {
		return 0, false
	}
	if loose := parseDirectStatusLoose(buf); loose > 0 {
		return loose, true
	}
	return 0, false
}

// parseDirectStatusLoose recognizes a well-formed status line whose code
// falls outside parseDirectStatus's supported range (an origin's 600-999):
// valid HTTP the ordinary client can serve verbatim — the direct path
// declines it instead of erroring. 0 = not a status line at all.
func parseDirectStatusLoose(buf []byte) int {
	status, _, ok := parseDirectStatusRanged(buf, 999)
	if !ok {
		return 0
	}
	return status
}

func parseDirectStatusRanged(buf []byte, max int) (int, int, bool) {
	if len(buf) < 14 || !bytes.HasPrefix(buf, httpPrefix1x) {
		return 0, 0, false
	}
	sp := bytes.IndexByte(buf, ' ')
	if sp < 8 || sp+4 > len(buf) {
		return 0, 0, false
	}
	status, err := strconv.Atoi(string(buf[sp+1 : sp+4]))
	if err != nil || status < 100 || status > max {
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

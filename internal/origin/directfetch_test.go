package origin

import (
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/pkg/api"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// rawOrigin is a scripted raw TCP origin: it reads one request head per
// connection and answers with the scripted bytes (tests control the exact
// wire shape, including malformed ones fasthttp refuses to produce).
type rawOrigin struct {
	ln      net.Listener
	conns   chan net.Conn
	respond func(req []byte) []byte
}

func newRawOrigin(t *testing.T, respond func(req []byte) []byte) *rawOrigin {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ro := &rawOrigin{ln: ln, conns: make(chan net.Conn, 16), respond: respond}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			select {
			case ro.conns <- conn: // observation tap only; never blocks serving
			default:
			}
			go func() {
				defer conn.Close()
				buf := make([]byte, 4096)
				for {
					n, err := conn.Read(buf)
					if n > 0 {
						_, _ = conn.Write(respond(buf[:n]))
					}
					if err != nil {
						return
					}
				}
			}()
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ro
}

// directReq builds a minimal request for the direct fetch.
func directReq(path string, maxBody int) api.DirectFetchRequest {
	return api.DirectFetchRequest{
		Method:  "GET",
		Path:    path,
		Host:    "client.example.com",
		Head:    []byte("User-Agent: direct-test\r\n"),
		MaxBody: maxBody,
	}
}

func directPool(t *testing.T, addr string) *PoolFastClient {
	t.Helper()
	p, err := NewPool(PoolConfig{
		Name:    "direct-test",
		Targets: []string{addr},
		Logger:  testLogger(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close(t.Context()) })
	return p.FastClient()
}

func TestDirectFetch_ServesKnownCL(t *testing.T) {
	t.Parallel()
	srv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		ctx.Response.Header.Set("X-Origin-Marker", "yes")
		_, _ = ctx.Write([]byte("origin-body"))
	})
	c := directPool(t, srv.Addr)

	res, err := c.DoDirectFetch(directReq("/p?k=v", 1024))
	require.NoError(t, err)
	assert.Equal(t, 200, res.Status)
	assert.Equal(t, "origin-body", string(res.Body))
	assert.Contains(t, string(res.Head), "X-Origin-Marker: yes")
	assert.False(t, res.CloseConn)
}

// TestDirectFetch_OriginSeesRequest pins the wire request: origin-form target,
// the client's Host only under preserve_host, and the head lines verbatim.
func TestDirectFetch_OriginSeesRequest(t *testing.T) {
	t.Parallel()
	var mu = make(chan string, 4)
	ro := newRawOrigin(t, func(req []byte) []byte {
		mu <- string(req)
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	c := directPool(t, ro.ln.Addr().String())

	_, err := c.DoDirectFetch(directReq("/p?a=1", 64))
	require.NoError(t, err)
	req := <-mu
	assert.Contains(t, req, "GET /p?a=1 HTTP/1.1\r\n")
	assert.Contains(t, req, "Host: "+ro.ln.Addr().String()+"\r\n", "non-preserve-host pools dial-target Host")
	assert.Contains(t, req, "User-Agent: direct-test\r\n")
	assert.NotContains(t, req, "client.example.com")
}

func TestDirectFetch_PreserveHostKeepsClientHost(t *testing.T) {
	t.Parallel()
	seen := make(chan string, 1)
	ro := newRawOrigin(t, func(req []byte) []byte {
		select {
		case seen <- string(req):
		default:
		}
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	p, err := NewPool(PoolConfig{
		Name:         "preserve",
		Targets:      []string{ro.ln.Addr().String()},
		Logger:       testLogger(),
		PreserveHost: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close(t.Context()) })

	_, err = p.FastClient().DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err)
	select {
	case req := <-seen:
		assert.Contains(t, req, "Host: client.example.com\r\n")
	case <-time.After(2 * time.Second):
		t.Fatal("no request seen")
	}
}

func TestDirectFetch_ConnReuse(t *testing.T) {
	t.Parallel()
	conns := make(chan net.Conn, 8)
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	c := directPool(t, ro.ln.Addr().String())

	for i := 0; i < 3; i++ {
		_, err := c.DoDirectFetch(directReq("/p", 64))
		require.NoError(t, err)
	}
	// All three fetches must have ridden one connection.
	assert.Len(t, ro.conns, 1, "idle connections must be reused")
	_ = conns
}

func TestDirectFetch_RetriesStaleIdleConn(t *testing.T) {
	t.Parallel()
	// The server closes every connection right after answering: the second
	// fetch reuses a dead idle conn and must retry on a fresh dial.
	srv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		_, _ = ctx.Write([]byte("ok"))
	})
	c := directPool(t, srv.Addr)

	_, err := c.DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond) // let the 50ms IdleTimeout close it
	res, err := c.DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err, "a stale idle connection must be retried, not failed")
	assert.Equal(t, "ok", string(res.Body))
}

func TestDirectFetch_ShapeDeclines(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		resp   string
		maxCap int
	}{
		{"chunked", "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nok\r\n0\r\n\r\n", 1024},
		{"over-cap CL", "HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n", 64},
		{"event-stream", "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 2\r\n\r\nok", 1024},
		{"oversized head", "HTTP/1.1 200 OK\r\nX-Big: " + strings.Repeat("a", 40*1024) + "\r\nContent-Length: 2\r\n\r\nok", 1024},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ro := newRawOrigin(t, func([]byte) []byte { return []byte(tc.resp) })
			c := directPool(t, ro.ln.Addr().String())
			res, err := c.DoDirectFetch(directReq("/p", tc.maxCap))
			require.ErrorIs(t, err, api.ErrDirectFetchShape)
			assert.Equal(t, 200, res.Status, "the completed fetch reports its status for metrics")
		})
	}
}

// TestDirectFetch_BareStatusLine pins the zero-header-lines head: a bare
// status line must never panic on the inverted head slice — a bodyless
// status serves, a lengthless bodied status declines by shape.
func TestDirectFetch_BareStatusLine(t *testing.T) {
	t.Parallel()
	t.Run("200 declines", func(t *testing.T) {
		t.Parallel()
		ro := newRawOrigin(t, func([]byte) []byte { return []byte("HTTP/1.1 200 OK\r\n\r\n") })
		c := directPool(t, ro.ln.Addr().String())
		res, err := c.DoDirectFetch(directReq("/bare", 1024))
		require.ErrorIs(t, err, api.ErrDirectFetchShape)
		assert.Equal(t, 200, res.Status)
	})
	t.Run("204 serves bodyless", func(t *testing.T) {
		t.Parallel()
		ro := newRawOrigin(t, func([]byte) []byte { return []byte("HTTP/1.1 204 No Content\r\n\r\n") })
		c := directPool(t, ro.ln.Addr().String())
		res, err := c.DoDirectFetch(directReq("/bare", 1024))
		require.NoError(t, err)
		assert.Equal(t, 204, res.Status)
		assert.Empty(t, res.Body)
		assert.Empty(t, res.Head)
	})
	t.Run("204 with stray Content-Length serves bodyless", func(t *testing.T) {
		t.Parallel()
		// RFC 9110 §15.3.5: a 204 never carries content, whatever a stray
		// Content-Length claims — reading it would hang the connection.
		ro := newRawOrigin(t, func([]byte) []byte {
			return []byte("HTTP/1.1 204 No Content\r\nContent-Length: 4096\r\n\r\n")
		})
		c := directPool(t, ro.ln.Addr().String())
		res, err := c.DoDirectFetch(directReq("/bare", 1024))
		require.NoError(t, err)
		assert.Equal(t, 204, res.Status)
		assert.Empty(t, res.Body)
	})
}

func TestDirectFetch_TruncatedBody(t *testing.T) {
	t.Parallel()
	// Truncation is EOF mid-body: a one-shot origin that closes after the
	// partial bytes (a keep-alive origin that stalls is a fetch-timeout case);
	// the short body must never be served as a complete response.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				buf := make([]byte, 4096)
				_, _ = conn.Read(buf)
				_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort"))
			}()
		}
	}()
	c := directPool(t, ln.Addr().String())
	res, err := c.DoDirectFetch(directReq("/p", 64))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF, "a truncated body is a fetch error, never a short serve")
	assert.Nil(t, res)
}

func TestDirectFetch_DuplicateCLMalformed(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nContent-Length: 3\r\n\r\nok")
	})
	c := directPool(t, ro.ln.Addr().String())
	_, err := c.DoDirectFetch(directReq("/p", 64))
	require.ErrorIs(t, err, errDirectMalformed)
}

func TestDirectFetch_InterimSkipped(t *testing.T) {
	t.Parallel()
	// A 102 interim precedes the final response; the fetch serves only the
	// final and leaves the connection reusable.
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 102 Processing\r\n\r\n" +
			"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello")
	})
	c := directPool(t, ro.ln.Addr().String())
	res, err := c.DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err)
	assert.Equal(t, 200, res.Status)
	assert.Equal(t, "hello", string(res.Body))
	assert.NotContains(t, string(res.Head), "102")

	// The connection stayed in frame: the next fetch reads its own response.
	res2, err := c.DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err)
	assert.Equal(t, "hello", string(res2.Body))
	assert.Len(t, ro.conns, 1, "an interim-skipped connection is reused, not dropped")
}

func TestDirectFetch_EarlyHintsHeadersDiscarded(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 103 Early Hints\r\nLink: </s.css>; rel=preload\r\n\r\n" +
			"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	c := directPool(t, ro.ln.Addr().String())
	res, err := c.DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err)
	assert.Equal(t, 200, res.Status)
	assert.NotContains(t, string(res.Head), "Link", "interim headers do not leak into the final head")
}

func TestDirectFetch_InterimFloodDeclines(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		var b strings.Builder
		for i := 0; i <= directMaxInterimHeads; i++ {
			b.WriteString("HTTP/1.1 102 Processing\r\n\r\n")
		}
		b.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
		return []byte(b.String())
	})
	c := directPool(t, ro.ln.Addr().String())
	res, err := c.DoDirectFetch(directReq("/p", 64))
	require.ErrorIs(t, err, api.ErrDirectFetchShape, "an interim flood declines to the ordinary client")
	assert.Equal(t, 102, res.Status)
}

func TestDirectFetch_101Declines(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n")
	})
	c := directPool(t, ro.ln.Addr().String())
	res, err := c.DoDirectFetch(directReq("/p", 64))
	require.ErrorIs(t, err, api.ErrDirectFetchShape, "the upgrade handshake declines to the ordinary client")
	assert.Equal(t, 101, res.Status)
}

func TestDirectFetch_OriginClose(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
	})
	c := directPool(t, ro.ln.Addr().String())
	res, err := c.DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err)
	assert.True(t, res.CloseConn)

	// The closed connection cannot be reused: the next fetch dials fresh.
	res2, err := c.DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err)
	assert.Equal(t, "ok", string(res2.Body))
	assert.Len(t, ro.conns, 2, "a close-marked connection must not be reused")
}

func TestDirectFetch_Deadline(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		time.Sleep(300 * time.Millisecond)
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	c := directPool(t, ro.ln.Addr().String())
	_, err := c.DoDirectFetch(api.DirectFetchRequest{
		Method: "GET", Path: "/p", Head: nil, MaxBody: 64,
		Deadline: time.Now().Add(50 * time.Millisecond),
	})
	require.Error(t, err)
	assert.Equal(t, "timeout", classifyConnError(err))
}

func TestDirectFetch_5xxFeedsPassiveHealth(t *testing.T) {
	t.Parallel()
	srv := fasthttptest.NewServer(t, new5xxHandler())
	p, err := NewPool(PoolConfig{
		Name:           "eject",
		Targets:        []string{srv.Addr},
		Logger:         testLogger(),
		Consecutive5xx: 2,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close(t.Context()) })
	c := p.FastClient()

	for i := 0; i < 2; i++ {
		res, err := c.DoDirectFetch(directReq("/p", 64))
		require.NoError(t, err)
		assert.Equal(t, 500, res.Status)
	}
	assert.False(t, p.HasHealthyTarget(), "two consecutive 5xx must eject")
}

func TestDirectFetch_HedgeUnsupported(t *testing.T) {
	t.Parallel()
	srv := fasthttptest.NewServer(t, newEchoHandler())
	p, err := NewPool(PoolConfig{
		Name:         "hedged",
		Targets:      []string{srv.Addr},
		Logger:       testLogger(),
		HedgeTimeout: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close(t.Context()) })

	_, err = p.FastClient().DoDirectFetch(directReq("/p", 64))
	require.ErrorIs(t, err, api.ErrDirectFetchUnsupported)
}

// TestDirectFetch_MetricsRecorded pins the metrics parity: a direct fetch
// observes the duration with its status and the active gauge returns to zero.
func TestDirectFetch_MetricsRecorded(t *testing.T) {
	t.Parallel()
	srv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		_, _ = ctx.Write([]byte("ok"))
	})
	reg := prometheus.NewRegistry()
	m := RegisterMetrics(reg)
	p, err := NewPool(PoolConfig{
		Name:    "metrics",
		Targets: []string{srv.Addr},
		Logger:  testLogger(),
		Metrics: m,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close(t.Context()) })

	_, err = p.FastClient().DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err)

	var fetchCount uint64
	var activeConns float64
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range families {
		switch fam.GetName() {
		case "bouine_origin_request_duration_seconds":
			for _, metric := range fam.GetMetric() {
				fetchCount += metric.GetHistogram().GetSampleCount()
			}
		case "bouine_origin_active_connections":
			for _, metric := range fam.GetMetric() {
				activeConns += metric.GetGauge().GetValue()
			}
		}
	}
	require.Equal(t, uint64(1), fetchCount, "the direct fetch must be observed in the duration histogram")
	require.Equal(t, float64(0), activeConns, "active-connections gauge must return to zero")
}

func TestDirectFetch_5xxEjectsWithThreshold1(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
	})
	p, err := NewPool(PoolConfig{
		Name:           "down",
		Targets:        []string{ro.ln.Addr().String()},
		Logger:         testLogger(),
		Consecutive5xx: 1,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close(t.Context()) })
	c := p.FastClient()

	res, err := c.DoDirectFetch(directReq("/p", 64))
	require.NoError(t, err)
	assert.Equal(t, 503, res.Status)
	assert.False(t, p.HasHealthyTarget(), "a single 5xx at threshold 1 must eject")
}

func TestScanDirectHead(t *testing.T) {
	t.Parallel()
	lines := []byte("Content-Length: 42\r\nContent-Type: text/plain\r\nConnection: keep-alive\r\n")
	cl, te, es, closeConn, dup := scanDirectHead(lines)
	assert.Equal(t, 42, cl)
	assert.False(t, te)
	assert.False(t, es)
	assert.False(t, closeConn)
	assert.False(t, dup)

	_, _, _, closeConn, _ = scanDirectHead([]byte("Connection: keep-alive, close\r\nX: y\r\n"))
	assert.True(t, closeConn)
}

func TestParseDirectStatus(t *testing.T) {
	t.Parallel()
	s, off, ok := parseDirectStatus([]byte("HTTP/1.1 204 No Content\r\nX: y\r\n\r\n"))
	require.True(t, ok)
	assert.Equal(t, 204, s)
	assert.Equal(t, len("HTTP/1.1 204 No Content\r\n"), off)

	_, _, ok = parseDirectStatus([]byte("HTTP/2 200 OK\r\n\r\n"))
	assert.False(t, ok)
	_, _, ok = parseDirectStatus([]byte("HTTP/1.1 99 Weird\r\n\r\n"))
	assert.False(t, ok)
}

func TestDirectFetch_ManyFetchesStable(t *testing.T) {
	t.Parallel()
	// A burst over one connection: catches release/reuse races (run with -race).
	ro := newRawOrigin(t, func(req []byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: " + strconv.Itoa(len("ok")) + "\r\n\r\nok")
	})
	c := directPool(t, ro.ln.Addr().String())
	done := make(chan error, 32)
	for i := 0; i < 32; i++ {
		go func() {
			_, err := c.DoDirectFetch(directReq("/p", 64))
			done <- err
		}()
	}
	for i := 0; i < 32; i++ {
		require.NoError(t, <-done)
	}
}

var _ = io.Discard

// TestDirectFetch_TLSTargetDeclines pins the scheme gate: the raw fetch
// speaks plaintext HTTP/1.1 only, so a TLS upstream must decline to the
// ordinary client instead of sending cleartext bytes to the secure port.
func TestDirectFetch_TLSTargetDeclines(t *testing.T) {
	t.Parallel()
	p, err := NewPool(PoolConfig{
		Name:    "tls-test",
		Targets: []string{"https://127.0.0.1:9443"},
		Logger:  testLogger(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close(t.Context()) })
	_, err = p.FastClient().DoDirectFetch(directReq("/p", 64))
	require.ErrorIs(t, err, api.ErrDirectFetchUnsupported, "a TLS target must never receive a plaintext direct fetch")
}

func TestDirectFetch_ExoticStatusDeclines(t *testing.T) {
	t.Parallel()
	// A 999 (cache-tests' "304 Not Generated" sentinel, chunked like node
	// sends it) is a well-formed head outside the direct path's range: the
	// fetch declines by shape so the ordinary client serves the origin's
	// status line verbatim — never a malformed-error 502.
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 999 304 Not Generated\r\n" +
			"Content-Type: text/plain\r\n" +
			"Transfer-Encoding: chunked\r\n" +
			"Date: Tue, 29 Dec 2026 19:00:00 GMT\r\n\r\n" +
			"24\r\n0123456789abcdef0123456789abcdef\r\n0\r\n\r\n")
	})
	c := directPool(t, ro.ln.Addr().String())
	res, err := c.DoDirectFetch(directReq("/p", 64))
	require.ErrorIs(t, err, api.ErrDirectFetchExotic)
	require.NotNil(t, res)
	assert.Equal(t, 999, res.Status, "the exotic status is still recorded for metrics")
}

func TestDirectFetch_GarbageHeadStillMalformed(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("garbage garbage\r\nX: y\r\n\r\n")
	})
	c := directPool(t, ro.ln.Addr().String())
	_, err := c.DoDirectFetch(directReq("/p", 64))
	require.ErrorIs(t, err, errDirectMalformed, "non-HTTP bytes stay malformed, not a decline")
}

// TestDirectFetch_HeadReadChunked pins readDirectHead's read-into-pooled-buf
// loop: a head delivered in many small TCP segments (and one that only
// completes after several reads) must parse identically to a single-write
// head, and the body leftover past the terminator must survive for
// readDirectBody.
func TestDirectFetch_HeadReadChunked(t *testing.T) {
	t.Parallel()
	head := "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nX-Pad: " + strings.Repeat("p", 9000) + "\r\nContent-Length: 11\r\n\r\n"
	body := "hello world"
	full := head + body

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 4096)
		_, _ = conn.Read(buf) // request head
		// dribble the response in 1 KiB chunks
		for off := 0; off < len(full); off += 1024 {
			end := off + 1024
			if end > len(full) {
				end = len(full)
			}
			if _, err := conn.Write([]byte(full[off:end])); err != nil {
				return
			}
		}
	}()

	c := directPool(t, ln.Addr().String())
	res, err := c.DoDirectFetch(directReq("/p", 1024))
	require.NoError(t, err)
	assert.Equal(t, 200, res.Status)
	assert.Equal(t, body, string(res.Body), "body bytes riding in the head read must survive")
	assert.Contains(t, string(res.Head), "X-Pad:")
}

// TestDirectFetch_OversizedHeadWithTerminator pins the cap check when the
// terminator itself arrives inside one large read: a head whose crlfcrlf
// sits beyond directHeadMaxBytes must decline even though the buffered bytes
// contain the terminator.
func TestDirectFetch_OversizedHeadWithTerminator(t *testing.T) {
	t.Parallel()
	resp := "HTTP/1.1 200 OK\r\nX-Big: " + strings.Repeat("a", 40*1024) + "\r\nContent-Length: 2\r\n\r\nok"
	ro := newRawOrigin(t, func([]byte) []byte { return []byte(resp) })
	c := directPool(t, ro.ln.Addr().String())
	res, err := c.DoDirectFetch(directReq("/p", 1024))
	require.ErrorIs(t, err, api.ErrDirectFetchShape)
	assert.Equal(t, 200, res.Status)
}

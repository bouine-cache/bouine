package origin

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fasthttp "github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/pkg/api"
)

// directReqOwn builds an Own-mode request with a body: the head carries the
// Content-Length line the fetch contract requires.
func directReqOwn(body string, maxBody int) api.DirectFetchRequest {
	return directReqOwnMethod("POST", "/p", body, maxBody)
}

func directReqOwnMethod(method string, path string, body string, maxBody int) api.DirectFetchRequest {
	return api.DirectFetchRequest{
		Method:  method,
		Path:    path,
		Host:    "client.example.com",
		Head:    []byte("Content-Length: " + ownItoa(len(body)) + "\r\nUser-Agent: direct-test\r\n"),
		Body:    []byte(body),
		MaxBody: maxBody,
		Own:     true,
	}
}

func ownItoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [8]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// TestDirectFetchOwn_OriginSeesBody pins the wire request: head lines, the
// head's Content-Length, and the body bytes — one request, no re-send.
func TestDirectFetchOwn_OriginSeesBody(t *testing.T) {
	t.Parallel()
	var got = make(chan string, 1)
	ro := newRawOrigin(t, func(req []byte) []byte {
		got <- string(req)
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
	})
	c := directPool(t, ro.ln.Addr().String())

	res, err := c.DoDirectFetch(directReqOwn("hello-body", 1024))
	require.NoError(t, err)
	assert.Equal(t, 200, res.Status)
	assert.Equal(t, "ok", string(res.Body))
	select {
	case req := <-got:
		assert.Contains(t, req, "POST /p HTTP/1.1\r\n")
		assert.Contains(t, req, "Content-Length: 10\r\n")
		assert.True(t, strings.HasSuffix(req, "hello-body"), "the body must be written after the head")
	default:
		t.Fatal("origin saw no request")
	}
}

// TestDirectFetchOwn_ChunkedServed: an Own fetch owns a chunked response —
// decoded, bounded, and never returned to the idle list.
func TestDirectFetchOwn_ChunkedServed(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Marker: yes\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer: dropped\r\n\r\n")
	})
	c := directPool(t, ro.ln.Addr().String())

	res, err := c.DoDirectFetch(directReqOwn("b", 1024))
	require.NoError(t, err)
	assert.Equal(t, 200, res.Status)
	assert.Equal(t, "hello world", string(res.Body))
	assert.Contains(t, string(res.Head), "X-Marker: yes")
	assert.Contains(t, string(res.Head), "Transfer-Encoding: chunked")
	assert.True(t, res.CloseConn, "own-mode connections never return to the idle list")
}

func TestDirectFetchOwn_ChunkedOverCapIsShape(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n40\r\n" + strings.Repeat("a", 64) + "\r\n0\r\n\r\n")
	})
	c := directPool(t, ro.ln.Addr().String())

	res, err := c.DoDirectFetch(directReqOwn("b", 32))
	require.ErrorIs(t, err, api.ErrDirectFetchShape)
	assert.Equal(t, 200, res.Status)
}

func TestDirectFetchOwn_ChunkedMalformedErrors(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nnope\r\n0\r\n\r\n")
	})
	c := directPool(t, ro.ln.Addr().String())

	_, err := c.DoDirectFetch(directReqOwn("b", 1024))
	require.Error(t, err)
	assert.NotErrorIs(t, err, api.ErrDirectFetchShape, "a parse anomaly is an upstream error, not the over-cap surface")
}

func TestDirectFetchOwn_ChunkedTruncatedIsError(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n20\r\nshort\r\n")
	})
	c := directPool(t, ro.ln.Addr().String())

	fr := directReqOwn("b", 1024)
	fr.Deadline = time.Now().Add(200 * time.Millisecond)
	_, err := c.DoDirectFetch(fr)
	require.Error(t, err, "a truncated chunked body must never be served as complete")
	assert.NotErrorIs(t, err, api.ErrDirectFetchShape)
}

// closingOrigin serves one canned response per connection, then closes it —
// the shape a close-framed origin produces.
func closingOrigin(t *testing.T, resp string) string {
	t.Helper()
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
				_, _ = conn.Write([]byte(resp))
			}()
		}
	}()
	return ln.Addr().String()
}

// TestDirectFetchOwn_CloseFramedReadToEOF: no Content-Length, no chunked
// framing — the origin closes to delimit, and the own fetch reads to EOF.
func TestDirectFetchOwn_CloseFramedReadToEOF(t *testing.T) {
	t.Parallel()
	c := directPool(t, closingOrigin(t, "HTTP/1.1 200 OK\r\nX-Marker: yes\r\n\r\nclose-framed-body"))

	res, err := c.DoDirectFetch(directReqOwn("b", 1024))
	require.NoError(t, err)
	assert.Equal(t, 200, res.Status)
	assert.Equal(t, "close-framed-body", string(res.Body))
	assert.True(t, res.CloseConn)
}

func TestDirectFetchOwn_OverCapKnownCLIsShape(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n" + strings.Repeat("a", 4096))
	})
	c := directPool(t, ro.ln.Addr().String())

	res, err := c.DoDirectFetch(directReqOwn("b", 64))
	require.ErrorIs(t, err, api.ErrDirectFetchShape)
	assert.Equal(t, 200, res.Status)
}

// TestDirectFetchOwn_RetryMatchesIdempotence: an Own fetch re-sends an
// idempotent method on a stale connection — PUT is in the ordinary client's
// retry set — but never a POST: the origin may have already acted on it.
func TestDirectFetchOwn_RetryMatchesIdempotence(t *testing.T) {
	t.Parallel()
	var puts int
	srv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		if ctx.IsPut() {
			puts++
		}
		_, _ = ctx.Write([]byte("ok"))
	})
	c := directPool(t, srv.Addr)

	_, err := c.DoDirectFetch(directReq("/warm", 64))
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond) // let the server close the idle conn

	res, err := c.DoDirectFetch(directReqOwnMethod("PUT", "/p", "b", 64))
	require.NoError(t, err, "an Own PUT re-sends on a stale connection, like the ordinary client")
	assert.Equal(t, 200, res.Status)
	assert.Equal(t, 1, puts, "the origin saw the re-sent PUT exactly once (the stale attempt never reached it)")

	_, err = c.DoDirectFetch(directReq("/warm2", 64))
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond)
	_, err = c.DoDirectFetch(directReqOwn("b", 64))
	require.Error(t, err, "an Own POST must not be re-sent on a stale connection")
}

// TestDirectFetch_HEADBodyless: a HEAD response's Content-Length may describe
// the GET representation while the origin sends no body — the fetch must not
// try to read it.
func TestDirectFetch_HEADBodyless(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nContent-Length: 100\r\nX-Marker: yes\r\n\r\n")
	})
	c := directPool(t, ro.ln.Addr().String())

	res, err := c.DoDirectFetch(api.DirectFetchRequest{
		Method:  "HEAD",
		Path:    "/p",
		Host:    "client.example.com",
		Head:    []byte("User-Agent: direct-test\r\n"),
		MaxBody: 1024,
	})
	require.NoError(t, err)
	assert.Equal(t, 200, res.Status)
	assert.Empty(t, res.Body)
}

// TestDirectFetch_Conditional304: the revalidation answer — bodyless, its
// head lines served raw for the fill machinery's merge.
func TestDirectFetch_Conditional304(t *testing.T) {
	t.Parallel()
	var got = make(chan string, 1)
	ro := newRawOrigin(t, func(req []byte) []byte {
		got <- string(req)
		return []byte("HTTP/1.1 304 Not Modified\r\nETag: \"v1\"\r\nCache-Control: max-age=60\r\n\r\n")
	})
	c := directPool(t, ro.ln.Addr().String())

	res, err := c.DoDirectFetch(api.DirectFetchRequest{
		Method:  "GET",
		Path:    "/p",
		Host:    "client.example.com",
		Head:    []byte("If-None-Match: \"v1\"\r\nUser-Agent: direct-test\r\n"),
		MaxBody: 1024,
	})
	require.NoError(t, err)
	assert.Equal(t, 304, res.Status)
	assert.Empty(t, res.Body)
	assert.Contains(t, string(res.Head), "ETag: \"v1\"")
	select {
	case req := <-got:
		assert.Contains(t, req, "If-None-Match: \"v1\"")
	default:
		t.Fatal("origin saw no request")
	}
}

// TestDirectFetchOwn_ChunkedUnterminatedSizeLineBounded: a chunk-size line
// that never ends must not grow the read buffer without bound — past the
// head cap it is a malformed response.
func TestDirectFetchOwn_ChunkedUnterminatedSizeLineBounded(t *testing.T) {
	t.Parallel()
	ro := newRawOrigin(t, func([]byte) []byte {
		return []byte("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n" +
			strings.Repeat("a", directHeadMaxBytes+8*1024))
	})
	c := directPool(t, ro.ln.Addr().String())

	_, err := c.DoDirectFetch(directReqOwn("b", 1<<20))
	require.Error(t, err)
	assert.NotErrorIs(t, err, api.ErrDirectFetchShape, "an unterminated size line is malformed, not over-cap")
}

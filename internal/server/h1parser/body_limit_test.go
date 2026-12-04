package h1parser

import (
	"bufio"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/bouine-cache/bouine/pkg/api"

	"github.com/valyala/fasthttp"
)

// fallThroughCase is one request body handed to a fall-through reader.
type fallThroughCase struct {
	name    string
	maxBody int
	headers []api.RawHeader
	// head is the complete wire request for the oversize-header path.
	head []byte
	// buffered is the body delivered alongside the parsed head.
	buffered []byte
	// onContinue, when set, runs once the client has read 100 Continue.
	onContinue func(t *testing.T, client net.Conn)
	// wantStatus is 0 when no response is expected.
	wantStatus int
	// wantHandlerBody is empty when the fallback must not run.
	wantHandlerBody string
}

func rawHeader(name, value string) api.RawHeader {
	return api.RawHeader{Key: name, Value: value}
}

// serveFallThrough runs one case through a fall-through reader and
// returns the status the client received.
func serveFallThrough(t *testing.T, tc fallThroughCase, raw bool) int {
	t.Helper()

	var handlerBody atomic.Value
	called := atomic.Bool{}
	parser := New(nil, func(ctx *fasthttp.RequestCtx) {
		called.Store(true)
		handlerBody.Store(string(ctx.Request.Body()))
		ctx.SetStatusCode(fasthttp.StatusOK)
	}, WithMaxBodySize(tc.maxBody))

	clientConn, serverConn := dialTCPPair(t)
	defer clientConn.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		if raw {
			parser.handleFallThroughRaw(serverConn, tc.head)
			return
		}
		req := &api.RawRequest{
			Method:      "POST",
			Path:        "/upload",
			HTTPVersion: "HTTP/1.1",
			Host:        "example.com",
			NHeaders:    len(tc.headers),
		}
		copy(req.Headers[:], tc.headers)
		_, _, _ = parser.handleFallThrough(serverConn, req, tc.buffered)
		_ = serverConn.Close()
	}()

	_ = clientConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReader(clientConn)
	if tc.onContinue != nil {
		line, err := br.ReadString('\n')
		if err != nil || !strings.HasPrefix(line, "HTTP/1.1 100") {
			t.Fatalf("want 100 Continue, got %q (err %v)", line, err)
		}
		if _, _, err := br.ReadLine(); err != nil {
			t.Fatalf("read the blank line after 100 Continue: %v", err)
		}
		tc.onContinue(t, clientConn)
	}

	status := 0
	resp := &fasthttp.Response{}
	if err := resp.Read(br); err == nil {
		status = resp.StatusCode()
	}
	<-done

	if tc.wantHandlerBody == "" {
		assert.False(t, called.Load(), "fallback must not run")
	} else {
		assert.True(t, called.Load(), "fallback must run")
		assert.Equal(t, tc.wantHandlerBody, handlerBody.Load())
	}
	return status
}

// TestHandleFallThrough_BodyCap pins the request body cap: bodies within
// the cap reach the fallback, over-limit ones get 413 and never reach it.
func TestHandleFallThrough_BodyCap(t *testing.T) {
	t.Parallel()

	tests := []fallThroughCase{
		{
			name:            "body within cap",
			maxBody:         8,
			headers:         []api.RawHeader{rawHeader("Content-Length", "8")},
			buffered:        []byte("12345678"),
			wantStatus:      fasthttp.StatusOK,
			wantHandlerBody: "12345678",
		},
		{
			name:       "body over cap",
			maxBody:    8,
			headers:    []api.RawHeader{rawHeader("Content-Length", "9")},
			buffered:   []byte("123456789"),
			wantStatus: fasthttp.StatusRequestEntityTooLarge,
		},
		{
			name:       "declared length over cap, no body sent",
			maxBody:    8,
			headers:    []api.RawHeader{rawHeader("Content-Length", "1073741824")},
			wantStatus: fasthttp.StatusRequestEntityTooLarge,
		},
		{
			name:       "chunked body over cap",
			maxBody:    8,
			headers:    []api.RawHeader{rawHeader("Transfer-Encoding", "chunked")},
			buffered:   []byte("9\r\n123456789\r\n0\r\n\r\n"),
			wantStatus: fasthttp.StatusRequestEntityTooLarge,
		},
		{
			name:            "chunked body within cap",
			maxBody:         8,
			headers:         []api.RawHeader{rawHeader("Transfer-Encoding", "chunked")},
			buffered:        []byte("4\r\n1234\r\n0\r\n\r\n"),
			wantStatus:      fasthttp.StatusOK,
			wantHandlerBody: "1234",
		},
		{
			name:            "no cap",
			maxBody:         0,
			headers:         []api.RawHeader{rawHeader("Content-Length", "9")},
			buffered:        []byte("123456789"),
			wantStatus:      fasthttp.StatusOK,
			wantHandlerBody: "123456789",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.wantStatus, serveFallThrough(t, tc, false))
		})
	}
}

// TestHandleFallThrough_ExpectBodyCap pins the Expect: 100-continue arm:
// an over-limit body is refused before any 100 Continue is sent.
func TestHandleFallThrough_ExpectBodyCap(t *testing.T) {
	t.Parallel()

	t.Run("over cap refuses before continue", func(t *testing.T) {
		t.Parallel()

		got := serveFallThrough(t, fallThroughCase{
			maxBody:    8,
			headers:    []api.RawHeader{rawHeader("Expect", "100-continue"), rawHeader("Content-Length", "9")},
			wantStatus: fasthttp.StatusRequestEntityTooLarge,
		}, false)
		assert.Equal(t, fasthttp.StatusRequestEntityTooLarge, got)
	})

	t.Run("within cap continues then serves", func(t *testing.T) {
		t.Parallel()

		got := serveFallThrough(t, fallThroughCase{
			maxBody: 8,
			headers: []api.RawHeader{rawHeader("Expect", "100-continue"), rawHeader("Content-Length", "4")},
			onContinue: func(t *testing.T, client net.Conn) {
				if _, err := client.Write([]byte("1234")); err != nil {
					t.Fatalf("write body: %v", err)
				}
			},
			wantStatus:      fasthttp.StatusOK,
			wantHandlerBody: "1234",
		}, false)
		assert.Equal(t, fasthttp.StatusOK, got)
	})
}

// TestHandleFallThroughRaw_BodyCap pins the cap on the oversize-header
// path, which re-reads the request with the same limit.
func TestHandleFallThroughRaw_BodyCap(t *testing.T) {
	t.Parallel()

	oversizeRequest := func(body string) []byte {
		return []byte("POST /upload HTTP/1.1\r\nHost: example.com\r\nX-Pad: " +
			strings.Repeat("p", 20*1024) + "\r\nContent-Length: " +
			strconv.Itoa(len(body)) + "\r\nConnection: close\r\n\r\n" + body)
	}

	tests := []fallThroughCase{
		{
			name:            "body within cap",
			maxBody:         8,
			head:            oversizeRequest("12345678"),
			wantStatus:      fasthttp.StatusOK,
			wantHandlerBody: "12345678",
		},
		{
			name:       "body over cap",
			maxBody:    8,
			head:       oversizeRequest("123456789"),
			wantStatus: fasthttp.StatusRequestEntityTooLarge,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.wantStatus, serveFallThrough(t, tc, true))
		})
	}
}

// deadlineConn records the last read deadline set on the connection.
type deadlineConn struct {
	net.Conn
	readDeadline time.Time
}

func (c *deadlineConn) SetReadDeadline(deadline time.Time) error {
	c.readDeadline = deadline
	return c.Conn.SetReadDeadline(deadline)
}

func parsedPost(contentLength int) *api.RawRequest {
	req := &api.RawRequest{
		Method:      "POST",
		Path:        "/upload",
		HTTPVersion: "HTTP/1.1",
		Host:        "example.com",
		NHeaders:    2,
	}
	req.Headers[0] = rawHeader("Content-Length", strconv.Itoa(contentLength))
	req.Headers[1] = rawHeader("Connection", "close")
	return req
}

func parsedGet() *api.RawRequest {
	req := &api.RawRequest{
		Method:      "GET",
		Path:        "/miss",
		HTTPVersion: "HTTP/1.1",
		Host:        "example.com",
		NHeaders:    1,
	}
	req.Headers[0] = rawHeader("Connection", "close")
	return req
}

// TestFallThrough_BodyReadDeadline pins that both fall-through paths arm
// the body read with the configured timeout when the request carries a
// body, leave a bodiless read unbounded as before, and that a zero
// timeout removes the bound.
func TestFallThrough_BodyReadDeadline(t *testing.T) {
	t.Parallel()

	fixed := time.Unix(1_700_000_000, 0)
	armed := fixed.Add(5 * time.Second)
	tests := []struct {
		name    string
		timeout time.Duration
		run     func(p *Parser, conn net.Conn)
		want    time.Time
	}{
		{
			name:    "fall-through arms the timeout for a body",
			timeout: 5 * time.Second,
			run: func(p *Parser, conn net.Conn) {
				_, _, _ = p.handleFallThrough(conn, parsedPost(3), []byte("123"))
			},
			want: armed,
		},
		{
			name:    "fall-through leaves a bodiless read unbounded",
			timeout: 5 * time.Second,
			run: func(p *Parser, conn net.Conn) {
				_, _, _ = p.handleFallThrough(conn, parsedGet(), nil)
			},
			want: time.Time{},
		},
		{
			name:    "oversize-head path arms the timeout for a body",
			timeout: 5 * time.Second,
			run: func(p *Parser, conn net.Conn) {
				p.handleFallThroughRaw(conn, []byte("POST /upload HTTP/1.1\r\nHost: example.com\r\nContent-Length: 3\r\nConnection: close\r\n\r\n123"))
			},
			want: armed,
		},
		{
			name:    "zero leaves the read unbounded",
			timeout: 0,
			run: func(p *Parser, conn net.Conn) {
				_, _, _ = p.handleFallThrough(conn, parsedPost(3), []byte("123"))
			},
			want: time.Time{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			clientConn, serverConn := dialTCPPair(t)
			defer clientConn.Close()
			recorder := &deadlineConn{Conn: serverConn}
			parser := New(nil, func(ctx *fasthttp.RequestCtx) {
				ctx.SetStatusCode(fasthttp.StatusOK)
			}, WithNowFunc(func() time.Time { return fixed }), WithReadTimeout(tc.timeout))

			tc.run(parser, recorder)

			assert.Equal(t, tc.want, recorder.readDeadline)
		})
	}
}

// TestHandleFallThrough_StalledBodyIsCutOff pins that a body the client
// never finishes does not hold the connection open indefinitely.
func TestHandleFallThrough_StalledBodyIsCutOff(t *testing.T) {
	t.Parallel()

	called := atomic.Bool{}
	parser := New(nil, func(ctx *fasthttp.RequestCtx) {
		called.Store(true)
		ctx.SetStatusCode(fasthttp.StatusOK)
	}, WithReadTimeout(100*time.Millisecond))
	clientConn, serverConn := dialTCPPair(t)
	defer clientConn.Close()

	req := &api.RawRequest{
		Method:      "POST",
		Path:        "/upload",
		HTTPVersion: "HTTP/1.1",
		Host:        "example.com",
		NHeaders:    1,
	}
	req.Headers[0] = rawHeader("Content-Length", "8")

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _, _ = parser.handleFallThrough(serverConn, req, []byte("123"))
		_ = serverConn.Close()
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a stalled body was not cut off by the read timeout")
	}

	_ = clientConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	resp := &fasthttp.Response{}
	assert.Error(t, resp.Read(bufio.NewReader(clientConn)), "no response is written")
	assert.False(t, called.Load(), "fallback must not run")
}

// TestServe_KeepAliveAfterBodyDeadlineExpiry pins that a read deadline
// expiring while the fallback handler runs does not poison the next
// request on the same connection: the deadline is re-armed afterwards.
func TestServe_KeepAliveAfterBodyDeadlineExpiry(t *testing.T) {
	t.Parallel()

	parser := New(nil, func(ctx *fasthttp.RequestCtx) {
		ctx.SetBody(ctx.Path())
		ctx.SetStatusCode(fasthttp.StatusOK)
	}, WithReadTimeout(time.Nanosecond))
	clientConn, serverConn := dialTCPPair(t)
	defer clientConn.Close()

	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = parser.Serve(serverConn)
	}()

	pipelined := "GET /first HTTP/1.1\r\nHost: example.com\r\n\r\n" +
		"GET /second HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n"
	_, err := clientConn.Write([]byte(pipelined))
	if err != nil {
		t.Fatalf("write: %v", err)
	}

	_ = clientConn.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReader(clientConn)
	for _, want := range []string{"/first", "/second"} {
		resp := &fasthttp.Response{}
		if err := resp.Read(br); err != nil {
			t.Fatalf("read %s: %v", want, err)
		}
		if string(resp.Body()) != want {
			t.Fatalf("got body %q, want %q", resp.Body(), want)
		}
	}
	<-served
}

package h1parser

import (
	"net"
	"testing"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
)

// recordingConn records the writes that arrive on it, so a test can assert
// which conn serveHit actually wrote the response to. Deadline, read and
// close calls delegate to the embedded conn.
type recordingConn struct {
	net.Conn
	writes [][]byte
}

func (c *recordingConn) Write(b []byte) (int, error) {
	c.writes = append(c.writes, append([]byte(nil), b...))
	return len(b), nil
}

func (c *recordingConn) written() string {
	out := make([]byte, 0, 64)
	for _, w := range c.writes {
		out = append(out, w...)
	}
	return string(out)
}

// unwrapSpyConn is a Serve-side wrapper implementing connUnwrapper. Its own
// Write records separately from the underlying conn, so a write routed
// through the wrapper (the regression: writev fast path defeated) is
// distinguishable from one routed through the unwrapped conn.
type unwrapSpyConn struct {
	net.Conn
	selfWrites [][]byte
}

func (c *unwrapSpyConn) Write(b []byte) (int, error) {
	c.selfWrites = append(c.selfWrites, append([]byte(nil), b...))
	return len(b), nil
}

func (c *unwrapSpyConn) Unwrap() net.Conn { return c.Conn }

func cannedHitResponse() *api.FastPathResponse {
	resp := &api.FastPathResponse{
		BuffersArr: [3][]byte{
			[]byte("HTTP/1.1 200 OK\r\n"),
			[]byte("Content-Length: 5\r\nConnection: keep-alive\r\n\r\n"),
			[]byte("hello"),
		},
	}
	resp.Buffers = resp.BuffersArr[:]
	return resp
}

// TestServeHit_WritesThroughUnwrappedConn pins the writev-preservation
// contract: net.Buffers.WriteTo's writev fast path type-asserts an unexported
// stdlib interface satisfied only by net package types (*net.TCPConn), so a
// Serve-side wrapper must be unwrapped before the write — otherwise every hit
// degrades to one Write syscall per buffer (three per hit).
func TestServeHit_WritesThroughUnwrappedConn(t *testing.T) {
	t.Parallel()
	p := New(nil, nil)
	resp := cannedHitResponse()

	pipe, peer := net.Pipe()
	defer pipe.Close()
	defer peer.Close()

	underlying := &recordingConn{Conn: pipe}
	var wd time.Time
	wrapped := &unwrapSpyConn{Conn: underlying}

	if err := p.serveHit(wrapped, resp, time.Now(), &wd); err != nil {
		t.Fatalf("serveHit: %v", err)
	}

	want := "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: keep-alive\r\n\r\nhello"
	if got := underlying.written(); got != want {
		t.Fatalf("response must be written through the unwrapped conn, got %q", got)
	}
	if len(wrapped.selfWrites) != 0 {
		t.Fatalf("response must not be written through the wrapper, got %d writes", len(wrapped.selfWrites))
	}
}

// TestServeHit_PlainConnWritesDirect pins the non-wrapper parity: a conn
// without Unwrap is written through directly, as before the unwrap existed.
func TestServeHit_PlainConnWritesDirect(t *testing.T) {
	t.Parallel()
	p := New(nil, nil)
	resp := cannedHitResponse()

	pipe, peer := net.Pipe()
	defer pipe.Close()
	defer peer.Close()

	direct := &recordingConn{Conn: pipe}
	var wd time.Time
	if err := p.serveHit(direct, resp, time.Now(), &wd); err != nil {
		t.Fatalf("serveHit: %v", err)
	}

	want := "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: keep-alive\r\n\r\nhello"
	if got := direct.written(); got != want {
		t.Fatalf("plain conn must receive the response, got %q", got)
	}
}

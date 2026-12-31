package origin

import (
	"bufio"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/valyala/fasthttp"
)

// newSlowOrigin serves a listener that accepts a connection, reads the
// request headers, and then sleeps before writing the response, so the
// caller can assert on how the fetch deadline interacts with the wait.
func newSlowOrigin(t *testing.T, delay time.Duration) string {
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
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				// Drain the request head so the write side completes.
				br := bufio.NewReader(c)
				for {
					line, err := br.ReadString('\n')
					if err != nil {
						return
					}
					if line == "\r\n" || line == "\n" {
						break
					}
				}
				time.Sleep(delay)
				_, _ = io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
			}(conn)
		}
	}()
	return ln.Addr().String()
}

// TestPoolFastClient_PerRequestDeadlineBeatsPoolHeaderTimeout pins the
// per-route origin-timeout capability at the transport layer: a
// PoolFastClient fetch must honour a per-request DoDeadline LONGER than
// the pool's response_header_timeout. The historical wiring copied
// response_header_timeout into the client's ReadTimeout, and fasthttp
// composes the effective read deadline as min(per-request deadline,
// client.ReadTimeout) — silently capping every route's fetch timeout at
// the pool-wide knob, so a slow AI/report endpoint could never be given
// more time than the pool default (30s) without raising it for every
// other route. The client now carries no cap; the per-request deadline
// is the sole origin-wait bound.
func TestPoolFastClient_PerRequestDeadlineBeatsPoolHeaderTimeout(t *testing.T) {
	t.Parallel()

	const originDelay = 700 * time.Millisecond
	addr := newSlowOrigin(t, originDelay)

	// Pool configured with a SHORT header timeout — the deadline passed
	// per request must still be allowed to exceed it.
	p, err := NewPool(PoolConfig{
		Name:                  "per-route",
		Targets:               []string{"http://" + addr},
		Logger:                newDiscardLogger(),
		ResponseHeaderTimeout: 100 * time.Millisecond,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close(t.Context()) })
	client := p.FastClient()

	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	req.Header.SetMethod("GET")
	req.SetRequestURI("/report")
	req.SetHost(addr)

	start := time.Now()
	err = client.DoDeadline(req, resp, time.Now().Add(2*originDelay))
	require.NoError(t, err, "a per-request deadline above the pool header timeout must be honoured")
	require.GreaterOrEqual(t, time.Since(start), originDelay, "the origin wait must not have been cut short")
	require.Equal(t, 200, resp.StatusCode())
	require.Equal(t, "ok", string(resp.Body()))

	fasthttp.ReleaseRequest(req)
	fasthttp.ReleaseResponse(resp)
}

// TestPoolFastClient_ShortPerRequestDeadlineStillEnforced pins the other
// direction: a per-request deadline shorter than response_header_timeout
// cuts the fetch, so removing the client-level cap did not make fetches
// unbounded below the pool default.
func TestPoolFastClient_ShortPerRequestDeadlineStillEnforced(t *testing.T) {
	t.Parallel()

	const originDelay = 700 * time.Millisecond
	addr := newSlowOrigin(t, originDelay)

	p, err := NewPool(PoolConfig{
		Name:                  "short",
		Targets:               []string{"http://" + addr},
		Logger:                newDiscardLogger(),
		ResponseHeaderTimeout: 10 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close(t.Context()) })
	client := p.FastClient()

	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	req.Header.SetMethod("GET")
	req.SetRequestURI("/report")
	req.SetHost(addr)

	err = client.DoDeadline(req, resp, time.Now().Add(150*time.Millisecond))
	require.Error(t, err, "a deadline shorter than the origin delay must abort the fetch")

	fasthttp.ReleaseRequest(req)
	fasthttp.ReleaseResponse(resp)
}

// TestDirectFetch_StaleIdleDeadlineRearmed pins PR4's no-clear-on-idle
// behavior: a connection parked with an armed deadline that has since
// passed must still serve the next fetch whose deadline is later (the
// checkout re-arms before any I/O), and a fetch with a zero deadline must
// clear the armed one rather than inherit a spurious timeout.
func TestDirectFetch_StaleIdleDeadlineRearmed(t *testing.T) {
	t.Parallel()

	// Origin answers immediately on every connection.
	resp := "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 4096)
				_, _ = c.Read(buf)
				_, _ = c.Write([]byte(resp))
			}(conn)
		}
	}()

	c := directPool(t, ln.Addr().String())

	// Fetch 1 with a deadline 50ms out: arms the conn, parks it idle.
	req := directReq("/p", 1024)
	req.Deadline = time.Now().Add(50 * time.Millisecond)
	_, err = c.DoDirectFetch(req)
	require.NoError(t, err)

	// Let the armed deadline pass while the conn sits idle.
	time.Sleep(80 * time.Millisecond)

	// Fetch 2 with a later deadline: must succeed (deadline re-armed before I/O).
	req2 := directReq("/p", 1024)
	req2.Deadline = time.Now().Add(5 * time.Second)
	res, err := c.DoDirectFetch(req2)
	require.NoError(t, err, "stale armed deadline on an idle conn must be re-armed, not break the next fetch")
	assert.Equal(t, 200, res.Status)

	// Fetch 3 with a zero deadline: clears the armed deadline; must succeed.
	req3 := directReq("/p", 1024)
	res, err = c.DoDirectFetch(req3)
	require.NoError(t, err, "zero deadline must clear the armed one")
	assert.Equal(t, 200, res.Status)
}

// TestDirectFetch_DeadlineStillEnforced pins the safety net: with PR4's
// skip-when-covered logic, a genuinely short deadline must still cut a slow
// origin off (timeout error), and the conn must not return to the idle list.
func TestDirectFetch_DeadlineStillEnforced(t *testing.T) {
	t.Parallel()
	addr := newSlowOrigin(t, 5*time.Second)
	c := directPool(t, addr)

	req := directReq("/p", 1024)
	req.Deadline = time.Now().Add(100 * time.Millisecond)
	_, err := c.DoDirectFetch(req)
	require.Error(t, err, "short deadline must still time out a slow origin")
}

// countingConn wraps a net.Conn and counts SetDeadline calls.
type countingConn struct {
	net.Conn
	setDeadlineCalls int
}

func (c *countingConn) SetDeadline(t time.Time) error {
	c.setDeadlineCalls++
	return c.Conn.SetDeadline(t)
}

// TestArmDirectDeadline_RearmsUnlessEqual pins the syscall budget and the
// armed state: the kernel deadline must equal the fetch's deadline exactly.
// The first fetch arms (1 setsockopt); an EARLIER deadline re-arms/shortens
// (2 — skipping it would let the fetch run past its own timeout); the same
// deadline again is a no-op (still 2); a LATER deadline re-arms/extends (3);
// a zero deadline clears (4); clearing an unarmed conn is a no-op (still 4).
func TestArmDirectDeadline_RearmsUnlessEqual(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err == nil {
			_ = c.Close()
		}
	}()
	raw, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = raw.Close() })

	cc := &countingConn{Conn: raw}
	conn := &directConn{Conn: cc}
	now := time.Now()

	require.NoError(t, armDirectDeadline(conn, now.Add(5*time.Second)))
	assert.Equal(t, 1, cc.setDeadlineCalls, "first arm sets the deadline")
	assert.True(t, conn.armed.Equal(now.Add(5*time.Second)))

	require.NoError(t, armDirectDeadline(conn, now.Add(3*time.Second)))
	assert.Equal(t, 2, cc.setDeadlineCalls, "earlier deadline must re-arm (shorten), not skip")
	assert.True(t, conn.armed.Equal(now.Add(3*time.Second)), "armed must track the earlier deadline")

	require.NoError(t, armDirectDeadline(conn, now.Add(3*time.Second)))
	assert.Equal(t, 2, cc.setDeadlineCalls, "same deadline is a no-op")

	require.NoError(t, armDirectDeadline(conn, now.Add(10*time.Second)))
	assert.Equal(t, 3, cc.setDeadlineCalls, "later deadline re-arms (extends)")
	assert.True(t, conn.armed.Equal(now.Add(10*time.Second)))

	require.NoError(t, armDirectDeadline(conn, time.Time{}))
	assert.Equal(t, 4, cc.setDeadlineCalls, "zero deadline clears")
	assert.True(t, conn.armed.IsZero())

	require.NoError(t, armDirectDeadline(conn, time.Time{}))
	assert.Equal(t, 4, cc.setDeadlineCalls, "clearing an unarmed conn is a no-op")
}

// TestDirectFetch_EarlierDeadlineEnforcedOnReusedConn is the regression test
// for the skip-when-earlier bug: a conn parked idle after a long-deadline
// fetch must have its deadline SHORTENED to the next fetch's earlier
// deadline. Against an origin that answers fast once then stalls, the second
// fetch on the reused conn must time out at its own 100ms deadline, not run
// to the origin's 2s answer under the stale 5s arm.
func TestDirectFetch_EarlierDeadlineEnforcedOnReusedConn(t *testing.T) {
	t.Parallel()

	var n atomic.Int32
	resp := "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				buf := make([]byte, 4096)
				_, _ = c.Read(buf)
				if n.Add(1) == 1 {
					_, _ = c.Write([]byte(resp)) // first fetch: answer immediately
					return
				}
				time.Sleep(2 * time.Second) // reused conn: stall
				_, _ = c.Write([]byte(resp))
			}(conn)
		}
	}()

	c := directPool(t, ln.Addr().String())

	// Fetch 1 with a long deadline: succeeds, parks the conn armed at ~+5s.
	req1 := directReq("/p", 1024)
	req1.Deadline = time.Now().Add(5 * time.Second)
	_, err = c.DoDirectFetch(req1)
	require.NoError(t, err)

	// Fetch 2 reuses that conn with a 100ms deadline: must time out at 100ms.
	req2 := directReq("/p", 1024)
	req2.Deadline = time.Now().Add(100 * time.Millisecond)
	start := time.Now()
	_, err = c.DoDirectFetch(req2)
	elapsed := time.Since(start)
	require.Error(t, err, "the earlier deadline must cut off the stalled origin on the reused conn")
	assert.Less(t, elapsed, time.Second, "fetch ran to the origin's 2s answer — the armed deadline was not shortened")
}

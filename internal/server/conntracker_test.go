package server

import (
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// newTrackedPipe returns a trackedConn over one end of a net.Pipe plus its
// peer. Closing the tracked side surfaces as an error on the peer's reads.
func newTrackedPipe(t *testing.T) (*trackedConn, net.Conn) {
	t.Helper()
	peer, local := net.Pipe()
	t.Cleanup(func() { _ = peer.Close() })
	return &trackedConn{Conn: local}, peer
}

func TestConnTracker_StateFlip(t *testing.T) {
	t.Parallel()
	tr := newConnTracker()
	tc, _ := newTrackedPipe(t)
	tr.add(tc)

	tr.stateChanged(tc, true)
	require.True(t, tc.active.Load(), "markActive must flip the wrapper flag")
	tr.stateChanged(tc, false)
	require.False(t, tc.active.Load(), "markIdle must flip the wrapper flag")
}

func TestConnTracker_ForeignConnIsNoOp(t *testing.T) {
	t.Parallel()
	tr := newConnTracker()
	_, raw := newTrackedPipe(t) // a net.Conn that was never tracked

	// Must not panic and must not close the conn: no entry exists, matching
	// the map-lookup miss the sync.Map implementation produced.
	tr.stateChanged(raw, true)
	requireOpen(t, raw)
	tr.drain()
	requireOpen(t, raw)
}

func TestConnTracker_DrainClosesIdleKeepsInFlight(t *testing.T) {
	t.Parallel()
	tr := newConnTracker()

	// Accepted conns start idle (parked on the keep-alive read).
	idle, idlePeer := newTrackedPipe(t)
	tr.add(idle)

	inFlight, inFlightPeer := newTrackedPipe(t)
	tr.add(inFlight)
	tr.stateChanged(inFlight, true)

	tr.drain()

	// The idle conn is closed by drain; the in-flight conn survives.
	requireClosed(t, idlePeer)
	requireOpen(t, inFlightPeer)

	// Once the in-flight request finishes, stateChanged closes it: the
	// tracker is draining.
	tr.stateChanged(inFlight, false)
	requireClosed(t, inFlightPeer)
}

func TestConnTracker_DrainKeepsConnActiveAtDrainTime(t *testing.T) {
	t.Parallel()
	tr := newConnTracker()

	// A conn active when drain runs must not be killed mid-request; going
	// idle afterwards closes it.
	tc, peer := newTrackedPipe(t)
	tr.add(tc)

	tr.stateChanged(tc, true)
	tr.drain()
	requireOpen(t, peer)

	tr.stateChanged(tc, false)
	requireClosed(t, peer)
}

// TestTrackedConn_UnwrapExposesAcceptedConn pins the unwrap contract the
// h1parser write path relies on: serveHit unwraps Serve-side wrappers before
// net.Buffers.WriteTo, because the stdlib writev fast path asserts an
// unexported interface no foreign wrapper can satisfy. Losing this method
// silently degrades every hit to per-buffer Write syscalls.
func TestTrackedConn_UnwrapExposesAcceptedConn(t *testing.T) {
	t.Parallel()
	tc, _ := newTrackedPipe(t)
	require.Same(t, tc.Conn, tc.Unwrap(), "Unwrap must expose the accepted conn")
}

func TestConnTracker_ConcurrentStateAndDrain(t *testing.T) {
	t.Parallel()
	tr := newConnTracker()

	const conns = 64
	tcs := make([]*trackedConn, 0, conns)
	for i := 0; i < conns; i++ {
		tc, _ := newTrackedPipe(t)
		tr.add(tc)
		tcs = append(tcs, tc)
	}

	var wg sync.WaitGroup
	for _, tc := range tcs {
		wg.Add(1)
		go func(c *trackedConn) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				tr.stateChanged(c, true)
				tr.stateChanged(c, false)
			}
		}(tc)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		tr.drain()
	}()
	wg.Wait()
}

// requireClosed asserts the tracked side is closed: the peer read must fail
// (io.EOF for a net.Pipe close). The deadline bounds the wait so a live conn
// fails the test instead of hanging it.
func requireClosed(t *testing.T, peer net.Conn) {
	t.Helper()
	_ = peer.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1)
	_, err := peer.Read(buf)
	require.Error(t, err, "peer read must fail on a closed conn")
}

// requireOpen asserts the tracked side is still connected: the peer read must
// time out (no writer exists), not return EOF.
func requireOpen(t *testing.T, peer net.Conn) {
	t.Helper()
	_ = peer.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	buf := make([]byte, 1)
	if _, err := peer.Read(buf); err == nil {
		t.Fatal("unexpected data on peer")
	} else if errors.Is(err, io.EOF) {
		t.Fatal("peer saw EOF: conn was closed but must be open")
	}
	// Deadline exceeded (or a transient pipe error): conn still open.
	_ = peer.SetReadDeadline(time.Time{})
}

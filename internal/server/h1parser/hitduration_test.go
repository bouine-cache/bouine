package h1parser

import (
	"io"
	"net"
	"testing"
	"time"
)

// TestServeFastHit_HitDurationNotQuantized pins the duration-metric contract:
// the metrics hook's duration must come from the precise clock, never from
// nowFunc — the engine injects a 1ms-cached CoarseClock there, and a hit
// measured with it reads 0. The frozen nowFunc makes the old quantized
// behavior fail this test deterministically.
func TestServeFastHit_HitDurationNotQuantized(t *testing.T) {
	t.Parallel()

	frozen := time.Now()
	var gotDur time.Duration
	p := New(&putGetHit{hits: new(int)}, nil,
		WithNowFunc(func() time.Time { return frozen }),
		WithMetricsHook(func(pool, trafficClass, cacheResult, source string, status, bytesOut int, duration time.Duration) {
			gotDur = duration
		}),
	)

	client, serverConn := net.Pipe()
	defer client.Close()
	served := make(chan error, 1)
	go func() { served <- p.Serve(serverConn) }()

	const respLen = len("HTTP/1.1 200 OK\r\n") +
		len("Content-Length: 5\r\nConnection: keep-alive\r\n\r\n") +
		len("hello")
	go func() {
		_, _ = client.Write([]byte("GET /h HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n"))
		_, _ = io.ReadFull(client, make([]byte, respLen))
	}()

	select {
	case err := <-served:
		// Connection: close was requested; Serve returns after the hit.
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return")
	}

	if gotDur <= 0 {
		t.Fatalf("hit duration must be measured on the precise clock, got %v "+
			"(a nowFunc-sourced duration is 1ms-quantized and reads 0)", gotDur)
	}
}

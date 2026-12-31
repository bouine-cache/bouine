package origin

import (
	"net"
	"strings"
	"testing"
)

// BenchmarkDirectFetch_HeadRead measures one direct fetch against a raw
// origin serving a ~2 KiB head + small body — the per-fetch head-read path
// (readDirectHead) that dominated allocation volume in the v0.9.0 CF-workload
// profile. Not a BenchmarkGate_*: tracked for allocation/op regression on
// the miss path.
func BenchmarkDirectFetch_HeadRead(b *testing.B) {
	head := "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nX-Pad: " +
		strings.Repeat("p", 1800) + "\r\nContent-Length: 2048\r\n\r\n"
	body := strings.Repeat("b", 2048)
	full := head + body

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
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
				_, _ = c.Write([]byte(full))
			}(conn)
		}
	}()

	p, err := NewPool(PoolConfig{Name: "bench", Targets: []string{ln.Addr().String()}, Logger: testLogger()})
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close(b.Context())
	c := p.FastClient()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res, err := c.DoDirectFetch(directReq("/p", 4096))
		if err != nil {
			b.Fatal(err)
		}
		_ = res
	}
}

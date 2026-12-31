package cache

import (
	"testing"

	"github.com/valyala/fasthttp"
)

func buildReq() *fasthttp.Request {
	req := fasthttp.AcquireRequest()
	req.Header.SetMethod("GET")
	req.Header.SetHost("example.com")
	req.SetRequestURI("/some/path?x=1")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "bench/1.0")
	req.Header.Set("X-Forwarded-For", "10.0.0.1")
	req.Header.Add("Cookie", "a=1")
	req.Header.Add("Cookie", "b=2")
	req.Header.Set("X-Custom-Header", "value")
	return req
}

func BenchmarkHeadCopy_AllAddBytesKV(b *testing.B) {
	src := buildReq()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		req := fasthttp.AcquireRequest()
		for k, v := range src.Header.All() {
			req.Header.AddBytesKV(k, v)
		}
		fasthttp.ReleaseRequest(req)
	}
}

func BenchmarkHeadCopy_CopyTo(b *testing.B) {
	src := buildReq()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		req := fasthttp.AcquireRequest()
		src.Header.CopyTo(&req.Header)
		fasthttp.ReleaseRequest(req)
	}
}

perf: stream the fall-through response head and stop materializing streamed bodies in the metrics tail

Miss-path latency fix: the data-plane metrics tail called `len(ctx.Response.Body())` on every fall-through response before the socket write. fasthttp's `Response.Body()` reads the entire body stream into memory, so on the streamed miss path (every cacheable fill, every SSE response, every unbuffered passthrough) the client's first byte waited for the full origin body, and an endless stream (SSE) hung the request forever — zero bytes delivered. The tail now derives the byte count without touching the stream (declared Content-Length for content-length framed fills, 0 for chunked/SSE).

Two companion fixes restore the streaming the body materialization was silently defeating:

- The fall-through write now sets `ImmediateHeaderFlush` for streamed responses, so the response head reaches the client at origin-header time instead of batching with the body in fasthttp's write bufio (measured: slow-origin fill TTFB 1.002s → 0.0007s; default-buffered NGINX pays the full 1s on the same shape).
- `stageBodyStreamWriter` restores the declared Content-Length after `SetBodyStreamWriter` (which resets it to -1/chunked): fills whose length the origin declared keep identity framing instead of silently leaving the proxy as chunked (per-response framing bytes plus a terminator write).

Measured on the local A/B rig (macOS loopback, raw-TCP closed-loop loadgen, ~40B bodies, alternating legs): SSE through bouine delivers events progressively (previously zero bytes); slow-origin miss TTFB now beats default-buffered NGINX; small-body cacheable-miss p50 is at parity with pure-proxy NGINX (within run-to-run noise, previously consistently +15-20µs behind).

Also pins `slabHeaderSize` for non-Linux builds so the storage test package typechecks on darwin (pre-existing main breakage that blocked the bench gate on macOS; tests still skip off Linux).

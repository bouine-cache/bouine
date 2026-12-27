Request-side definite bypasses — cookie/UA-gated requests
(bypass_on_cookie, bypass_on_cookie_names, bypass_on_user_agent) and requests
carrying `Cache-Control: no-store` — are now served directly from the H1 fast
path when the route config allows it: the origin fetch runs on the parser
goroutine with the route's client (bounded by fetch_timeout and the fetch
semaphore exactly like a fall-through miss) and the response is composed into
the fast path's pooled writev, skipping the fall-through's request-head
rebuild, fasthttp re-parse, RequestCtx construction, and per-chunk
SetBodyStreamWriter round trip. X-Cache: BYPASS attribution, the error
surfaces (503 + Retry-After on fetch-shed, 502/504 on fetch failure, the
max_response_bytes 502), and the small-known-length buffered shape (≤ 256 KiB,
event-stream excluded) match the slow path byte-for-byte; metrics record
cache_result BYPASS with the origin (or bouine, on shed) source through the
existing fast-path hook. Routes with request/response rewrites, strip_prefix,
path_rewrite, a forwarded policy, tracing enabled, or no fast client keep the
slow path, as do SSE-intent, conditional, HEAD, only-if-cached, body-framing,
and non-canonical-path requests. A post-fetch decline (unknown or oversized
Content-Length, event-stream content type) re-fetches on the slow path — the
shapes are rare on no-store GETs.

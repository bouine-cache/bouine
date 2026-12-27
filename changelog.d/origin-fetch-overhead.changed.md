Origin-fetch overhead reduced on the always-origin paths (bypass proxies
and every pool fetch): small known-length bypass responses are now read
once into an exact-size buffer and served with identity framing instead of
going through the `SetBodyStreamWriter` + per-chunk-flush + chunked framing
round trip per request; event-stream responses and bodies over 256 KiB
keep the streaming shape. A truncated origin now resets the declared
Content-Length to the bytes actually delivered instead of leaving a
length longer than the body. Per-fetch Prometheus label resolution
(`WithLabelValues`, three calls per fetch: active-connections gauge ×2,
duration observer ×1) is cached per target and status, removing the label
concatenation + map read from the hot fetch path on both the cache client
and the proxy `FastHandler` path; the cached collectors are the canonical
vector children, so no metric series changes.

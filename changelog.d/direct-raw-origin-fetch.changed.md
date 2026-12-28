Definite bypasses served by the direct bypass path now fetch from the origin
over a raw pooled HTTP/1.1 connection when the origin pool has a non-hedged
target: the request head is written once from the pool's buffer, the response
head is parsed inline with a CL/TE/connection-token scan, and a small
known-length body is read in one copy. Unsuitable shapes (chunked,
over-cap, event-stream, duplicate Content-Length, oversized head) decline to
the fasthttp flow before any body bytes are read, hedge pools fall back to
the fasthttp client, and a stale pooled connection is retried once on the
same request. Fetch health, passive-5xx ejection, and per-target metrics are
recorded identically to the regular fetch path.

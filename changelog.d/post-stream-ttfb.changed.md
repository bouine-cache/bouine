POST/PUT/DELETE always-origin responses (invalidateAndProxy) are no longer
full-buffered before delivery: when the origin body length is known
(Content-Length present), within max_response_bytes, and the response is
not reusable (no Content-Location), the origin body stream is forwarded
straight to the client via SetBodyStream — preserving the origin's
fixed-length Content-Length framing — instead of waiting for the entire
body, copying it, and re-framing. Time-to-first-byte on large dynamic
responses drops to the first origin chunk; per-request buffer
allocation and copy are removed for that shape.

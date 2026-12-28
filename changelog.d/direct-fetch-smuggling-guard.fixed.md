Requests carrying a bare LF or stray CR inside a header value or the
request line now disqualify the H1 fast path. The parser keeps those bytes
inside the parsed value, and the direct miss/bypass paths re-serialize
header values verbatim to the origin — a hidden line an LF-tolerant origin
(nginx, Go) parses as its own request: request smuggling against the
configured upstream, with the desynced pooled response poisoning the next
request's cache entry. Disqualified requests fall through to the fallback,
whose parser rejects them with a 400 — the slow path's existing treatment
of the same bytes. The raw direct fetch also declines on TLS upstreams
(https:// pool targets): it speaks plaintext HTTP/1.1 only and would
otherwise send cleartext request bytes to the origin's secure port.

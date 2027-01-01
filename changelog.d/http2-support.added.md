The data-plane listeners now speak HTTP/2 next to HTTP/1.1 when
`listen.enable_http2` is set: h2 over TLS via ALPN and cleartext prior
knowledge on the plaintext listener, on the same ports, off by default.
The implementation is the fasthttp HTTP/2 branch (valyala/fasthttp#2347,
pinned through a `replace` to the bouine-cache/fasthttp fork until it
merges upstream). The H1 fast path stays enabled: its accept loop peeks the
first bytes of a cleartext connection (ALPN on TLS) and hands h2
connections to fasthttp's http2.ServeConn while the rest go to the H1
parser unchanged. `Concurrency` and
`MaxConnsPerIP` keep limiting connections, which under HTTP/2 no longer
bounds concurrent request handlers per connection.

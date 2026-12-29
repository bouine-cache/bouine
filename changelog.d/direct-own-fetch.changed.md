The raw pooled direct fetch now carries the request body: the head's
own Content-Length line frames a body written in the same single Write,
and an Own fetch — one the caller cannot re-issue, a POST or DELETE —
owns every response shape instead of declining it: a chunked body is
decoded in place (strict CRLF framing, trailers discarded and bounded,
malformed framing and over-cap bodies error with the connection closed)
and a close-framed body read to EOF, both bounded by the fetch's
max-body cap. Own-mode connections never return to the idle list, and
the single stale-connection retry applies only to idempotent methods
(GET, HEAD, PUT, QUERY — the ordinary client's retry set). A duplicate
Content-Length is now refused on every direct fetch, HEAD responses
read no body, and 1xx/204/304 stay structurally bodyless.

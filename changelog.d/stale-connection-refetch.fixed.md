The ordinary origin client now heals past a stale pooled connection: when
the origin reaps an idle keep-alive connection (Node closes idle
connections after five seconds), an idempotent fetch (GET/HEAD/PUT/DELETE/
OPTIONS/TRACE) that lands on the dead socket gets one refetch on a cleared
idle list instead of surfacing ErrConnectionClosed as a 502. The client's
built-in retries walk the stale idle list LIFO, so without the clear they
can exhaust themselves on dead sockets. This mirrors the raw direct fetch's
forced-fresh-dial retry for stale connections.

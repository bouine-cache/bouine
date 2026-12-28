Origin-fetch admission control unified into a single pool-level semaphore,
eliminating the double queue where a request held a per-route fetch-semaphore
slot while waiting a second time inside fasthttp's client for a connection
(MaxConnsPerHost). The pool now owns one `fetchSem` channel sized by
`connect.max_concurrent_fetches` (default 256), shared by every route handler
wired to that pool via `HandlerConfig.FetchSem`. The fasthttp client's
`MaxConnsPerHost` is set to 0 (unlimited) on both the general and SSE stream
clients — a slot holder never queues inside the client.

Breaking config changes:
- `routes[].cache.max_fetch_concurrency` removed; concurrency is now bounded
  per pool, not per route.
- `upstreams[].connect.max_connections` renamed to
  `upstreams[].connect.max_concurrent_fetches` (default changed from 128 to
  256). The old knob capped fasthttp connections per host; the new knob sizes
  the pool-wide fetch semaphore that replaces both it and the per-route
  semaphore.
- `routes[].cache.fetch_wait_timeout` is unchanged but now bounds the wait for
  the shared pool-level semaphore slot.

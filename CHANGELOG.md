# Changelog

All notable changes to bouine are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Release notes for tagged versions are also generated from
[Conventional Commits](https://www.conventionalcommits.org/); this file is
the curated, human-readable summary.


## [Unreleased]

## [0.9.1] - 2027-01-01

### Fixed

- A direct-fetch connection reused from the idle pool could keep the previous
  fetch's longer deadline instead of the current fetch's own: the deadline
  skip logic fired exactly when the new deadline was earlier than the armed
  one, so the per-fetch timeout was not enforced and a hung origin could stall
  the request up to the stale, longer deadline (reachable when routes sharing
  an origin pool use different `fetch_timeout` values). The pooled connection
  now re-arms its deadline on any change and only skips the setsockopt when the
  deadline is identical, restoring exact per-fetch timeout enforcement.
- Fixed three regressions introduced by the hit-path performance commits
  (conn-state tracking on a wrapper, cached clock, pool-slot lookup). The
  trackedConn wrapper defeated two type assertions its own commit had not
  accounted for: net.Buffers.WriteTo's writev fast path (every cache hit
  degraded to three Write syscalls and up to three TCP segments instead of
  one writev), and fasthttp's RequestCtx.IsTLS() on the fall-through (TLS
  misses were keyed and stored under the http|… scheme while the fast path
  looked up https|…, so TLS hits never happened and X-Forwarded-Proto was
  sent as http; visible as a flaky TestTLS_Termination). Both fall-through
  RequestCtx sites and the hit write now unwrap the conn first, restoring
  pre-regression behavior. Separately, hit-duration metrics moved back to
  the precise clock: the 1ms-cached CoarseClock quantized sub-millisecond
  hits to a 0 duration, collapsing bouine_request_duration_seconds' hit
  distribution into its lowest bucket.
- Every buffered miss/invalidating response was written as two Write syscalls
  and two TCP segments (headers, then body) instead of the single writev the
  fall-through path was designed for: the trackedConn connection wrapper
  defeats net.Buffers.WriteTo's writev fast-path type assertion, the same
  class as the hit-path and TLS-detection regressions fixed alongside it, but
  on a code path that only existed in the merged series (the rebase could not
  carry the hit-path unwrap onto it). Beyond the lost syscall saving, clients
  that issue a single read per response could observe header-only responses,
  which is what made the fast-path integration tests fail at a high rate on
  Linux CI after the merge. The fall-through write now goes through the
  unwrapped connection, restoring the single-writev framing.
- A background refresh (refresh-before-expiry) could read the request URL,
  method or Host from memory the connection's read buffer had already been
  reused for: the direct fast-path miss builds zero-copy strings over that
  buffer, and the refresh registry kept them without copying, so the next
  keep-alive request on the same connection raced the refresh fetch (found by
  the race detector in the integration suite). The registry now clones every
  string it retains, so a scheduled refresh always replays the triggering
  request's own bytes.

## [0.9.0] - 2026-12-29

### Added

- Invalidations can be forwarded to Fastly as they already were to
  Cloudflare. A `fastly:` block with `service_id` and an API token
  (`FASTLY_API_TOKEN` or `api_token`) turns it on: purges, bans by
  surrogate key, refreshes and, opt-in, data-plane writes reach the
  Fastly cache. A refresh is a soft purge there. Bans by path or by host
  have no Fastly equivalent and are counted as skipped.

  `GET /v1/cdn/status` lists every configured CDN and
  `POST /v1/cdn/propagate` sends a purge to every one of them. The
  Cloudflare routes keep working. The dashboard shows the status of
  every CDN.

  A URL purge at Fastly is a `PURGE` request sent to the URL itself, up to
  eight at a time, and carries no API token: the token is for the purge
  API alone. A URL purge has to be an `https://` URL, since Fastly purges
  nothing over plain HTTP on a service that forces HTTPS.
- Warn on strong-mode-only options set in eventual or single-node mode.
  Options like `cluster.hop_limit`, `cluster.peer_fetch_concurrency`,
  `cluster.peer_max_conns_per_host`, `cluster.peer_max_idle_conn_duration`,
  `cluster.peer_tcp_fast_open`, `cluster.tls`, and
  `experimental.near_cache.enabled` are silently inert outside strong
  consistency mode — peer fetch never runs, HTTP invalidation fan-out
  never fires, and the near-cache branch lives inside the peer-ask path.
  These now surface as non-fatal config advisories (`Config.Warnings`)
  logged at startup and on config reload, plus matching dashboard
  insights, instead of being silently ignored. The previous one-off
  `hop_limit` log warning in `initCluster` is removed in favour of the
  unified validation path.

### Changed

- **Measured vs 0.8.1 (release A/B, final suite)**: ten interleaved
  5-minute arms at 5,000 req/s, single node, hot-only 512 MiB,
  Cloudflare-shaped traffic (`cache-stress-test`, 2026-12-30; medians of
  five arms per version, every median on a clean arm — the shared node ran
  multi-minute contention episodes hitting either version, identified by
  the bouine pod's CPU signature and confirmed environmental by a
  same-window PGO-profile diagnostic; all arms 100% success, rate held):

  | class (share) | 0.8.1 p50 | 0.9.0 p50 | Δ | 0.8.1 p90 | 0.9.0 p90 |
  |---|---:|---:|---:|---:|---:|
  | deep miss (3.0%) | 1,084µs | 921µs | **−15.0%** | 2,177µs | 1,826µs |
  | short-lived miss (21.6%) | 771µs | 684µs | **−11.3%** | 1,576µs | 1,373µs |
  | revalidation (0.2%) | 1,053µs | 931µs | **−11.6%** | 2,070µs | 1,780µs |
  | hit (53.6%) | 310µs | 304µs | −1.9% | 668µs | 638µs |
  | POST dynamic (21.6%) | 834µs | 860µs | +3.1%* | 1,754µs | 1,759µs |
  | overall | 534µs | 505µs | **−5.4%** | 1,346µs | 1,267µs |

  For the same load bouine uses 5–10% less CPU (1.12–1.14 vs 1.02–1.09
  cores) at a flat memory peak (737–749 MiB), and under the node's
  contention episodes 0.9.0 held latency better than 0.8.1 (episodes
  pushed 0.8.1 arms +15–20% at 1.22–1.33 cores vs 0.9.0's +8–13% at 1.16)
  — the lower CPU demand makes it less CFS-sensitive. \* POST is the one
  class to watch: clean-window pairs read +2–5% at the median with flat
  p90s — the one path this release materially changed for this workload
  (invalidating POSTs fetch through the raw Own-fetch direct path); the
  GET miss and reval classes the direct-path arc targeted are −11 to
  −15%. The arc's reval/variant/HEAD-specific gains hold same-window in
  the PR-level A/Bs: synchronous revalidation p50 −23% / p99 −83% / CPU
  −19% (reval-heavy workload, n≈1.39M revalidations per arm), variant
  miss p50 −12% / overall mean −27%, HEAD miss p99 −90%. Setup note for
  reproducing: a 1-core bouine pod CFS-throttles at this rate; the
  comparison ran with a 2-core limit. Full evidence:
  `cache-stress-test/results/RELEASE-AB-0.8.1-0.9.0-FINAL-20261230.md`.

- Request-side definite bypasses — cookie/UA-gated requests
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
- The code that forwards invalidations to a CDN is shared by every CDN
  and lives under `internal/cdn`; Cloudflare is one provider of it
  (ADR-0089). Three things are visible to operators:

  - The metrics of a CDN are exported once its block is configured. An
    installation without a `cloudflare:` block no longer exports the
    zero-valued `bouine_cloudflare_*` series.
  - A `cloudflare:` block that has a zone or a token but not both is
    reported with one warning at startup. It was skipped silently.
  - A call refused by the circuit breaker is counted as
    `circuit_open` in `bouine_cloudflare_purge_total`. It was counted as
    `network_error`.
  - A block that misses a field is listed by `GET /v1/cdn/status` and the
    dashboard as a provider that is not enabled, instead of vanishing.
  - A batch holds at most 10000 items per kind (`batch.max_pending`); an
    item past that is refused and counted `batch_full`, so a slow CDN
    bounds what piles up behind it.
- Plain single-node GET misses on direct-capable routes are now fetched
  and served on the H1 fast path's parser goroutine, the same single-parse
  treatment request-side bypasses got: the raw pooled fetch replaces the
  fall-through's request rebuild, fasthttp re-parse, and RequestCtx, and the
  response is composed into the fast path's pooled writev with the corrected
  Age header and X-Cache: MISS. A cacheable response is stored through the
  ordinary fill sequence (same buildObject/storeObject/variant-resolver path,
  same TTL/Age/Date computation), directive-refused responses arm the
  unstorable memo, and concurrent misses collapse on the existing inflight
  flight — the fast path only ever leads a flight, never parks as a follower,
  so concurrent arrivals behind a leader fall through to the slow path
  unchanged. Every decline keeps today's path byte-for-byte: routes with
  rewrites, strip_prefix, path rewrite, forwarded, tracing, compression, sync
  CDC, or cluster machinery; hedge pools; HEAD and only-if-cached requests;
  and unservable response shapes (chunked, over-cap, event-stream), which the
  slow path re-fetches.
- Definite bypasses served by the direct bypass path now fetch from the origin
  over a raw pooled HTTP/1.1 connection when the origin pool has a non-hedged
  target: the request head is written once from the pool's buffer, the response
  head is parsed inline with a CL/TE/connection-token scan, and a small
  known-length body is read in one copy. Unsuitable shapes (chunked,
  over-cap, event-stream, duplicate Content-Length, oversized head) decline to
  the fasthttp flow before any body bytes are read, hedge pools fall back to
  the fasthttp client, and a stale pooled connection is retried once on the
  same request. Fetch health, passive-5xx ejection, and per-target metrics are
  recorded identically to the regular fetch path.
- Hot-tier statistics counters (hits, misses, evictions, graceHolds,
  graceSkips) moved from global atomics on `HotStore` into the per-shard
  `shard` struct. Previously every core contended on the same cache line
  on every cache Get, causing a measured 3.3–4.4× parallel slowdown as
  GOMAXPROCS scaled from 1 to 8. With per-shard counters (and the shard
  struct padded to 128 bytes / two cache lines to prevent false sharing
  between adjacent shards), the parallel slowdown drops to 1.9–2.4×.
  At 4 CPUs the parallel Get latency improves from ~161 ns/op to ~66
  ns/op (2.4× faster). Single-threaded latency is unchanged. `Stats()`
  aggregates across shards with lock-free atomic loads. The
  `evictPreferBacked`/`evictPreferNonGraced` signatures lose their
  `*hotStats` parameter since grace-skip counting now lives on the shard
  receiver.
- perf: stream the fall-through response head and stop materializing streamed bodies in the metrics tail

  Miss-path latency fix: the data-plane metrics tail called `len(ctx.Response.Body())` on every fall-through response before the socket write. fasthttp's `Response.Body()` reads the entire body stream into memory, so on the streamed miss path (every cacheable fill, every SSE response, every unbuffered passthrough) the client's first byte waited for the full origin body, and an endless stream (SSE) hung the request forever — zero bytes delivered. The tail now derives the byte count without touching the stream (declared Content-Length for content-length framed fills, 0 for chunked/SSE).

  Two companion fixes restore the streaming the body materialization was silently defeating:

  - The fall-through write now sets `ImmediateHeaderFlush` for streamed responses, so the response head reaches the client at origin-header time instead of batching with the body in fasthttp's write bufio (measured: slow-origin fill TTFB 1.002s → 0.0007s; default-buffered NGINX pays the full 1s on the same shape).
  - `stageBodyStreamWriter` restores the declared Content-Length after `SetBodyStreamWriter` (which resets it to -1/chunked): fills whose length the origin declared keep identity framing instead of silently leaving the proxy as chunked (per-response framing bytes plus a terminator write).

  Measured on the local A/B rig (macOS loopback, raw-TCP closed-loop loadgen, ~40B bodies, alternating legs): SSE through bouine delivers events progressively (previously zero bytes); slow-origin miss TTFB now beats default-buffered NGINX; small-body cacheable-miss p50 is at parity with pure-proxy NGINX (within run-to-run noise, previously consistently +15-20µs behind).

  Also pins `slabHeaderSize` for non-Linux builds so the storage test package typechecks on darwin (pre-existing main breakage that blocked the bench gate on macOS; tests still skip off Linux).
- Miss-path allocations reduced by pooling the transient `streamFetchResult`
  struct across origin fetches. The struct is request-scoped and never stored
  in the cache; all reference fields are nil'd on release before the struct
  returns to the pool, so a reused struct never aliases a released fasthttp
  response, an ended tracing span, or a stored body. `releaseStreamFetch` is
  now idempotent (fields nil'd after release). Also replaces the
  `fmt.Errorf("no fast client configured")` allocation with the `ErrNoFastClient`
  sentinel, and rewrites `headerLookup.GetAll` to use a single `strings.Builder`
  instead of a `[]string` parts slice plus `strings.Join` for multi-value
  headers. Cacheable-miss allocations drop from 16 to 15 allocs/op (~3,210 to
  ~3,046 B/op); the zero-alloc hit path is unchanged.
- Origin-fetch overhead reduced on the always-origin paths (bypass proxies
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
- POST/PUT/DELETE always-origin responses (invalidateAndProxy) are no longer
  full-buffered before delivery: when the origin body length is known
  (Content-Length present), within max_response_bytes, and the response is
  not reusable (no Content-Location), the origin body stream is forwarded
  straight to the client via SetBodyStream — preserving the origin's
  fixed-length Content-Length framing — instead of waiting for the entire
  body, copying it, and re-framing. Time-to-first-byte on large dynamic
  responses drops to the first origin chunk; per-request buffer
  allocation and copy are removed for that shape.
- Slab allocator gains two intermediate size classes, 2 KiB and 128 KiB,
  reducing slab memory overhead by 44.5% on the measured production
  body-size distribution (CF-observed traffic: 70% of bodies are 1 KiB,
  20% are 10 KiB, 9% are 100 KiB, 1% are 1 MiB). Previously a 1 KiB body
  occupied a 4 KiB slot (4x waste) and a 100 KiB body occupied a 256 KiB
  slot (2.56x waste); they now occupy 2 KiB and 128 KiB slots
  respectively. The class lookup changed from O(1) bit manipulation to
  binary search over 9 classes, with no measurable effect on Put or Get
  latency. `bodyCopySizes` (the GetWithBody copy pools) was updated to
  match. Existing slab behavior is unchanged for body sizes that do not
  fall in the new classes.

- The raw pooled direct fetch now carries the request body: the head's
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
- Invalidating requests (POST, PUT, DELETE) and background
  revalidations on direct-capable routes now fetch through the raw pooled
  client, removing the ordinary client's request rebuild and response
  re-parse from both paths. A qualifying invalidating request (declared
  length, body under 64 KiB, origin-form target, no rewrites, forwarded,
  or tracing) writes head and body in one Write on the parser-side
  goroutine and materializes the fetched head and body into the response
  the downstream code already serves — the streaming gate, over-cap 502
  surface, invalidation fan-out, and reusable POST store are unchanged. A
  background revalidation (GET or HEAD) serializes the revalidation
  request the slow path already built, so the conditional fetch is
  faithful by construction, and every unservable shape declines to the
  ordinary re-fetch, which stays safe for an idempotent method. Routes
  with request or response header policies, path rewrites, strip_prefix,
  forwarded, or tracing keep the ordinary client, as do chunked uploads,
  absolute-form targets, hedge pools, and TLS upstreams.
- Synchronous revalidations on direct-capable routes now run on the H1
  fast path's parser goroutine, the direct miss's fetch twin for stale
  objects: the conditional head is serialized from the raw request plus
  the stored object's validators, the raw pooled fetch replaces the slow
  path's request rebuild and response re-parse, and the response serves
  through the fast path's pooled writev — skipping the fall-through's
  RequestCtx construction, request re-parse, and second store lookup.
  Every revalidation remains one origin fetch, exactly the slow path's
  count. A 304 refreshes the stored object through the slow path's own
  merge, drift check, and store — in place when the entry is still the
  object the request read (the anchor identity is the proof the 304's
  confirmation applies to the stored bytes; the body is neither copied
  nor re-allocated), the ordinary Put otherwise, storing safe bytes on
  the fallback — then serves the stored body as REVALIDATED; a full fresh response (a 200, or a 5xx past the
  stale-fallback gate) runs the write-through ctx-free — the same store
  gate with the drift check inside it, the same fill sequence and
  variant resolver, and the direct miss's compose — as a MISS; fetch
  errors and 5xx serve stale exactly where the slow path serves stale
  (the stayin-alive override and the stale-fallback gate), else keep the
  ordinary 502/504 MISS surface. An unservable fetch shape re-fetches
  through the ordinary client inside the revalidation flight, so joined
  followers see a real result; concurrent revalidations collapse on the
  slow path's own flight key, so the fast and slow paths share
  in-flight revalidations of the same key. HEAD, only-if-cached, and
  routes with rewrites, header policies, forwarded, tracing,
  compression, sync CDC, or cluster machinery keep today's revalidate()
  byte-for-byte.
- Review hardening of the direct reval arc: a metadata refresh on a
  store without the in-place capability (the two-tier store) fell back
  to the ordinary Put reading the refreshed object's Body — which on
  the fast path aliases the stored entry's body, slab memory a
  concurrent eviction may have recycled during the revalidation fetch.
  The fallback now stores the safe copy the caller owns (the slow
  path's owned object, the fast path's handed-apart copy); the nil
  safeBody contract — the slow path's owned copy stored as is — is
  pinned by test. The HEAD revalidation's §4.3.5 freshen took the same
  aliased-body Put on every store (storeObject); it now refreshes
  through the same anchor-checked path as the 304, keeping the stored
  body in place on the hot store and storing the safe copy otherwise.
  Both are pinned by end-to-end regressions that evict and overwrite
  the entry's region mid-flight: the fallback stores the bytes the
  lookup read, never the recycled region's current contents — the
  shape that served another object's bytes under this key.

  Also bounds the direct chunked reader's line buffer: a chunk-size or
  trailer line that never terminates now errors as malformed past the
  head cap instead of growing the buffer without bound.
- Variant misses and HEAD exchanges on direct-capable routes now run
  on the H1 fast path's parser goroutine, closing the last two
  fall-through classes of the direct-miss arc.

  A variant miss (a Vary route's resolver present, the requested
  variant absent) fetches through the raw pooled client on the direct
  miss's own core: the flight parks under the variant's lookup key
  exactly like fetchAndStore's byte-handoff flight, the fill re-derives
  the variant store key from the primary key, reserves the variant slot,
  stores the variant, and re-stores the resolver — the same
  store/variant-resolver sequence streamMissBuffered runs. Concurrent
  arrivals for the same variant decline to the slow path, which parks as
  the follower and receives the leader's bytes under the proven-key
  rule. A validator-bearing ADR-0068 resolver first runs the RFC 9111
  §4.3.1 validator-reuse attempt, revalidateResolverMiss's ctx-free
  twin: the fill fetch carries the resolver's entity-tag (a client
  conditional never reaches the fast path, so the union is the stored
  tag alone, exactly the slow path's no-client-conditional shape), and
  a 304 naming the resolver's representation serves the mirror
  variant's body as REVALIDATED without re-storing (RFC 9111 §4.3.4);
  a full response fills through the write-through's own gates with no
  second fetch, and an ambiguous 304 or an error takes the unconditional
  fill leading the flight when free — never a decline, which would
  re-run the spent attempt. Legacy resolvers (pre-ADR-0068 blobs, no
  PairedKey) and every other request shape keep the slow path
  unchanged.

  A HEAD miss fetches as HEAD over the raw client (bodyless by method)
  and serves through the pooled writev with the origin's Content-Length
  forwarded verbatim — the line describes the GET representation
  (RFC 9110 §9.3.2), exactly as the slow path serves it. A HEAD
  exchange never stores (#752) and never arms the unstorable memo; the
  flight is fetchAndStore's own — the fill flight on include-free routes
  (fill followers re-enter the pipeline and never receive the leader's
  bytes), the HEAD-split byte-handoff space on declared-dimensions
  routes.

  A HEAD revalidation revalidates inline on the direct reval's own
  machinery, in the HEAD-split flight space (headRevalKeySuffix): a 304
  refreshes the stored entry in place and serves it bodyless as
  REVALIDATED; a bodyless 200/410 with matching validators freshens the
  stored headers and freshness per RFC 9111 §4.3.5 (freshenFromHead's
  ctx-free twin — the stored body and status stay, the client gets the
  HEAD's own status); any other full response is the bodyless
  write-through, never stored. GET revalidations, only-if-cached, and
  routes with rewrites, header policies, forwarded, tracing,
  compression, sync CDC, or cluster machinery keep today's paths
  byte-for-byte.

  Also fixes two latent raw-direct-fetch defects the conformance
  parity run surfaced. Exotic origin statuses (600-999, e.g.
  cache-tests' 999 "304 Not Generated" sentinel) were treated as a
  malformed response and surfaced a bogus 502: a well-formed head
  outside the non-Own range now declines by a distinct
  ErrDirectFetchExotic — the direct miss and bypass decline to the slow
  path's own fetch, which serves the origin's status line and reason
  phrase verbatim; the synchronous revalidation keeps it as the fetch
  error, where the slow path's >= 500 stale gates own it (exactly the
  pre-direct behavior); an Own fetch (the invalidating POST path, which
  cannot re-issue) parses and serves the exotic status directly. And the
  direct revalidation's declined-shape re-fetch built its request by
  mutating the fasthttp URI object without setting the request line —
  the origin received a blank target and answered its default page,
  which the revalidation then served as a MISS: the re-fetch now carries
  the raw path and query, pinned by regression tests.

### Removed

- Origin-fetch admission control unified into a single pool-level semaphore,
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

### Fixed

- Shutdown cancelled the CDN propagation before flushing it, so every
  pod stop discarded the invalidations that were still waiting: the
  current batch, the calls in flight and the queue of failed purges.
  The propagation now stops accepting invalidations first and then sends
  what it holds within its five-second budget, the batches before the
  queue. What is still not delivered is counted by its error type in
  `bouine_<cdn>_purge_total` and, when `retry` is on, in
  `bouine_<cdn>_dlq_dropped_total`.
- With batching on, a purge the CDN kept refusing was retried without end:
  each retry handed it back to a batch, and a batch that failed put it in
  the queue again as a new item. The item is now retried on its own, and
  the retries a full or open circuit breaker refuses no longer count as
  attempts: the items of an outage wait for the breaker and are sent once
  it lets a call through, then dropped once `retry.max_retries` is
  reached. This also changes the Cloudflare propagation.
- A Cloudflare `batch.max_batch_size` above the number of operations the
  API accepts in one request sent requests the API refused. Batches are
  now split at 100 items, the limit the Cloudflare purge API documents.
- With several Cloudflare API tokens configured, the first rate limit
  that set a token aside deadlocked the goroutine that was purging: the
  rotation callback ran with the token pool locked while it read the
  pool. Every later Cloudflare purge then waited forever.
- The raw direct fetch now reads the final response past interim 1xx heads
  (100/102/103…) instead of serving the interim as final: an interim served
  as final stalls clients waiting for the real response and leaves the parked
  connection one response out of frame, so the next fetch on that connection
  served the previous request's response. A 101 upgrade handshake and interim
  floods (more than 8) decline to the ordinary client, which owns those shapes.
  A response body that stops short of its declared Content-Length is now a
  fetch error (502 upstream error, the ordinary client's behavior) instead of
  a short body framed as complete.
- Requests carrying a bare LF or stray CR inside a header value or the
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
- The three CDN panels of the operations dashboard queried metric names
  that were never exported and stayed empty. They read the exported
  metrics now and cover every configured CDN.
- A purge or a refresh of a URL sent to the admin API, or made from the
  dashboard, reached the page under one scheme only. A cache key starts
  with the scheme the request arrived on, so behind a proxy that
  terminates TLS the page sits under `http` while the URL purged says
  `https`: the purge reported success and the page stayed in the cache.
  An invalidation by URL now reaches the page under both schemes, and a
  batch purge counts a URL as purged once both are.
- The ordinary origin client now heals past a stale pooled connection: when
  the origin reaps an idle keep-alive connection (Node closes idle
  connections after five seconds), an idempotent fetch (GET/HEAD/PUT/DELETE/
  OPTIONS/TRACE) that lands on the dead socket gets one refetch on a cleared
  idle list instead of surfacing ErrConnectionClosed as a 502. The client's
  built-in retries walk the stale idle list LIFO, so without the clear they
  can exhaust themselves on dead sockets. This mirrors the raw direct fetch's
  forced-fresh-dial retry for stale connections.

### Security

- The answer of `POST /v1/config/reload` listed the old and the new value
  of every cold field that changed, tokens and TLS keys included. It now
  names the path alone and shows `<redacted>` in place of the values, as
  the configuration view already did.
- `GET /v1/config` returned the extra Cloudflare API tokens
  (`cloudflare.api_tokens`) in clear, and the dashboard config page
  printed the whole configuration file, admin token and CDN API tokens
  included, whenever they were set in the file. Both surfaces now show a
  copy of the configuration with every secret emptied.

## [0.8.1] - 2026-12-24

### Added

- **Cluster (experimental): a bounded near-cache of peer-fetched objects
  on non-owner nodes (ADR-0088, audit finding F2).** On a 3-node strong
  cluster, 64% of steady-state requests are `HIT/peer`: a full serialize +
  transfer + decode + copy round (two body-sized allocations per request
  across the two nodes) for bytes that are identical on every call.
  Behind `experimental.near_cache.enabled` (default off), non-owners now
  hold a small SIEVE-evicted, byte- and TTL-bounded local copy of peer
  answers for keys that prove popular, and serve it fresh-only at
  local-hit latency. The store holds 32 MiB per node by default
  (`max_bytes`); size it to hold the hot set, because a store that is
  too small copies and evicts objects without end. Bodies larger than
  `max_object_size` (default 2 MiB) are never copied. Measured before this change was rebased, on the
  topology harness (hit-heavy 1000/s, near store 64 MiB / 30 s per node):
  `HIT/near` serves 54–55% of requests, peer RPCs drop 85%, near-hit p50
  matches local-hot p50 (−40% vs the peer hit it replaces), whole-process
  mallocs/req 35.2 → 13.9 (−60%), GC rate −70%, CPU −10–15%, origin
  behavior unchanged. Invalidation rides the existing purge/refresh/ban
  broadcast (purges and refreshes delete near copies, bans evaluate
  inside the near store's Get); admission refuses variants, resolvers,
  empty bodies and anything not fresh; every entry's TTL is bounded by
  `max_ttl` (default 10 s) even without propagation. The feature is
  route-scoped: the `experimental.near_cache.routes` allowlist selects
  which routes get the near branch (empty = nowhere, fail-closed; unknown
  names fail config validation), so identity-bearing funnels whose cache
  key omits request-identity headers stay out of the near population by
  construction. The near store's lazy-ban TTL is capped at `max_ttl` +
  the admission window instead of the main store's 24 h — a ban older
  than that can never bite a near entry, and every broadcast ban lands on
  every node's near store too. Near hits are labeled `source="near"` on
  `bouine_requests_total`/`bouine_response_bytes_total`; admitted copies
  keep the peer answer's owner-side `StoredAt` so ban exemption and the
  served `Age` match the owner's copy; the near lookup only serves keys
  this node does not own (fast path and slow path). New counters:
  `bouine_near_cache_{hits,admissions,invalidations}_total`.

## [0.8.0] - 2026-12-24

### Changed

- The Go SDK for the admin API moved from `pkg/bouineapi` to
  `pkg/client`. A program that imports it changes the import line to
  `github.com/bouine-cache/bouine/pkg/client` and writes `client.Client`
  where it wrote `bouineapi.Client`. The names of the types and methods
  are the same. Errors returned by the SDK now start with `client:`
  instead of `bouineapi:`.

### Removed

- Removed the retired experimental.h1_fast_path and
  experimental.h1_fast_peer_path config keys (ADR-0069). Both have been
  inert since the H1 fast path became the default path; configs that
  still set either key now fail strict parsing with an unknown-field
  error instead of loading with a startup warning. Drop the keys from
  the config file to migrate.

### Fixed

- `bouine config diff` no longer prints rows whose path is `-`.
  Those rows compared the config loader's warnings, a field excluded
  from serialization, and appeared whenever one side of the comparison
  carried warnings (a file using deprecated keys, for example). They
  named no configuration key and could not be mapped to a setting.
  Fields excluded from serialization are now left out of the diff, as
  the diff engine always documented.

  A hot reload (`bouine config reload` or `POST /v1/config/reload`)
  compares the running config with the reloaded file with the same
  engine. Its report no longer lists such a row under
  `needs_restart`.
- `bouine config set` and `bouine config reload` sent the admin token and
  the change over plain HTTP to any server, including a server outside the
  loopback interface, where `purge`, `ban` and `refresh` refuse to. Both now
  refuse such a write unless the remote sets `allow-insecure: true`.
  `config set --dry-run` is refused as well, because it sends the token. A
  server named with `--server` or `BOUINE_SERVER` cannot set `allow-insecure`;
  reach it over `https://` or as a `kube://` remote.
- A malformed `GOMEMLIMIT` no longer reaches the container. The Helm chart
  schema rejects any value the Go runtime would refuse at process start,
  such as the fractional `1.8GiB`, and accepts only an integer byte count
  with an optional `KiB`/`MiB`/`GiB`/`TiB` (or decimal `KB`/…/`TB`) suffix,
  `off`, or empty. Such a value used to abort the process inside the Go
  runtime before `main`, so bouine could neither validate nor log it: the
  pod crash-looped with the runtime's raw stderr trace, which collectors
  tag as `info`. The chart's `PrometheusRule` now also ships a
  `BouineCrashLooping` alert so a restart loop is caught as a critical
  condition instead of depending on log severity.
- With `storage.hot_mmap_slab` enabled, a cache hit no longer rebuilds the
  response head or allocates. Eviction recycles slab memory while a hit may
  still be reading it, so the hot store serves every hit a copy of a
  slab-allocated body. That copy used to come in a new object on each hit,
  and each of those objects computed the response head for itself and
  dropped it: six allocations per hit. The store now hands the copy to the
  fast path and to the full handler apart from the stored object, so the
  head is composed once per object and second and then reused, as it is
  without the slab. The copy comes from a pool of size classes, and the hit
  hands it back once the body is written. Bodies the slab cannot place
  (above its largest size class, or in a full size class) stay on the Go
  heap and are served as they are, without a copy. On a platform without
  slab support (any non-Linux build, such as a developer machine) the
  option has no effect and hits serve the stored object as they do with the
  option off.
- A named remote whose `token-env` variable is not set was used without a
  token, so the daemon answered with an authorization error that said
  nothing about the cause. The command now stops before it contacts any
  remote and names the variable to set.
- The cache key's query-parameter strip rules (`dedup` and
  `strip_empty`) are now decided per parameter name on every key
  builder, and the two rules now compose as strip-empty-then-dedup on
  both branches. Previously the raw zero-allocation branch decided per
  occurrence, so with both rules set the same logical request keyed
  differently depending on unrelated bytes elsewhere in the query:
  `?a=&a=1` kept `a=1` when the raw branch ran and dropped the name
  entirely on the decoded branch. Both branches now compose the
  per-name rules in one order — strip-empty drops empty values first,
  dedup keeps the first surviving value — so `?a=&a=1` keys as `a=1` everywhere: a cache key can no longer
  conflate a request that carries a non-empty parameter value with one
  that does not. The raw branch stays the zero-allocation fast form: it
  still declines to the decoded branch on percent-encoded or oversized
  queries. Operators with both `dedup` and `strip_empty` set on the
  same route will see cache keys change for the affected spellings
  (first occurrence of a name carries an empty value): those keys were
  unstable by branch before, and the decoded spelling now keeps the
  non-empty value — one-time churn that removes both the fragmentation
  and the cross-query key collision.
- `bouine refresh` accepted a URL and `--surrogate-key` together and
  refreshed the key, although its help text says that exactly one of
  the two must be given. It now refuses the combination with an error.
- `bouine refresh` crashed when the daemon rejected the request or
  could not answer it, for example with an unauthorized error. It now
  reports that error, as `purge` and `ban` do.
- `allow-insecure: true` in the remotes file had no effect: a write to a
  remote outside the loopback interface over plain HTTP was always
  refused. The setting is now honored, so a remote that opts in can be
  written to over plain HTTP.
- Fixed the embedded-schema sync/check targets and the pre-commit hook
  file filter to follow values.schema.json to its new home in the config
  command package; local commits were failing the schema gate after the
  CLI reorganization moved the embedded directory.
- `status`, `config`, `keys`, `explain` and `cluster peers` ignored
  `--remote` and `--selector`. They used `--server`, the environment
  variables or the file's current remote instead, so a command could report
  on, or change, a server other than the one it named. These commands now
  use the remote named with `--remote`. With `--selector`, a command uses
  the remote the selector matches and refuses when the selector matches
  several, listing them. Giving `--server` together with `--remote` or
  `--selector` on the same command is now an error.

  `--server` now takes the same addresses for these commands as it does for
  `purge`, `ban` and `refresh`: a `host:port`, an `http://` or `https://` URL,
  or a `kube://` address. A daemon reached through a `kube://` remote now gets
  the version check that those commands and `version` apply: a daemon that
  predates the proxy support is refused with an error that says so.
- On a terminal, an error message with more than one line lost the
  indentation of its first detail line. The detail block now keeps the
  indentation the message was written with.
- `bouine version` ignored `--format json` and always printed text. It
  now prints one JSON document in that format. The CLI's own version is
  under `cli`. When a remote is selected, each remote has an entry under
  `daemons` with the daemon's version, the node that answered and the
  version of every peer. A peer whose version differs from the daemon's
  is marked `mismatch`.

## [0.7.6] - 2026-12-14

### Changed

- Go toolchain bumped from 1.27.4 to 1.27.5 (`go.mod`, `GO_VERSION` in the
  ci/nightly/release workflows, `GO_VERSION_STAMP` in the prek hook config).
  1.27.5 carries security fixes to `encoding/json`, `encoding/json/v2`,
  `mime`, `mime/multipart`, and `net/http`, plus bug fixes to the runtime,
  `crypto/tls`, `encoding/json`, `net`, `net/http`, and `time`. The
  container build image is bumped separately by Dependabot.

### Fixed

- A background refresh, a background revalidation, or a synchronous
  revalidation no longer takes a foreground origin-fetch slot when one
  happens to be free. The old acquisition bypassed the fetch semaphore
  when it was full, so it bounded nothing — but when a slot was free it
  could be the last one, making a concurrent cache miss park for
  fetch_wait_timeout and then shed with 503 while the taking fetch never
  needed the slot. Background fetches remain bounded by their own pools
  (the revalidation, refresh, and rewarm semaphores), and the fetch
  budget's documentation now states which fetch classes hold slots.
- Write-to-owner now delivers objects larger than 1 MiB to the key's
  owner. The peer-put RPC rides the admin server, whose request-body cap
  for admin endpoints (`admin.max_body_bytes`, default 1 MiB) silently
  413'd every peer put above that — a non-owner that fetched a large
  object from origin never delivered it, the owner re-fetched from origin
  on every request, and nothing fired to reveal it. The peer-put path is
  now exempt from the admin body cap and bounded instead by the cluster
  wire limit (64 MiB, the same ceiling the fetch side decodes under), and
  a node asked to put an object too large for the wire skips the RPC
  before sending, counts `bouine_peer_put_oversize_total`, and warns in
  the logs with the object's size and the ceiling — the skip is
  deterministic, unlike transient put errors, which stay at debug level.
  Other admin endpoints keep the 1 MiB cap, and the single-event
  invalidation handlers keep their own limits.

## [0.7.5] - 2026-12-05

### Fixed

- Cloudflare propagation no longer drops bans that could have been
  partially mapped. A compound ban (`host_regex` AND `path_regex`)
  where one side is mappable now still forwards the mappable side to
  Cloudflare (the unmappable side is counted in
  `bouine_cloudflare_purge_skipped_total` as before) — previously the
  whole propagation was dropped when either side used an unmappable
  regex. Anchored path bans ending in `.*` (e.g. `^/api/v1/.*`, the
  common spelling of "this prefix and everything below it") now map
  to the equivalent Cloudflare prefix purge instead of being skipped
  as "contains metacharacters"; the unanchored spelling stays
  skipped, because the ban engine matches it by search (it also bans
  `/x/api/y`) and a prefix purge would silently under-cover it.
  Failed compound bans also land in the retry queue per kind (prefix
  and host items are both re-sent; previously only tags were
  re-queued and the rest were lost). Items enqueued after the retry
  queue closes during shutdown are now dropped and counted in
  `bouine_cloudflare_dlq_dropped_total` instead of parking as
  pending depth the dead worker would never drain.
- A `POST`, `PUT` or `DELETE` request whose target URL cannot be parsed
  crashed the whole process when the origin answered it with a `Location`
  or `Content-Location` header, as a redirect does. Any client could send
  such a request. The response is now proxied as usual.

- A response to a `POST`, `PUT` or any other non-GET request is no longer
  stored under the URL's GET cache key merely because it carries a
  `Content-Location` header. Any client could POST to a URL and have the
  status and body it received served to every later visitor of that URL,
  even when the origin marked the response `no-store` or `private`. The
  response now has to satisfy RFC 7231 §9.3.3 before it is stored: a
  `200` to a `POST`, cacheable by its own directives, with explicit
  freshness, whose `Content-Location` names the request URL. It is also
  skipped when its body exceeds `max_object_size` or the request carries
  `Cache-Control: no-store`.
- `listen.read_timeout` now also bounds reading a request body on the H1
  fast path, which is the default. The body was read with no deadline and
  no size limit: a request declaring a 1 GiB `Content-Length` made bouine
  allocate 1 GiB before any body arrived, and a client that never
  finished sending held its connection open indefinitely.
- A partial response (`206`) fetched for a `Range` request is no longer
  served to clients that did not ask for it. Any client could send a
  `Range` request for a cacheable file and have the truncated response
  served to every later visitor of that URL, including as a stale
  fallback while the origin was failing. A stored `206` is now served
  only to a request that repeats the `Range` that fetched it
  (RFC 9111 §3.3). Every other request, and any concurrent request
  sharing the same origin fetch, is answered as if the partial were not
  stored.
- The admin status and explain reads no longer race with the server
  reusing their request when a peer query runs into its deadline. The
  race detector reported it under load while the cluster status view was
  being read.
- A node no longer crashes at startup when a peer's first membership
  exchange lands in the instant between its gossip listener opening and
  the node registering that listener. Siblings that boot together (a
  StatefulSet start, the integration suite) hit it now and then, and the
  process went down before it had served a request. The exchange is now
  skipped and repeated by the next one.

### Added

- Data-plane write invalidations can now propagate to the Cloudflare
  edge. A successful POST/PUT/DELETE through a cached route (RFC 9111
  §4.4) already invalidated bouine and its cluster peers but left the
  downstream CDN serving stale content until its own edge TTL expired —
  the CDN in front of bouine is exactly where users notice. Enable with
  `cloudflare.propagate.writes` (off by default: every authenticated
  origin write triggers a purge, so `cloudflare.batch` is recommended
  alongside it under write-heavy traffic; a startup warning fires when
  the flag is on and batching is not). The invalidated URLs are the
  request's own URL plus each `Location`/`Content-Location` target on
  the request's own host; cross-host targets (payment checkouts, OAuth
  redirects) are still purged locally but never forwarded, since the
  CDN purge for them would target a different zone and only produce
  API errors. Cloudflare's default cache key uses the scheme of its own
  connection to the origin, which matches the connection bouine sees
  when Cloudflare connects directly; when a TLS-terminating proxy sits
  between Cloudflare and bouine, pin the scheme with the new
  `cloudflare.propagate.url_scheme` (`auto` by default, or `http` /
  `https`), or every write purge silently misses the CDN cache key.
  Propagation is always asynchronous — it never blocks the proxied
  response, even when `async: false` (that flag governs only admin API
  responses) — and rides the same batching, circuit-breaker, and retry
  pipeline as admin purges.
- `listen.max_request_body` (default 4 MiB) caps the body of one
  request on the data-plane listeners. A larger request is answered with
  `413 Content Too Large`. The default is small on purpose: a request
  that only declares a body within the cap has that much memory
  allocated before any body arrives. Raise the cap for upload endpoints.

## [0.7.4] - 2026-12-03

### Fixed

- Revalidation no longer corrupts the stored `Content-Type` to
  `text/plain`. fasthttp fabricates `Content-Type: text/plain;
  charset=utf-8` when parsing a response that carried none — its
  serving-side wire default — and a revalidation 304 never carries a
  `Content-Type` (RFC 9110 §15.4.5 omits representation metadata). The
  fabricated value defeated the 304-merge presence guard and overwrote
  the stored `Content-Type` on every conditional revalidation, so
  browsers rendered revalidated HTML pages as plain text — and every
  hard refresh (request `Cache-Control: no-cache`) re-corrupted the
  object, so repeated refreshes never healed. Origin-fetch conversions
  now suppress the fabricated default, so caches store and merge only
  headers the origin actually sent.

## [0.7.3] - 2026-12-02

### Fixed

- `bouine init` verification failures are now diagnosable and the write
  confirmation no longer lies (#967 follow-up):
  - the per-remote reason prints (raw error plus a cause/remedy hint,
    e.g. "connection refused (cannot reach the daemon, is it running?)")
    before the refusal or the "write anyway?" question, instead of a bare
    "1 of 1 remotes failed verification";
  - the per-remote report prints to stdout on the refusal path too
    (honoring `--format`), so `--format json` consumers keep a parseable
    payload on exit code 4 instead of prose on stderr only;
  - interactively answering "Yes, write anyway" now actually writes;
    previously the flag check overrode the confirmation and told a TTY
    user to "use --force". The hint stays non-interactive-only;
  - a failed cluster-peers smoke test on a verified remote no longer
    prints plain `OK` in the text report.
- `kube://` remotes: the kube transport now registers the apimachinery
  meta types, so the API server's JSON error bodies decode. RBAC denials
  surface as `services "bouine:9000" is forbidden: ...` instead of the
  useless `unknown`, service-not-found 404s name the Service, and
  `?node=1`-style SDK query parameters no longer leak into error strings
  (kube transport and SDK wraps).
- The kube-proxy version gate distinguishes an unparseable daemon version
  (`daemon version "pre-bouine-2025" not recognized`) from a genuinely
  too-old one, and a missing token file reports `token file /path is
  missing` instead of duplicating "stat" and the path.
- `bouine init` discovered `kube://` remotes from the kubeconfig file chosen
  in the interactive flow (or passed to `--kubeconfig`), but verification and
  every later admin command resolved the pinned context against the
  *default* kubeconfig (`$KUBECONFIG`, then `~/.kube/config`) instead — so
  a remote discovered from a custom file failed verification with an
  unexplained "1 of 1 remotes failed verification" and could never be
  reached afterwards. Remotes discovered from a non-default kubeconfig now
  pin the file in the remotes entry (`kubeconfig:`) and the kube transport
  resolves against it; a failed context pin names the kubeconfig that was
  actually searched (#967).
- A current-remote that exists but cannot be used (unresolvable token
  reference, unusable kube:// transport) is now an error in every admin
  command instead of a silent fall-back to the local daemon, which would
  query the wrong deployment; and a manual `--server` re-init of an
  existing remote keeps its pinned kubeconfig context/file instead of
  silently dropping them (a server change still drops them: pins of the
  old cluster would be wrong).

### Changed

- CLI fatal errors (unknown command, bad flags, failed runs) are now
  rendered as a styled, human-readable block on an interactive terminal:
  a bold red `✖` mark (cargo-style — the severity is carried by the
  mark alone, the message is bold in the default foreground), Cobra's
  "Did you mean this?" suggestions realigned to spaces, and a dim
  `Run 'bouine --help' for usage.` hint on usage-class errors.
  Non-terminal stderr (pipes, files, log shippers) keeps the single
  structured JSON line, byte-compatible with the previous format, and
  exit codes (#967) are unchanged; colors degrade with `NO_COLOR` and
  terminal capability.

## [0.7.2] - 2026-12-01

### Added

- Read-only admin subcommands now target the cluster by default, so they are
  deterministic behind a load-balanced admin Service (`kube://` remotes),
  where the answering pod is arbitrary (#971); `--node` opts out to the
  answering node only:
  - `bouine explain <url>` (default) is the owner-targeted read: in strong
    cluster mode a non-owner answering node forwards to the ring owner over
    the new token-exempt peer RPC `GET /v1/peer/explain?url=...` (older peers
    answer non-200 — 401 on a token-protected peer — and the caller falls
    back to local, marked `partial`); the forwarding is a no-op when the
    answering node is the owner, and `GET /v1/explain?url=...` exposes it
    server-side while `node=1` serves the local document. In eventual mode
    there is no storage-affine owner, so the default there is the local
    document, complete and node-attributed (never `partial`). Explain
    documents name the node that produced them (`cluster.node`) and text
    output leads with a `node:` attribution header.
  - `bouine keys top|recent` (default) merge every peer's URL ring from one
    `/v1/peer/metrics` fan-out (the per-peer payload now carries the
    stale/revalidated/bypass/lastSeen columns and cumulative store stats);
    peers that did not answer live are listed and mark the result `partial`.
  - `bouine status` (default) aggregates peer stats in one peer-metrics
    round-trip and gains a `cache_cluster` section summing the cumulative
    store stats across peers (the local `cache` section is unchanged; on a
    standalone node the self-only aggregate is omitted; ring-window counters
    are not mixed in); stale or store-stats-less peers mark it `partial`.
  - `bouine version` prints the answering node (`/version` now reports
    `node`) and every peer's gossiped daemon version, warning on mismatch
    during a rolling upgrade.
  - `bouine keys find|top|recent` print the answering node name.

### Changed

- **Migration note:** `bouine status` now aggregates peer stats by default
  (#971); `--node` gives the old node-local report, and `GET /v1/status`
  takes `node=1` instead of `cluster=1` (the endpoint is Unstable). The
  released `--cluster` CLI flag (#813) still parses as a deprecated no-op
  for one release, so scripts using `status --cluster` keep working and
  now get the default cluster view. Same inversion for the #971 additions:
  `explain` and `keys top|recent` are cluster-targeted by default with
  `--node` as the node-local opt-out. Go SDK (pkg/bouineapi, Unstable):
  `Client.Status`, `Client.Explain`, `Client.KeysTop`, and
  `Client.KeysRecent` now take `node bool` (true = node-local) instead of
  `cluster`/`peer bool` — the boolean polarity is inverted, so SDK
  consumers passing `true` must flip the meaning.
- `bouine init`: the per-remote credential step now asks "How should
  bouine authenticate to this remote?" with four choices that state the
  consequence: environment variable (default `BOUINE_TOKEN_<NAME>`),
  paste a token now (written to a 0600 file, default
  `~/.config/bouine/<name>.token`, confirmed before overwriting), use an
  existing token file (path only, nothing written), or no token. The
  pasted-token input stays echo-off and the JSON report still names only
  the credential source, never the value (#972, fc960930).

## [0.7.1] - 2026-12-01

### Changed

- **Migration note:** the CLI remotes/config file is renamed `remotes.yaml`
  → `config.yaml` (default `~/.config/bouine/config.yaml`, overridable with
  `--config-file` / `$BOUINE_CONFIG_FILE`; if `config.yaml` is absent but
  `remotes.yaml` exists, the old file is still read). When `--server` /
  `$BOUINE_SERVER` is not set, admin subcommands now default to the config
  file's `current-remote` (including `kube://` servers) instead of always
  falling back to `127.0.0.1:9000`; the `127.0.0.1:9000` fallback still
  applies when there is no config file or no `current-remote`, and an
  explicit `--server` still wins (#962, b1bbebd1).

### Fixed

- A 304 revalidation that omits `Content-Type` no longer clobbers the stored
  value: Content-Type is representation metadata (RFC 9111 §3.2) and is only
  replaced when the 304 actually carries it. Previously a revalidated HTML
  object could lose its stored Content-Type and be served as `text/plain`,
  rendering the source instead of the page (#969, 695349a7).
- `kube://` remotes: the kube-proxy REST client now sets
  GroupVersion/APIPath/serializer so the transport builds (#961, 59d6b925);
  the query string is split off before `AbsPath` and passed via `Param()`
  so a `?url=...` suffix is no longer mangled into the path (e70997fb);
  semver pre-release suffixes (`0.8.0-rc1`) now pass the version gate while
  unversioned prerelease tags still fail closed (741f752f).
- fasthttp bumped from v1.79.0 to v1.81.0 (b269f87a); golang Docker base
  image tag refreshed (8ed432c7); anchore/sbom-action 0.24.3 → 0.24.4
  (30018e3c).

### Added

- `kube://` remotes now authenticate end-to-end: the CLI sends the admin
  bearer token in `X-Forwarded-Authorization` (the API server owns and
  strips `Authorization` on the services/proxy subresource), and the
  daemon accepts that header only from peers listed in the new
  `admin.proxy_peer_cidrs` config field (empty by default, so the header
  is never trusted unless configured; validated as IP/CIDR list). The
  Helm chart defaults it to `networkPolicy.adminApiServerCIDRs` when set.
- `bouine version` now prints the CLI version and, when a remote is
  selected (`--remote`/`-l`/current-remote), also queries the daemon's
  `/version` so CLI-vs-daemon skew is visible.
- `bouine init` names discovered remotes after the kubeconfig file stem
  (`kubeconfig-innerspace.yaml` -> `innerspace`) instead of the bare
  context name, and `--name` without `--server` now renames scanned
  candidates instead of being ignored.
- `--server` can now be combined with `--remote`/`-l` as an extra
  ad-hoc target in the fan-out (previously rejected as a conflict).
- `bouine init` (alias `onboard`, issue #967): guided, agent-safe
  onboarding of the remotes file. Interactive mode (huh forms,
  ADR-0078) asks whether to read a kubeconfig — a picker whose third
  row is the kubeconfig path, directly editable inline with a blinking
  cursor — then multi-selects which contexts to scan (all preselected),
  discovers bouine Services and proposes `kube://<ns>/<svc>:<port>`
  remotes, asks per-remote details, verifies each remote (`/version` +
  authenticated `/v1/status`) before a confirm-before-write, then
  smoke-tests with `cluster peers`. SIGINT/SIGTERM/esc cancel at any
  point with nothing written. Non-interactive mode
  (`--non-interactive`, any init flag, or no TTY) is
  flags/`BOUINE_INIT_*` env only, never prompts, emits `--format json`
  without secrets, and uses semantic exit codes (0/2/4/5/64/130).
  Writes are atomic (flock, validation, 0600 temp + fsync + rename,
  `.bak` backup); re-runs upsert by name.
- `kube://` remotes accept an optional `context: <name>` field pinning the
  API-server hop to that kubeconfig context at request time, so
  `bouine --remote <name>` no longer depends on `kubectl config
  current-context` (issue #967).

## [0.7.0] - 2026-11-28

### Added

- CLI named remotes and multi-target fan-out (issue #953, ADR-0076):
  a user-scoped remotes file (`--remotes-file`, `$BOUINE_REMOTES_FILE`,
  `~/.config/bouine/remotes.yaml`) names deployments with per-remote
  credentials (`token-env` / 0600 `token-file`) and labels;
  `purge`/`ban`/`refresh` accept `--remote NAME` or `-l/--selector k=v,...`
  and fan out sequentially with per-remote results and a truthful exit
  code; `--dry-run` prints the plan; `bouine remote [use|delete]` manages
  the file. Remotes may use `kube://<ns>/<svc>:<port>` to reach the admin
  API through the Kubernetes API-server `services/proxy` subresource
  (ADR-0077) instead of `kubectl port-forward`; the daemon strips one
  leading `/proxy` path segment on the admin listener.
- Hot config reload phase 2 (behind `experimental.config_reload`,
  default off): the route table and upstream pool targets now swap
  live, in one atomic snapshot, behind a single atomic pointer on the
  engine — the data plane does one atomic load per request and the hit
  path stays zero-allocation. Pool target lists swap under the pool
  lock with unchanged addresses keeping their health state; pools added
  by a reload start their probe/reaper goroutines at swap and removed
  pools are closed; changed routes get rebuilt handlers (closed at
  swap, unchanged routes keep theirs). In a strong-mode cluster the
  reload fans out to every live peer (`POST /v1/peer/config/reload`,
  admin token) with a generation counter plus the SHA-256 of the
  resolved config and collects per-peer acks; cache-key-form changes
  are gated on every live peer acking (`applied_all` vs
  `applied_local_only`), `${VAR}` divergence between peers is reported
  as `stale_config`, and rejoining peers are caught up via a push on
  join, with a `config_gen` status field for a generation-skew alert
  (#951, ADR-0075). `POST /v1/config/reload` and `bouine config reload`
  now only reload the daemon's boot config file: a differing `path` /
  `--file` is rejected with 400 (#951 decision 5).
- Opt-in per-route fill-path edge compression (`cache.compression`,
  ADR-0075): on a cacheable miss whose origin response is identity-encoded
  and eligible, bouine compresses the body (gzip/zstd/br, latency-tuned
  levels) to the negotiated `Accept-Encoding` bucket and stores that
  variant. Bodies up to `max_size` (default and hard cap 1 MiB) are
  compressed in streaming chunks; the cache-hit path is unchanged
  (allocs/op == 0, existing gate budgets untouched). Never compresses
  client-state, authorized, SSE, or disallowed content-type responses.
  Cacheable fills on compression-enabled routes are stamped
  `Vary: Accept-Encoding` (even when the origin sends no Vary), so each
  AE bucket gets its own variant and identity clients never receive
  encoded bytes. `compression.enabled` + `key.verbatim_encoding: true`
  is rejected by validation.

### Changed

- **Migration note:** `config.Validate` now requires a unique
  effective route identity (explicit `name`, else derived name plus
  full match predicate). Configs with colliding derived route names,
  which previously merged silently into one Prometheus `route` label,
  now fail validation — rename one of the routes (#951 decision 12).
- Config validation now emits non-fatal warnings (`Config.Warnings`,
  surfaced by `bouine serve`, `bouine config validate`, and config reload
  logs): a `stayin_alive` route whose origin pool has neither
  `health.passive.consecutive_5xx` nor an active health check gets a
  warning, because without an ejection signal the ADR-0051 reaper grace
  gate can never engage and stale serving during an outage is capped at
  TTL+SWR+SIE instead of indefinitely. The dashboard raises the matching
  `cache-stayinalive-no-health-signal` insight (#933).
- `route_defaults.cache.stayin_alive` is now a real mergeable default
  (#934): routes that do not set `stayin_alive` themselves inherit the
  default; a route key that is present (true or false) always wins.
  Presence is tracked through YAML decode (`RouteCache.UnmarshalYAML`),
  and strict known-fields checking on `routes[*].cache` is preserved.
- End-to-end test wiring the stayin_alive layers together (handler +
  hot store grace gate + real origin pool passive health): an entry
  aged past `TTL+SWR+SIE` survives the reaper while the pool has no
  healthy target and still serves stale, is collected once the pool
  recovers, and is reaped on schedule when the pool has no health
  signal (#936). `HotStore.ReapForTest` drives a synchronous reaper
  pass for this.
- Two dashboard insights turn the runbook-54 grace-hold procedures into
  automatic signals (#937): `cache-grace-holds-stale-ejection` (grace
  holds while every stayin_alive pool target is healthy — a stale
  ejection) and `cache-grace-holds-no-ejection` (grace holds with no
  ejected target — missing health signal or elapsed `eject_for` while
  the origin is still down).
- `stayin_alive` now appears in `examples/ecommerce/config.yaml` on the
  product pages route, with a comment tying it to the pool's health
  config prerequisite (#940).
- The `stayin_alive` godoc and `docs/runbook/54-origin-ejection.md`
  now document the two caveats: targets boot healthy (cold-start
  window before the first ejection), and soft purge hard-deletes
  entries with `swr=0`+`sie=0` even on stayin_alive routes (#938).
- The Info-level "stayin-alive: serving stale" logs are now sampled per
  route (first event, then 1-in-1024 via a single atomic counter, zero
  allocations on the serve path, #935). Stale-serve volume remains fully
  observable through `X-Cache: STALE` access logs and the
  `cache_result="STALE"` metric.
- `Pool.HasHealthyTarget` is now a single atomic load: the pool caches
  "any healthy target" (`anyHealthy`), recomputed under the pool mutex
  on every health transition (passive eject, probe eject/restore,
  MarkHealthy, eject_for reaper) instead of RLock + per-target scan per
  call. This removes lock-held CPU from the TTL reaper's stayin_alive
  grace gate, which calls it per held entry per 30 s pass under the
  shard write lock (#939).
- Hot-tier SIEVE capacity eviction now prefers evicting non-graced
  entries over `stayin_alive` (`KeepGrace`) ones in hot-only shards:
  graced victims are skipped up to `maxEvictSkips` (4) probes per
  eviction, then plain SIEVE resumes, so bounded resources still win
  (#947). Skips are counted in `api.Stats.GraceEvictSkips` and exported
  as `bouine_hot_store_grace_evict_skips_total`. ADR-0051 amended.

## [0.6.7] - 2026-11-20

### Fixed

- Background refreshes (`refresh_before_expiry`) now carry the triggering
  client's Host header and TLS flag (da5ad016). The refresh registry stored
  only the origin-form URL, so the replayed fetch presented an empty Host and
  the pool dial's absolute-URI rewrite made fasthttp refill it from the pool
  target, silently bypassing `connect.preserve_host` on every background
  refresh, and advertising `x-forwarded-proto: http` for HTTPS clients
  (2026-11-19 production incident: an origin that derives its behaviour from
  the request Host header received the internal pool hostname instead and
  returned 500s to clients).
- fasthttp bumped from v1.78.0 to v1.79.0, pulling the transitive
  klauspost/compress v1.20.3 → v1.20.4 update (96be62f3).
- Background refreshes (`refresh_before_expiry`) now carry the
  triggering client's Host header and TLS flag. The refresh registry
  stored only the origin-form URL, so the replayed fetch presented an
  empty Host and the pool dial's absolute-URI rewrite made fasthttp
  refill it from the pool target — silently bypassing
  `connect.preserve_host` on every background refresh, and advertising
  `x-forwarded-proto: http` for HTTPS clients (2026-11-19 production
  incident: an origin that derives its behaviour from the request Host
  header received the internal pool hostname instead and returned 500s
  to clients; the config change that exposed the bug was reverted
  pending this fix).
  Default (non-preserve-host) pools keep sending the pool target,
  byte-for-byte what the equivalent foreground fetch sends.

## [0.6.6] - 2026-11-17

### Changed

- Go toolchain bumped from 1.27.3 to 1.27.4 (`go.mod`, `GO_VERSION` in
  ci/nightly/release workflows, `GO_VERSION_STAMP` in the prek hook
  config). 1.27.4 fixes GO-2026-6859 (CVE-2026-97054), an HTTP/1 server
  crash from an unsynchronized `Connection: close` set by
  `MaxBytesReader` racing a handler-set header; `govulncheck` now
  reports zero findings.

### Added

- `POST /v1/refresh` now also accepts `{"surrogate_key": "..."}` to
  soft-purge every cached object carrying a surrogate tag
  (Surrogate-Key / Cache-Tag / X-Cache-Tags), returning
  `{"status":"refreshed","count":N}`. In a cluster the tag fans out as a
  single event per peer (`/v1/peer/refresh/surrogate`, new gossip frame
  kind) and each peer refreshes only what it holds; Cloudflare
  propagation issues a PurgeByTags when `propagate.refresh` is on. The
  URL form is unchanged. `count` is the number of locally stored keys
  actually soft-purged (keys evicted between resolution and purge are
  not counted); it is a lower bound when the per-call cap binds.
  `bouine refresh --surrogate-key <tag>` and
  `Client.RefreshSurrogate` are the CLI/SDK entry points. The hot-tier
  surrogate reverse index tombstones any tag exceeding 64k keys and
  serves it by scan instead, so a runaway tag cannot make refreshes
  silently partial.

## [0.6.5] - 2026-11-03

### Added

- `cache.enabled: false` is now honored on proxied (pool) routes
  (ADR-0074): the route becomes a pure reverse proxy — every safe-method
  request takes the BYPASS path decided once at boot (no store lookup,
  no store write, no peer RPC, no in-flight sharing), with
  `X-Cache: BYPASS`, the route's policies still applied, and origin
  freshness headers forwarded untouched. Defaults unchanged: `enabled`
  unset or `true` keeps today's behavior on both route kinds. Storage-side
  cache knobs are now rejected as dead config on a disabled route, and the
  `route_defaults` merges for `bypass_on_user_agent` / `key.cookie_values`
  skip disabled routes.

### Fixed

- Active health probes no longer reuse pooled keep-alive connections:
  each probe now sends `Connection: close` and dials fresh. A probe
  connection is idle for a full `health.active.interval` between probes,
  and origins that close idle keep-alives earlier turned that reuse into
  a connection reset on the next probe (#912).
- Active probe failures are now excused while any probe succeeded within
  2x `health.active.interval`, mirroring the passive 5xx success-window
  gate (#839): against a multi-endpoint target (Kubernetes Service VIP,
  one random pod per probe connection) a minority of sick pods no longer
  ejects the whole target after `unhealthy_threshold` (#914).
- When every pool target is ejected, the pool now falls back to
  round-robin over all targets instead of an instant `502 no healthy
  upstream`: a truly dead origin still fails the fetch and records
  passive errors, while a Service VIP keeps routing to its ready pods
  (#914).

## [0.6.4] - 2026-11-02

### Changed

- Cut per-request and per-connection syscall counts on the Linux data
  plane (measured with strace under load): the hot-path clock switched
  from `clock_gettime(CLOCK_REALTIME_COARSE)` — not vDSO-serviced, so
  every read trapped (3 syscalls per fast-path hit, 5 per miss, 15% of
  total CPU at 396k hits/s) — to vDSO-backed `time.Now`; accepted
  connections no longer pay 7 redundant setsockopt (Go's runtime
  already sets TCP_NODELAY and TCP keep-alive defaults at accept).
  Totals per hit request: 11.5 → ~8 syscalls; per accepted connection
  on a connection-churn workload: 39 → 26. Behavior note: kernel-level
  TCP keep-alive probes on client connections are now off (matching
  NGINX's default, `so_keepalive` unset); dead peers are reaped by the
  h1parser's idle read deadline (`listen.idle_timeout`) instead.
- Raised three built-in defaults to give high-concurrency and
  high-Vary-cardinality deployments more headroom before hitting a cap:
  `connect.max_connections` per origin host 64 → 128
  (~16x Little's-law headroom at 3k req/s), `cluster.peer_max_conns_per_host`
  8 → 16 (16 conns × 16 pending = 256 concurrent peer fetches per peer,
  doubling the old HTTP/2 capacity), and the per-primary-key variant cap
  `cache.max_variants` default 1024 → 2048. All three remain overridable
  per pool / cluster / route; `0` still selects the new defaults.
- The `X-Cache-Source` response header is no longer emitted on any
  served response. The served source (hot/warm/peer/origin, empty for
  bouine-synthesized responses) now travels only on the internal
  `X-Bouine-Source` request UserValue, which the metrics middleware
  reads for the `source` Prometheus label; the h1parser carries it from
  the fast path into the fall-through. This removes one header line
  (~20 B on the wire) plus one `SetCanonical`/append per request from
  every hit (fast path: 3 fewer appended bytes per request, composed
  heads no longer key on the source) and one `Peek` + byte-switch from
  the metrics middleware per request. Measured on
  `BenchmarkGate_FastPath_Hit`: ~143 ns/op before, ~141 ns/op after
  (within noise, allocs/op stays 0); `Middleware_Miss_NoLog` drops
  ~330 -> ~263 ns/op (~20%) now that the middleware no longer parses a
  response header for the source label. The `source` label values and
  the closed label set are unchanged.
- Store fills no longer heap-copy the body twice (ADR-0073). Every fill
  path already builds an exact-size, cache-owned body copy for the
  singleflight flight; `HotStore.Put` then cloned that copy again via
  `CloneForStorage` — on the rc1 5krps stress profile the second copy
  held 479.86 MB (84.7% of inuse heap) and churned ~5.1 GB per 30 min,
  and the GC-assist pressure it created starved the fetch queue into
  5,868 sheds at a TTL-expiry wave. Fill sites now hand the body over
  through the new `PutOwned` store capability (consumer-declared
  `ownedBodyStore` interface, threaded from a `fetchResult.bodyOwned`
  flag set only where the body is exact-size and cache-owned): the
  stored entry aliases the fill's bytes (slab mode still copies into
  slab memory; header maps stay deep-cloned). The tee and buffered
  fills also release the fetch-semaphore slot at origin-body-complete,
  before the store admission, so shard-lock eviction work no longer
  extends the fetch-queue wait; and the 32 KiB tee/stream read scratch
  is pooled. Cacheable-miss gate benchmark: 18→17 allocs/op, −24%
  B/op; `Handler_CacheMiss_Cacheable` budget tightened accordingly.

- Origin-fetch write path is cheaper and RFC-correct: the four
  miss/revalidate header-copy loops funnel through
  `copyOutboundHeaders`, which skips hop-by-hop headers (RFC 9110
  §7.6.1 — Connection, Keep-Alive, Transfer-Encoding, TE, Trailer,
  Upgrade, Proxy-Connection were previously forwarded to origin);
  `PoolFastClient`'s single mutex-guarded URI scratch becomes a
  `sync.Pool` of per-attempt buffers so hedged attempts no longer
  contend on one buffer; origin clients get a 16 KiB write buffer (the
  4 KiB default forced a mid-request flush on Cookie-heavy requests)
  and dialed origin connections get TCP_NODELAY. Targets the ~26% CPU
  `doFastFetch` write path measured at 5k rps.

- Origin-bound requests no longer build the absolute URI with a
  per-fetch `scheme + "://" + host + string(uri)` concat (1 alloc,
  ~48 B, ~38 ns per fetch, measured). Each pool target precomputes its
  `scheme://host` prefix once at construction; `doSingleFetch` assembles
  the absolute URI into a per-client mutex-guarded scratch buffer
  (hedged attempts share the client) and `FastHandler` into a stack
  buffer, and `SetRequestURIBytes` copies it into the pooled request's
  own URI buffer. Wire bytes are unchanged (fasthttp re-emits origin-form
  on write; verified against a recording origin in tests).

- Cluster peer-fetch RPCs no longer emit a per-request info log line:
  `peer fetch hit`/`peer fetch miss` (fetcher side) and `served peer
  fetch hit`/`miss`/`variant mismatch`/`resolver metadata` (serving
  side) are gone. Every peer-served request on a strong cluster paid a
  variadic-args allocation (128 B, 3 allocs, measured) for a record
  the sampled logger drops 999 out of 1000 times. The signal is
  unchanged: the peer fetch hit/miss counters, the resolver-metadata
  and variant-mismatch server-side counters, and the RPC duration
  histogram all remain.

- The conn-state hook is lock-free on the per-request path (#884).
  The h1parser calls `markActive`/`markIdle` around every request, and
  the hook they invoke (`connTracker.stateChanged`) took a
  process-wide mutex + map lookup twice per request on every
  connection. The active flag now lives in per-connection state
  behind a `sync.Map` (two atomic stores per request); the mutex only
  guards drain-time state, and shutdown-drain semantics are unchanged
  (regression-pinned, race-tested — including the drain race the
  rewrite exposed, where a connection transitioning to in-flight
  between drain's active read and its close could be killed
  mid-response; `stateChanged` now re-checks the active bit after
  storing idle, and drain re-checks `draining` after reading active).
  Measured on the `markActive`+`markIdle` pair: 29 → 18 ns
  single-threaded, 251 → 2.5 ns at 10-way parallelism.

- Pipelined requests serve on the fast path (#886). Bytes pipelined
  past a hit's header block used to force a full slow-path
  fall-through (`serveFallThroughRequest` rebuilt the head and
  re-parsed via fasthttp). The Serve loop now carries the excess bytes
  into the next `parseRequest` as a buffer prefix, so a pipelined
  plain GET loops the fast path (parse + TryHit + writev) like any
  other hit. Requests with bodies or smuggling flags still fall
  through unchanged; the fallback path returns the bytes its reader
  buffered past the framed body as its own leftover, and a miss
  adopts that leftover instead of the parser's excess — the two
  leftover contracts the rewrite initially conflated (a framed body
  re-parsed as a request line corrupted the pipelined successor)
  were caught by the cache-tests conformance suite and closed in the
  same release. Measured on 8 pipelined GETs in one write: 29.7 →
  25.8 us per batch, 16.5 → 2.7 KB, 104 → 32 allocs (−13% ns,
  −84% bytes, −69% allocs).

- Access-log attributes and the URL ring sample before they allocate
  (#894). The fall-through middleware built the 20-element access-log
  attrs slice (string conversions for method/host/path/remote) on
  every request before the 1:100 `shouldLogAccess` check, so 99% of
  200s paid the allocation and were then dropped;
  `recordFastHTTPRings` likewise converted the path to a string
  before the URL ring's own 1-in-N sampler. Both now sample first:
  the attrs slice is built only when the log entry will be emitted,
  and a new `URLRing.RecordURLBytes` applies the sampler over the raw
  bytes, converting only on the calls that record. Non-200s still
  always log. Measured at 1:100 sampling: ~737 → ~499 ns/op,
  464 B/op + 12 allocs → 0 B/op + 0 allocs.

- The contended fetch-slot wait timer is pooled (#896).
  `acquireFetchSlot` allocated a `time.NewTimer` per contended miss
  (fetch semaphore full) — 377 B / 7 allocs per contended wait,
  dominated by the timer + channel machinery. The wait timer now
  comes from a `Handler`-scoped `sync.Pool`, stopped and drained
  before `Reset` and before returning to the pool; the happy path
  (non-blocking send) is unchanged and still zero-alloc. Measured on
  a saturated 1-slot `fetchSem`: 377 B / 7 allocs → 131 B / 4 allocs
  per contended wait.

### Added

- **`cache.key.cookie_values` per-route list (issue #870, ADR-0072)**:
  the listed cookies' VALUES join the Vary variant key through a
  second synthetic Vary field (`x-bouine-cookie-values`) — the
  Cloudflare cache-rule `cookie.include` equivalent (`cookie_presence`
  is `check_presence`). Same URL + same listed values ⇒ one variant
  cluster-wide; any listed-value difference ⇒ its own variant; unlisted
  cookies never fragment. Canonicalization is pinned for cluster
  agreement: RFC 6265 §5.2 OWS trimming, last-occurrence-wins
  duplicates (§5.4), all Cookie lines via the §4.2 joined value,
  absent/empty ⇒ one empty-value variant. Capped at 4 names (values
  are unbounded — `max_variants` refuses over-cap stores, never a
  wrong variant); rejected combined with `bypass_on_cookie*`,
  overlapping `cookie_presence` names, or
  `include_headers: [cookie]`. Cookie values are PII (threat-model
  T53): they exist only inside the transient variant-key hash input —
  never stored, logged, or in metrics. A
  `route_defaults.cache.key.cookie_values` default merges per the
  list-knob precedent (inherit wholesale, replace per route, `[]`
  opts out). In-flight sharing stays refused for every cookied
  request (ADR-0054 unchanged). Bench gates:
  `VaryKey_CookieValues{,Fast,Raw}` at the presence-tier ceilings
  (1/2/4 allocs) and `VaryKey_NoCookieKeyingZeroCost` proving
  non-keyed routes pay nothing.

- `swr_override` per-route cache knob (ADR-0072): when set, it replaces
  the stale-while-revalidate window stamped onto stored objects
  regardless of the origin directive — the SWR sibling of `ttl_override`.
  `stale_while_revalidate` remains a floor that only applies when the
  origin sends no swr; with origins tuned for a downstream CDN
  (e.g. swr=90000), the route value was ignored and the stale window
  followed the origin. The override is gated to content responses
  (status < 400, like the TTL override), re-applied on 304 revalidation,
  and deliberately not jittered (it is an operator bound). Zero keeps
  today's semantics. Closes #877.

### Fixed

- **Hedged origin fetches no longer read the caller's request from the
  losing attempt's goroutine.** `doHedgedResponse` returns on the
  first attempt's result while the losing goroutine may still be
  inside its attempt closure, which cloned the caller's template
  request there (`Request.CopyTo`) — so a not-yet-scheduled loser
  could read the request after `Do` returned and the caller released
  it, and `fasthttp.ReleaseRequest` recycles the object into the
  fasthttp pool: the loser's read raced the next owner's writes. The
  race detector caught it on the ubuntu CI runner (four origin tests
  failed across pool reuse); timing-dependent, it passed on arm64 and
  on re-run. Present since the hedged fetch landed in September
  (0.5.x). Attempts now work from a caller-goroutine snapshot of the
  request — deliberately never returned to the fasthttp pool, because
  an object a loser may still read must not be reused — so no attempt
  goroutine touches caller-owned objects; regression-pinned by
  `TestDoHedgedFetch_WinnerReturnsBeforeLoser`.

- `concurrent map iteration and map write` process fatal (since v0.6.0,
  issue #880): in cluster mode, `reconcileStaleIncarnation` iterated the
  live `variantSets` map with `variantMu` released around the store
  probes, racing concurrent Vary registrations writing the same map
  under the lock; Go raises an unrecoverable fatal there and the pod
  dies with the whole in-memory hot tier. `SoftPurge` had the same
  unlocked iteration. Both now snapshot the keys under the lock and
  only iterate the snapshot; the tracked set is re-read under the lock
  after every unlock window so a registration can no longer land in a
  map detached by a concurrent `Purge` (which would hide the variant
  from the next cluster-wide URL purge).

## [0.6.3] - 2026-10-29

### Added

- `bouine_conn_rejections_total`: an exact counter of data-plane
  connections refused at accept because `listen.max_connections` was
  reached. The refusal used to be observable only through one warn
  log line per rejected connection — under a connection flood the
  refusal path itself became the expense (24 040 structured-log lines
  in one measured 8 000-VU run). The warn log is now rate-limited to
  one line per 10 s per listener with the suppressed count folded
  into the next line; the counter counts every refusal. New runbook
  64 documents the signal and the sizing.

### Changed

- **The shipped `listen.max_connections` default rises from 4096 to
  65536** (`config/default.yaml` and the Helm chart's default values;
  explicit values are untouched, and 0 still disables the cap). The
  4096 default refused client populations a single CDN front produces:
  idle keep-alive connections hold a slot, so a 5 000-VU keep-alive
  population hit 4 520 raw `503 + Connection: close` refusals at the
  accept path (and 19 520 at 8 000 VUs) while NGINX's default envelope
  (16 384 × 4 workers ≈ 65 k) served the same population without
  error. 65536 matches the fd limit the daemon raises at boot; each
  fast-path connection pins ~32 KiB, so the new default pins at most
  ~2 GiB — size down (or close idle connections sooner via
  `listen.idle_timeout`) on small pods. Refusals remain instant
  `503 + close`, now counted exactly by the new metric.

### Fixed

- **Surrogate-key bans are enforced through the O(1) snapshot set again
  (#871, #873).** `classifyBan` had no case for surrogate-only bans, so every
  tag ban fell through to the opaque bucket and each hot and warm hit
  walked every active ban predicate in turn — with the default 24 h
  `ban_ttl`, any steady tag-invalidation rate keeps the list at its
  1024 cap, i.e. ~1024 predicate calls per hit. Surrogate-only bans now
  classify as literal; matching semantics (including the post-ban
  exemption) are unchanged, and the snapshot rebuild paid after each
  registration gets cheaper as well.

- **The origin-bound request-target now carries the identity the cache
  key claims (#847, #876, audit AUD-04).** The slow path builds the key from
  fasthttp's normalized path (percent-decoding, dot-segment resolution),
  but the raw request-target used to be forwarded verbatim — so
  `/a/../b` and `/b` shared one cache key while the origin saw two
  different targets, and the response fetched under one spelling was
  stored and served under the other. `originURI` (the single choke point
  every origin-bound fetch passes through) now normalizes the target's
  path through fasthttp's own URI parser, so the origin always receives
  the spelling the key hashed: canonical targets — the overwhelming
  majority, including absolute-form ones — cross unchanged with one
  zero-allocation slice scan, and only dot-segment, percent-escaped, or
  fragment-bearing spellings pay a parse. The query string still
  crosses verbatim (the key sorts and re-escapes it, but reordering on
  the wire would change duplicate-param and order semantics;
  `cache.key.dedup` remains the operator opt-in). Two parity gaps from
  the same root are closed with it: the H1 fast path now declines
  paths fasthttp normalization would rewrite (it hashes the raw path,
  so such spellings could never fast-path-hit anyway — the check only
  removes a doomed lookup), and `BuildKeyFromURL` resolves dot
  segments so `bouine keys find` / `bouine purge` address the key the
  data plane actually stored. No stored-key changes: canonical
  spellings hash identically, so nothing invalidates on upgrade.
  Pinned by `key_origin_parity_regression_test.go`; bench gate and
  cache-tests score unchanged.

### Performance

- **Ban registration is O(1) amortized and tag bans no longer
  recompile the ban snapshot (#874, #875).** Registering a ban used to scan
  the whole lazy list under its mutex (expiry prune + dedup) and evict
  by shifting it, and every registration made the next hit recompile
  the full snapshot — ~77 µs and ~295 KB of garbage per ban at the
  1024 cap, ~31 ms and ~74 MB at a 256k list, which is what kept the
  cap small. Dedup is now an index lookup, eviction reslices the list
  head, and surrogate-key-only bans are published to a sharded,
  copy-on-write surrogate set that the hit path reads lock-free — so a
  tag ban is enforced by the very next read without any recompile.
  The snapshot now compiles only host/path/regex bans. A storm step
  (register + next hit) costs ~0.5–1.2 µs and 4 allocations at any
  cap from 1k to 256k; a hit on a tagged object pays ~10 ns more than
  the single-map lookup it replaces. An expired ban that is not at the
  list head now lingers until the next reaper sweep (over-invalidation
  only). The cap itself rises from 1024 to 4096: with O(1) registration
  and a lock-free hit path it is now only a memory bound (~a few hundred
  bytes per ban, so ~1-2 MB at 4096), and the larger retention window
  means a distinct ban survives 4x longer under a tag-invalidation
  storm before eviction forgets it.

- **Passively ejected origin targets are restored after 30 s by default
  (#859, #876).** A target ejected for a 5xx streak (or another passive
  trigger) used to stay down until a manual action or restart; it is now
  re-admitted automatically after a short cooldown so a transient origin
  error self-heals without operator intervention.

## [0.6.2] - 2026-10-28

### Fixed

- **Stale objects served through a peer are now refreshed (#857).**
  In strong mode, only the owner of a key revalidated it, and only when
  a client request reached the owner directly. A non-owner serving the
  owner's stale copy did not trigger a refresh, so the object could stay
  stale for the whole `stale-while-revalidate` window. The non-owner now
  starts the background revalidation itself and forwards the fresh
  object to the owner through the write-to-owner RPC, as it already
  does after a miss. Storage stays on the owner (#509).
- **The fast-path stale-while-revalidate trigger no longer reads the
  connection buffer after the request ends.** The background
  revalidation copied the request method, host and path as views into
  the h1parser read buffer, which the next keep-alive request
  overwrites. They are now copied.
- **Misses shed by construction at realistic miss demand: the built-in
  `max_fetch_concurrency` default rises from 32 to 256.** A miss holds
  its fetch-semaphore slot for roughly the origin latency, so a route
  sustains at most `slots / origin-latency` misses per second; with 32
  slots that ceiling is 640 misses/s at a 50 ms origin, and everything
  above it waited the full `fetch_wait_timeout` (100 ms) before a
  `503 + Retry-After` — measured at a 10% miss rate / 25k RPS profile
  against a 50 ms origin: 75% of all misses shed while the hit path
  stayed untouched. The 256 default sustains ~5 100 misses/s at the
  same latency (0 sheds measured on the same profile). The bound stays
  bounded: buffered misses are still capped per-fetch by
  `max_response_bytes` (worst case `256 × 2 × 4 MiB = 2 GiB` across a
  route) and streaming misses by the global tee cap; operators on
  small pods should keep `slots × 2 × max_response_bytes` within about
  two thirds of `GOMEMLIMIT` (sizing guide in runbook 53). The
  load-test config now pins its admission knobs explicitly
  (`max_fetch_concurrency: 256`, `fetch_wait_timeout: 250ms`,
  `connect.max_connections: 640` sized to cover foreground + SWR +
  refresh demand) so harness results stop depending on built-in
  defaults. `bench/run.sh gate` now refuses to run under bash < 4:
  the macOS default bash 3.2 has no associative arrays, and its
  `declare -A BUDGETS` failure previously aborted the gate while its
  own EXIT trap still reported `exit: 0` — the allocs/op budgets were
  silently unenforced.

### Performance

- **Cache: config-derived Vary resolution skips the bare ask on the
  cold-miss peer path (ADR-0071).** ADR-0068's two-step made every Vary
  cold miss on a non-owner cost two admin-port RPCs (bare primary-key
  ask for resolver metadata, then the derived variant-key ask), both
  landing on the owner's traced admin chain — measured on prod as a
  sustained peer-fetch p99 tail that scales with request volume. On a
  route whose `cache.key` policy alone determines the Vary list
  (`include_headers` / `cookie_presence` — the multi-locale shape
  where the origin declares no Vary of its own), the primary key only
  ever holds the metadata-only resolver, so the bare ask can never
  return a body: both the H1 fast path (`tryPeerFetch`) and the slow
  path miss handler now derive the variant key locally
  (`configDerivedVary`, precomputed on the immutable KeyPolicy) and
  ask the variant's owner directly with a real vary-key assertion —
  one RPC instead of two. A wrong derivation (the origin declared a
  Vary field beyond the include list) answers a miss and falls back to
  the ADR-0068 two-step, which is also the correction path: the cost is
  one extra ask, never a wrong body (the variant-assertion gates still
  bound what is served). A stale or rejected derived answer is not
  re-derived either — the bare ask's metadata carries the same list, so
  the identical variant ask is skipped and the ordinary fill runs (two
  asks total, not three). Completion keeps incrementing
  `bouine_peer_fetch_resolver_answers_total{side="consumer"}`, so
  fleet convergence stays observable. A wrong derivation (the bare
  ask's metadata carries a Vary list beyond the policy-derived one)
  increments `bouine_peer_fetch_derived_fallback_total` and logs the
  route with both lists, so the degraded three-ask mode announces
  itself the first time it happens. Routes without key headers keep
  today's two-step exactly.

## [0.6.1] - 2026-10-28

### Reverted

- **The SWR refresh trigger is restored for identity-bearing requests
  (reverts #850; reopens #846 / audit AUD-01, time-boxed).** The v0.6.0
  identity gate refused stale hits carrying `Authorization` or `Cookie`
  from triggering the stale-while-revalidate background refresh,
  outsourcing refresh cadence to anonymous traffic. On production,
  where essentially every real-user request carries cookies, refresh
  triggers collapsed the moment v0.6.0 rolled out (2026-10-28
  09:32-09:55 UTC, all three prod continents): STALE serving jumped
  1.3 -> 50-75 rps on the content pool and 3.5 -> 95-136 rps on
  search, peer-fetch misses rose 150-190 -> 350-450 rps on prod-eu,
  and bouine-l2 MISS p99 climbed ~30% (0.25 -> 0.28-0.33 s).
  Cookie-presence-keyed routes (product-page) kept their trigger and
  did not regress, which isolates the gate as the cause. This restores
  the pre-v0.6.0 trigger on both paths and removes the
  `swrTriggerAllowed` gate. #846 is deliberately reopened for the
  window until the sanitized follow-up lands: the origin-bound refresh
  fetch must replay declared variant dimensions only (the
  refresh-before-expiry registry's `Register` contract), never the
  triggering client's identity.

### Performance

- **Tracing: the sampler's drop decision is hoisted ahead of span
  attribute building (ADR-0070).** With tracing enabled, every request
  entering a wrapped handler chain (data-plane misses, admin requests,
  and — a previously unmeasured surface — every served peer RPC) paid
  four attribute conversions plus the OTel SDK's start machinery to
  learn "don't sample": 502 ns / 10 allocs per request at
  `sampling_rate: 0`, 684 ns / 13 allocs under a ratio sampler with an
  unsampled incoming traceparent. Dropped requests now skip the
  attribute building entirely, and in the two deterministic
  configurations (sampling_rate 0, and unsampled parents under
  ParentBased) the whole SDK start call; sampled requests are
  unchanged. The ratio sampler is wrapped in `ParentBased`, fixing
  trace stitching: a sampled incoming `traceparent` now always records
  instead of being subject to a fresh ratio draw that could silently
  drop hops of a sampled CDN → L1 → L2 chain.
- **Cache: the unstorable-fill memo gates the peer ask.** A key whose
  most recent local fill settled `no-store`/`private` cannot be held
  by its ring owner either — those directives forbid shared storage
  fleet-wide — yet every request for a remote-owned key still paid a
  bare-key peer RPC that deterministically 404'd before its own origin
  fetch (2/3 of requests per hot personalized key on a 3-node ring).
  Both the fast path and the slow path now consult the 5-second
  unstorable memo before the ask, fail-open like the memo itself, and
  the fast path flags the request so the slow path does not re-ask.

### Added

- `bench/topology`: an in-process 3-node strong-cluster measurement
  harness (tier boot via the cobra entrypoint, SSR/no-store origins,
  open-model Zipf load generator with per-outcome percentiles, fake
  OTLP collector, tracing middleware micro-benchmarks) used to size
  the changes above and re-verify them on the pinned runner.
  merge surface (`bypass_on_user_agent`, `downstream_freshness`); other
  cache fields fail strict decoding.

### Fixed

- **Passive origin ejection no longer lasts forever when `eject_for` is
  left unset.** The zero value now resolves to a built-in 30s restore
  window on pools that configure passive health (`consecutive_5xx`),
  and the eject reaper starts for every pool whose resolved window is
  positive. Previously, one transient error burst ejected a
  single-target pool for the process lifetime: with no active probe
  and no restore endpoint, 22 clustered connection errors produced a
  10-consecutive ejection and every subsequent miss of the run
  returned an instant 502 ("no healthy upstream") until restart —
  measured live in the load-test topology (53 281 user-visible 502s
  from 22 transient errors). A restored-but-still-broken target
  re-ejects after the threshold, so a dead origin flaps instead of
  failing permanently. Pools without passive health never eject and
  keep a zero window; there is no eject-forever configuration anymore
  (set a very long window to opt out of restore). The
  `config-pool-passive-eject-forever` dashboard insight is removed
  with it — the state it warned about can no longer occur. The
  `eject_for` hot-config knob is now live whenever the reaper started
  at boot (explicit window, or passive health enabled), and the
  load-test config pins `eject_for: 30s` explicitly.

## [0.6.0] - 2026-10-26

### Dependencies

- **fasthttp v1.76.0 → v1.77.0: security hardening with no hit-path
  cost.** The data-plane HTTP stack gains static-file symlink
  confinement via `os.Root` (bouine serves no static files, so the
  default `FS` is unused), a fix that stopped custom filesystems from
  deleting unrelated disk files on stale compressed content, and a fix
  for kept hijacked connections reading from a recycled request
  context. `Accept-Encoding` codings carrying a quality value
  (`gzip;q=0.8`) are now recognized by fasthttp's own negotiation
  (bouine's `Vary` bucketing is unchanged and still verbatim),
  HTTP/1.0 clients no longer receive `100-continue`/`103 Early Hints`,
  and cookie parsing tolerates invalid attributes. None of the touched
  APIs (`FS`, hijacking, keep-alive limits) are used by bouine; all 27
  `BenchmarkGate_*` allocation budgets hold unchanged.

### Changed

- **The H1 fast path is the default path; `experimental.h1_fast_path`
  and `experimental.h1_fast_peer_path` are retired (ADR-0069).** The
  zero-allocation HTTP/1.1 hit path is now built whenever a store
  exists, with no config gate, and the fast-path peer branch is wired
  on every strong-mode cluster — the same owner-first miss path the
  slow path has always taken (`applyClusterClosures`), closing a
  consistency gap where identical traffic took different miss paths
  depending on the parser. Both keys still parse (any combination,
  including the formerly rejected `h1_fast_peer_path` without
  `h1_fast_path`) so pre-promotion configs keep loading; the engine
  logs a retirement notice at startup when either is set, and there is
  no opt-out. Promotion also forced the fast path to grow the shutdown
  drain the fasthttp path already had: `serveFastPath` now tracks each
  connection's idle/in-flight state through a new zero-allocation
  h1parser conn-state hook, closes idle keep-alive connections
  immediately on shutdown, and lets in-flight responses finish
  (`fasthttp.Server.Shutdown` parity) — previously a shutdown with
  open idle connections hung the listener goroutine until every idle
  deadline expired. `make conformance` now exercises the fast path by
  default (the `conformance-fastpath` make target is gone), and the
  load-test config drops its `experimental:` block.

- **Client-state responses (`Set-Cookie`, `Set-Login`) are never served to
  a second client through collapse (ADR-0067).** ADR-0012 blocked their
  *storage*; the in-flight collapse surfaces were ungated: byte-handoff
  flight followers (warm and declared-dimension misses) and shared
  revalidation/stayin-alive fetches received the leader's full response
  headers — including its session cookie. A leader response carrying
  either header now publishes the unshareable sentinel: byte-handoff
  followers and every shared singleflight caller fetch their own, and
  fill followers keep the store-mediated serve (own fetch under the
  default gate; the stripped stored copy under `allow_set_cookie`).
  `Set-Login` (WICG Sign-In Cookies) joins `Set-Cookie` in every storage
  gate, the stored-object strip, and the 304-merge exclusion — it was
  previously cached unstripped and replayed to other clients. Cost: one
  extra origin fetch per shared caller when a client-state origin meets
  concurrent anonymous misses on one key.

- **Cold include-free misses collapse onto one fill flight (ADR-0066).**
  A burst of concurrent anonymous cold misses on a route without
  `include_headers` previously issued one origin fetch per caller
  (ADR-0057 §3 refused the collapse because the origin's Vary is
  unknowable before the first response). The callers now park on one
  leader fill; each follower waits for the fill to settle in the store
  and is then served **from the store — never from the leader's
  fetched bytes** — through the same gates as a sequential request
  (Vary variant selection, RFC 9111 §3.5 storage, freshness,
  conditionals), or fetches its own when the fill stored nothing usable
  for it — including a transport-error verdict: a transient leader
  failure is not the follower's response (only the shed verdict keeps
  its 503, since a re-fetch would queue behind the same saturated
  fetch semaphore). Pinned by a byte-for-byte sequential-equivalence
  test. In cluster mode the follower's re-entry re-asks the owner (the
  fast path's pre-fill owner-miss hint is dropped — the fill may have
  populated the owner since), so the store-mediated serve holds on
  non-owner nodes too. The
  ADR-0052/ADR-0054 refusals (Authorization, Cookie, unsafe methods)
  are unchanged: those requests still never share any flight.
  Measured (32 concurrent cold misses, 2 ms origin RTT, 4 fetch slots):
  origin fetches 32 → 1; p50 9.1 ms → 2.3 ms; p99 18.2 ms → 2.3 ms.

- **Default `cluster.peer_fetch_concurrency` raised from 16 to 64.**
  The semaphore bounds concurrent peer-fetch RPCs per node; too small a
  pool queues peer hits behind in-flight fetches and adds tail latency
  on strong-mode clusters. Each in-flight fetch holds bounded decode
  memory (up to the peer-fetch body cap), so the larger default trades
  a bounded worst case for less queueing; the pipeline clients remain
  the binding constraint. Explicit `peer_fetch_concurrency` values are
  unaffected; the upper bound stays 128.

- **The pipeline tracing middleware no longer pays span-construction
  cost when tracing is disabled.** `tracing.FastHTTPMiddleware` was the
  only tracing helper without the disabled short-circuit: with no OTLP
  endpoint configured (the default), every fall-through request — misses,
  SWR revalidations, admin traffic; cache hits are unaffected because the
  H1 fast path never enters the middleware chain — still spent ~250 ns
  and 10 allocations (608 B) building span attributes and start options
  for a span the no-op global tracer silently discarded. The middleware
  now checks the runtime toggle first and invokes the wrapped handler
  untouched, the same contract `StartSpan`, `StartOriginSpan` and
  `InjectFastHTTP` already had. Pinned by a new allocation gate,
  `BenchmarkGate_TracingPipeline_Disabled` (budget 0).

### Fixed

- **A stale-while-revalidate refresh no longer replays the triggering
  client's identity to the origin (#846, audit AUD-01).** A logged-in
  client receiving a stale hit used to trigger the background
  revalidation with its full header set — session `Cookie` included —
  so a session-aware origin rendered personalized content that the
  refresh then stored under the **shared** key, replacing the anonymous
  entry every other client was served. Requests carrying
  `Authorization` or `Cookie` no longer trigger the SWR refresh at all
  (the stale entry is still served; the next anonymous request performs
  the refresh), the background-refresh analogue of the ADR-0052/0054
  collapse refusals. Cookie-presence-keyed routes
  (`cache.key.cookie_presence`) keep the trigger: there the `Cookie`
  header is a declared variant dimension the refresh fetch must carry,
  the same deliberate replay the refresh-before-expiry registry applies
  (`TestRefreshRegistry_CookiePresenceSavesCookie`). Both the slow path
  and the H1 fast path trigger are gated; pinned by
  `TestSWRRevalidation_CookiedStaleHitDoesNotPoisonSharedEntry` and
  friends in `swr_identity_regression_test.go`.

### Added

- **Bench verdicts are pipe-proof.** `bench/run.sh` now prints
  `>>> bench/run.sh (<mode>) exit: N` as its final output line, so a
  piped/tail-ed gate run shows PASS/FAIL without relying on an exit
  code a pipe swallowed — benchmarks are too expensive to re-run just
  to recover the verdict. Raw output is already persisted to
  `bench/results/current.txt`.

- **`bouine explain <url>` and `GET /v1/explain` (#814).** The
  structured cache-decision tree for one URL: key derivation (with
  the query policy's stripped parameter names, computed by the same
  predicate the key builder uses), route, variant bucket under the
  pinned nominal request (browser-dialect Accept-Encoding), the
  fill path's own cacheability verdict, the freshness lifecycle,
  the stored view with live variant enumeration (the handler's
  variant index, never a store scan), matched lazy bans with
  descriptors, and the ring owner. Read-only by construction: it
  reads through the side-effect-free store `Probe` (the surface
  `bouine keys` opened in #816, extended here with the stamped swr
  and sie windows and the merged Cache-Control the codec carries —
  `Store.Get` keeps its data-plane contract untouched), asks the
  lazy ban registry for descriptors instead of applying the bans,
  and is O(this key), never O(store). Text mode renders the why-chain headline plus a
  fixed 28-cell freshness lifecycle bar (remaining fuel per zone,
  eighth-block edge, hand-rolled truecolor gradient that degrades
  through colorprofile to ANSI-free bytes when piped); a TTY gets a
  ~300 ms fill ease-in whose final frame is byte-identical to the
  static render, and everything else — pipes, `NO_COLOR`,
  `TERM=dumb`, `--format json` — never sees an escape code. The
  freshness bar is the only decoration; rows stay plain and always
  present so output shape is stable across verdicts and diffable.
- **`bouine config get/set/diff` and `GET|POST /v1/config/hot`
  (#815).** The hot-config knob surface: a registry of genuinely
  hot-appliable fields that change on a running daemon without a
  restart. First two knobs: `cluster.ban_ttl` (lazy-ban lifetime;
  both prune sites hold the ban mutex, so the swap is race-free) and
  `url_ring_sample_rate` (dashboard URL-ring sampling). `get`
  lists every knob with its live value and source — `file` when it
  matches the boot config, `default` when the boot config left it to
  built-in defaults (reported with the effective value, e.g. 24h,
  not "0"), `runtime` when it drifted. `set` applies a validated
  point mutation and always prints the not-persisted warning:
  runtime overrides are deliberately ephemeral (pods are cattle,
  no sidecar state) and lost at restart — drift is visible, never
  silent. `--dry-run` validates and reports server-side without
  touching live state, so a dry run predicts the real outcome
  exactly (same validation, same capability errors). `diff` with
  no arguments lists the knobs a restart would lose; `diff <a.yaml>
  <b.yaml>` previews a deploy by diffing two effective configs
  (durations humanized, YAML-key paths). Unknown and cold-only
  keys are rejected with precise errors; every attempt is audited
  (slog key/old→new/dry-run + `bouine_config_hot_sets_total`)
  and rides the existing admin write rate limit. The bouineapi
  SDK gained `Client.HotConfig` and `Client.HotSet`.

- **Per-pool hot-config scoping (#815 follow-up).** Runtime knobs
  now include pool-scoped keys — `bouine config
  pool:<name>.health.passive.consecutive_5xx` (the passive-ejection
  trigger, fully hot: the cache-path fetch reads an atomic threshold
  per request) and `pool:<name>.health.passive.eject_for` (the
  restore window, hot-changeable only when the boot config set it —
  the EjectReaper starts once, at boot, so reaper-less pools reject
  runtime sets with a precise error). Per-route keys stay cold-only
  and are rejected with an explanation instead of a bare unknown-key
  error. `origin.Pool.consecutive5xx` and `ejectFor` became atomics —
  fixing another latent data race (the fields were read per fetch
  with no synchronization).

- **Cluster fan-out for `bouine config set` (#815 follow-up).**
  Applied sets now propagate to every live peer over the existing
  strong-mode HTTP fan-out (`POST /v1/peer/config/hot`, JSON frames;
  the peer route applies locally through the same registry and never
  re-broadcasts, so the fan-out cannot loop). The CLI reports honest
  coverage — `cluster.ban_ttl: 24h0m0s -> 45m0s (broadcast to 2
  peers)` — with failures logged and counted in
  `bouine_cluster_broadcast_failures_total{type="hot_set"}`.
  Eventual-mode clusters intentionally do not fan out (runtime knobs
  ride no gossip); dry runs never fan out.

- **`bouine config reload` and `POST /v1/config/reload` (#817,
  phase 1, experimental).** Apply a config file to a running daemon
  without a restart: re-parse and validate (any failure leaves the
  running config untouched), apply the hot-appliable subset through
  the #815 knob registry (which reverts runtime drift back to the
  file), and report three sections — applied (old → new values),
  unchanged, and `NEEDS RESTART` for cold-only fields and knobs that
  refused, each with its reason. Off by default behind
  `experimental.config_reload`; a disabled daemon answers 503 with
  the opt-in instructions. The CLI prints `needs_restart` loudly;
  rollback is operational (reload the previous git-tracked file).
  The registry's notion of the file config swaps to the last-loaded
  file so `bouine config diff` keeps answering truthfully after a
  reload. Reload is per-node (cluster-coordinated switch and the
  route/pool phase 2 land separately); audit rides slog +
  `bouine_config_reloads_total{result}` and the admin write rate
  limit.

- **`bouine status` and `GET /v1/status` (#813).** A one-glance
  node overview with five sections: node (version, uptime,
  readiness — a drained pod reports NOT-READY), cache (hit ratio,
  tier fill against configured budgets), origins (per-pool target
  health with probe/passive streaks and last-change timestamps,
  newly tracked in `internal/origin`), cluster (gossip peers plus
  local peer-fetch telemetry), and insights (the dashboard insight
  rules, evaluated server-side — no separate engine). Default mode
  is node-local and never touches the network; `--cluster` performs
  one peer-metrics round-trip via the existing dashboard aggregator
  and fills per-peer request counters. `--watch` re-renders on an
  interval and Ctrl-C aborts the in-flight fetch cleanly. On a
  terminal, `--watch` renders a fullscreen alternate-screen TUI
  (ADR-0065: charmbracelet/bubbletea) with semantic colors, tier
  fill bars, client-side request-rate and hit-ratio deltas, and
  live keys (`q`/`Esc`/Ctrl-C quit, `r` refresh, `c` toggle
  cluster); a one-shot on a terminal prints the same styled frame
  inline, and piped output plus `--format json` never take the TUI
  path. The
  bouineapi SDK gained `Client.Status` with a mirrored
  `StatusReport` shape, and its request path now honors context
  cancellation mid-exchange (previously a cancelled context only
  aborted the next call, so `--watch` could hang on a slow admin
  endpoint). The insight engine also no longer panics on a nil
  config, which a bare `/v1/status` evaluation exposed.

- **CLI: global connection configuration (#812).** `--server`,
  `--token`, and `--format text|json` are now persistent root flags
  shared by every admin-plane subcommand (`purge`, `ban`, `refresh`,
  `cluster peers`) instead of being redeclared per command. Values
  resolve flag > environment (`BOUINE_SERVER`, `BOUINE_TOKEN`,
  `BOUINE_FORMAT`) > default, so scripts export the connection once
  and the admin token never has to be typed on a command line. All
  commands gained machine-friendly `--format json` output, and a bad
  `--format` is rejected before any command runs. The README now
  documents the Kubernetes targeting recipe: port-forward a named pod
  (the ClusterIP admin Service routes each connection to a random
  pod, which is only correct for broadcast operations), and
  `docs/architecture.md` §11 no longer lists the never-implemented
  `--insecure` flag.
- **`downstream_freshness: sync` caps downstream CDN freshness at
  bouine's own clock (ADR-0063).** Per-route opt-in
  (`routes.*.cache.downstream_freshness: passthrough | sync`, default
  `passthrough`): under `sync`, bouine synthesizes
  `CDN-Cache-Control` (RFC 9213) on every client-facing serve class so
  a downstream CDN (e.g. Cloudflare, which discards bouine's
  RFC 9111 §4.2.3-correct `Age` on admit and re-ages a full own TTL)
  cannot trust content beyond bouine's wall — fresh serves carry
  `public, max-age=<TTL − Age>`, stale serves within a sanctioned SWR
  or SIE window (incl. soft purge, which rides the SWR machinery)
  mirror `public, max-age=0,
  stale-while-revalidate=<window remaining>` (Cloudflare serves
  `UPDATING`, no visitor latency), stayin-alive grace and
  `max-stale`-authorized serves beyond the window clamp strict
  `public, max-age=0`, and fills carry
  `min(origin effective max-age, bouine final TTL)` plus the origin's
  qualitative revalidation directives. Stored `no-cache` objects
  synthesize `public, no-cache`, never a numeric clock (RFC 9111
  §5.2.2.4). 304s carry the same cap as the corresponding 200 serve
  (plus `Warning: 110` when stale-sourced), and 206 range serves
  carry the cap likewise. The origin's `CDN-Cache-Control` /
  `Cloudflare-CDN-Cache-Control` / `Surrogate-Control` lines are
  replaced under `sync`; `Cache-Control` itself is never mutated
  (ADR-0011). Also fixes a pre-existing hole both modes had: a
  stale-while-revalidate conditional 304 answered from the stale
  store without triggering the background revalidation, freezing
  content for the full SWR window when the arriving traffic is itself
  conditional. The `api-stats` ceiling drops from TTL + SWR + CF TTL
  (~2h10) to TTL + SWR + one revalidation cycle (~1h10). Zero
  allocations on the hit path (`BenchmarkGate_FastPath_Hit_SyncCDC`,
  budget 0). Runbook 58; dashboard route badges surface the mode.

- **`bouine keys find/top/recent` and `GET /v1/keys/*` (#816).** The
  cache-key query surface: query-oriented verbs, never enumeration.
  `find` computes the primary key for a URL exactly the way the data
  plane does (the matched route's key policy via the same
  first-match-wins router, falling back to the default host-ful
  policy) and reports the object's local state through a new
  side-effect-free storage probe (`Store.Probe`): tier, size, TTL,
  hit counters, the stored Vary header plus the tracked variant
  fan-out, protection flags, and lazy-ban status — with no hit
  accounting, no SIEVE visit, no warm promotion, and no ban eviction,
  so the observation cannot perturb what it observes. A URL alone
  cannot select a Vary variant (that needs request headers), so find
  reports the resolver's state plus the variant count. In cluster
  mode `--peer` asks the ring owner over a new point-to-point peer
  channel (`GET /v1/peer/keys/find`, token-exempt like every peer
  route, strict JSON framing: unknown fields and trailing data are
  rejected); a peer failure surfaces as `owner_error` and never
  masks the local answer. `top`/`recent` serve the URL ring's
  sampled non-HIT traffic with a per-cache-result breakdown
  (`--class miss|stale|revalidated|bypass`) and answer what
  operators actually want from a listing — what the node is missing
  on — not a storage inventory; the ring keeps first-three-segment
  prefixes, caps at 512, and records no HITs by design (the data
  plane skips them before recording), so `hit` is not a filterable
  class. No storage enumeration ships in v1 (`--scan` is deferred by
  the issue itself): URL→key is deterministic, key→URL is impossible
  (the XXH128 key is an irreversible hash), which is why bouine, like
  Varnish, has no object listing. Runbook 63; the bouineapi SDK
  gained `Client.KeysFind`, `Client.KeysTop`, and   `Client.KeysRecent`.

### Performance

- **Pooled fall-through `bufio.Readers` in the H1 parser.** The
  fall-through paths (miss fill, bypass, dynamic POST — ~43% of
  CF-realistic traffic) allocated a fresh 16 KiB `*bufio.Reader` per
  request (`handleFallThrough`) and 64 KiB on the oversize-header
  fallback (`handleFallThroughRaw`) — measured at ~50% of all
  allocated bytes per pod under saturation load (~25-60 MB/s),
  driving GC cycles every few hundred ms and burning 10-40% CPU in
  scan/mark. Readers are now pooled per listener (`sync.Pool` on the
  shared `Parser`, sized 16 KiB/64 KiB) and fully `Reset` on both
  checkout (re-pointed at the per-request prefix replay, stale
  buffered bytes discarded) and release (connection reference
  dropped). Safe to reuse because fasthttp copies header values out
  of the peek buffer into its own byte buckets. Miss-path
  `handleFallThrough` drops from 19,335 B/op / 23 allocs to
  2,820 B/op / 21 allocs in the micro-bench, and `bufio.NewReaderSize`
  vanishes from alloc_space profiles. The hit path is untouched.

### Documentation

- **Renumbered three colliding ADRs so every ADR file has a unique
  number.** The Accept-Encoding variant-bucketing ADR moves from
  ADR-0051 to ADR-0061 — ADR-0051 (stayin-alive grace retention, landed
  the same day) keeps the number, which is baked into code comments and
  released entries. The changelog-automation ADR moves from ADR-0047 to
  ADR-0062 — ADR-0047 (`traffic_class` metric label) keeps it for the
  same reason. The GOAMD64=v1 build-baseline ADR moves from ADR-0060 to
  ADR-0064 — ADR-0060 (profile-guided optimization) keeps it, as its
  number is baked into build-workflow, runbook and released changelog
  entries. The `docs/decisions/README.md` index now lists every ADR
  file exactly once; the renumbered files carry Renumbered notes
  resolving the stale references in already-released entries. The
  downstream freshness sync ADR (this PR) takes number **0063**.

### Fixed

- **Hot no-store/private routes no longer pay the released-wave stagger
  on every fill: unstorable fills memoize their key for 5s (ADR-0066
  amendment #2).** PR #838's release stagger restored the arrival
  spread a synchronized wave would otherwise hammer an origin with —
  but on a hot route whose origin answers `no-store` or `private`
  (the load-test `/miss` shape: one key, 1.5k rps), *every* fill
  settles unstorable, so every wave of parked followers paid the
  leader-fill wait plus a uniform-random slice of up to 100 ms before
  its own fetch — a direct, sustained long-tail regression (the
  #838 mixed-leg population). A fill that settles with a complete,
  well-formed response refusing shared storage by its own directives
  (RFC 9111 §5.2.2.3 no-store — with the must-understand escape — or
  §5.2.2.7 private; CDN-Cache-Control precedence per RFC 9213) now
  records the key in a bounded node-local memo (16 shards x 512 keys,
  lazily swept, fail-open) for 5s: subsequent anonymous cold
  include-free misses for that key skip the fill flight and fetch
  their own immediately, exactly like a request that may not share a
  flight — no fill wait, no stagger. Every other unstorable shape
  keeps the settle-then-stagger flow: error statuses (transient — a
  struggling origin needs collapse's dedup on recovery), responses
  blocked by the client-state gate without a directive (ADR-0067's
  surface), HEAD-led fills (nothing stored by method, not policy),
  and size caps (capacity, not origin policy). **No content-sharing
  surface changes**: a memoized request is a sequential request — it
  fetches its own response through the same gates as before, so the
  memo can only reduce cross-request exposure, never add it; the
  memo's verdict is read from the origin's response directives, never
  from the local store outcome, so it is identical on owner and
  non-owner nodes in strong cluster mode; and only a request that was
  itself eligible to share flights (anonymous, safe method) may arm
  the memo — a cookied or authorized request's no-store response is
  not evidence about the anonymous population's storage policy. The
  first wave after the window (or after boot) still collapses and
  staggers once — bounded by the wave size, and invisible at p99 under
  the leg's traffic mix.
  Sequential fetch counts are unchanged (nothing shareable was ever
  stored for these keys); origin load returns to the sequential rate
  the pre-ADR-0066 world and nginx both produce. Single-shot evidence
  (`BenchmarkSingle_UnstorableBurstLatency`, 32 callers, 2 ms RTT):
  wave-1 p99 36-45 ms → memoized wave-2 p99 ~2.4 ms, fetch counts
  identical; steady state (`BenchmarkSingle_UnstorableSteadyState`,
  the exact /miss leg shape — 1500 rps fixed arrivals, 13 ms RTT),
  measured on the same harness with the memo disabled for the
  before-number: p50 28.7 → 13.1 ms (-54%), p99 ~44 → ~18 ms (-59%),
  p999 ~46-49 → ~21 ms, fetch counts identical, miss-path
  allocations -17% (wave parking removed). New counter `bouine_fill_bypass_total` (one per bypassed
  miss; a sustained non-zero rate on a route means its origins send
  no-store/private and miss latency there is sequential, not
  wave-shaped). Pinned by `TestFetchAndStore_UnstorableFillMemoizesBypass`,
  `TestFetchAndStore_MemoExclusions`, `TestFetchAndStore_MemoExpiresRefillsCollapse`,
  and `TestUnstorableMemo_BoundedFailOpen`.

- **Passive 5xx ejection is success-windowed (#839): a healthy origin
  answering successes is never ejected by a 5xx burst (ADR-0051
  amendment).** An origin 5xx *response* only drove passive ejection
  through the consecutive counter before, and "consecutive" was
  measured by completion order — any same-host synchronizer (a
  released fill wave, a draining slow-origin backlog) could land
  `consecutive_5xx` adjacent 5xx completions between two successes
  and eject an origin that was answering hundreds of successful
  fetches per second. A 5xx response now counts toward ejection only
  once the target has stopped completing successful fetches for a 5s
  success window (`passive5xxCountWindow`); `consecutive_5xx` reads as
  "eject if the origin keeps 5xxing **and its successes have
  stopped**". Connection errors — the origin not answering at all —
  are never excused by recent successes and still eject by the
  consecutive count alone; active probes, restores, and the
  `stayin_alive` grace retention keyed on ejection state are
  unchanged (grace simply engages less often, because healthy origins
  are no longer falsely ejected). A genuinely failing origin ejects
  within the window plus `consecutive_5xx` more 5xx completions. An
  origin whose only origin-bound path legitimately returns 5xx still
  ejects once the threshold completes — disable passive ejection on
  that pool and rely on active probes (runbook 54).
  `bouine_origin_passive_errors_total` still counts every observed
  5xx; only the ejection streak is window-gated. Pinned by
  `TestRecordPassive5xx_SuccessWindowGate` and
  `TestPool_Passive5xxBurstWithSuccessesDoesNotEject`.

- **A released fill wave could fetch its own copies as one synchronized
  burst, ejecting a healthy origin (ADR-0066 follow-up, #838).** When a
  fill flight settled with nothing usable stored (no-store, private, or
  a 5xx the negative-caching policy does not cover), every parked
  follower woke on the same settle signal and immediately re-fetched
  its own copy: N followers reached the origin within microseconds of
  each other. The synchronized same-status completions clustered
  adjacently in the pool's passive-health accounting, so a single wave
  could carry the consecutive-5xx counter past its ejection threshold —
  a healthy origin serving one 5xx-returning path was ejected, and
  every origin-bound request then failed fast with 502 "no healthy
  upstream" until `eject_for` restored the target, after which the next
  wave re-ejected it (measured on the release-PGO mixed leg: 25.2%
  failed requests, 12 ejections per 300s; the pre-ADR-0066 fetch flood
  had masked the adjacency because its constant 200s kept resetting
  the counter). Followers that fetch their own after an unstorable fill
  now stagger over a window proportional to the wave size (1ms per
  follower, capped at 100ms — the fetch_wait_timeout scale), restoring
  the arrival spread a sequential world has by construction; a lone
  follower never delays, and store-served followers keep zero added
  latency. A healthy origin serving a 5xx-returning path no longer
  accumulates 10 adjacent passive errors while successes are flowing.
  Pinned by `TestFetchAndStore_ReleasedFillWaveStaggersOwnFetches`
  (synctest: pre-fix, the wave's own fetches all arrive at the same
  virtual instant).

- **A collapse flight could hand a truncated body to a follower, and
  an origin connection that broke mid-body could store the truncated
  copy.** The streaming tee published whatever it had buffered when the
  body did not complete cleanly: if the leader's client hung up
  mid-stream, byte-handoff followers received the partial bytes as a
  complete 200 (headers claiming the full Content-Length, fewer bytes
  delivered); if the origin connection broke mid-body, the partial copy
  was also *stored*, replaying the truncation to every later request
  until the TTL expired. A body that does not read to a clean EOF is now
  published as the unshareable sentinel — every follower fetches its
  own — and never stored (`teeStreamToClient`, pinned by
  `TestTeeStreamToClient_IncompleteBodyNeverSharedOrStored`).

- **A HEAD-led collapse flight could hand an empty body to a GET
  follower.** Byte-handoff flights (warm and declared-dimension misses)
  in the inflight table were not method-split: the leader's HEAD fetch
  answers headers-only, and a concurrent GET parked on the same flight
  received the bodyless result — a truncated 200 (the issue #752
  poisoning shape, in the second flight table). Byte-handoff flight keys
  are now XOR-suffixed by leading method (`headFlightKey`, the same
  split `headRevalKeySuffix` applies in the singleflight table): HEAD
  collapses with HEAD, GET with GET, and neither parks on the other.
  Fill flights stay method-mixed — they are store-mediated and the
  follower never receives the leader's bytes (ADR-0066).

- **`bouine cluster peers` on a local-mode daemon answered a bare
  404 (#815 follow-up).** The admin server now explains itself:
  `GET /v1/cluster/peers` returns 503 with the reason — "set
  listen.cluster to enable the gossip cluster", or "cluster init
  failed (see daemon logs)" — instead of `status 404: not found`.

- **Data race on the URL-ring sample rate (#815).** The sample rate
  was a plain `int64` written by `SetSampleRate` while the data
  plane read it in `RecordURL`; it is now an `atomic.Int64`, making
  the hot-config surface race-free (and the knob swap safe under
  load).

### Removed

- **The H1 epoll reactor (`experimental.h1_reactor`, ADR-0041,
  superseded by ADR-0068).** The single-goroutine epoll event loop
  that batch-served fast-path hits is deleted; all fast-path traffic
  now uses the blocking h1parser path (one goroutine per connection),
  which the reactor already fell back to for every non-hit request.
  The 1-hour external stress-harness A/B (3-node cluster, 6k req/s,
  100 conns, ~75% non-local-hit traffic) measured the reactor at
  0.004% of CPU samples with no end-to-end benefit: handoff was
  terminal per connection, so mixed traffic left the event loop within
  its first few requests and never returned. Removal deletes ~3.8k
  lines (transport, state machine, SPSC metrics ring, telemetry,
  Linux-only e2e suites), drops the `BOUINE_REACTOR_SPIN_BUDGET`
  knob and the runbook 51 failure modes, and lifts the
  `h1_reactor`/`h1_fast_peer_path` incompatibility. Configs setting
  `experimental.h1_reactor` now fail strict parsing with an
  unknown-field error — remove the key. Nightly load-test and
  conformance configs no longer enable it; every hit-path alloc gate
  is unchanged at 0 allocs/op.

## [0.5.30] - 2026-10-21

### Security

- **Toolchain upgraded for GO-2026-6809** — the pinned Go toolchain
  (`go 1.27.2 → 1.27.3`) distrusts compromised intermediate
  certificates in `crypto/x509`; bouine reaches the affected path
  through the h1 parser's TLS prefix connection
  (`internal/server/h1parser`: `tls.Conn.Read` →
  `x509.Certificate.Verify`). The same PR syncs every pin of the old
  version: `GO_VERSION_STAMP` (`.pre-commit-config.yaml` — it keys
  the CI prek cache), `GO_VERSION` in
  `ci.yml`/`nightly.yml`/`release.yml`, and the
  `golang:1.27.3-bookworm` build-stage image (digest-pinned) in the
  `Dockerfile`. `govulncheck ./...` is clean on 1.27.3.

### Conformance

- **A HEAD response now freshens the stored GET entry (RFC 9111
  §4.3.5).** When a HEAD request revalidates or refetches a URL that has
  a stored GET response, the origin's HEAD response updates the stored
  entry's header fields (§3.2 merge: received fields replace stored
  ones, fields the HEAD response omits are retained) and its freshness
  lifetime, while the stored status and body are preserved — a HEAD
  exchange still never stores a bodiless response (issue #752). The
  client receives the freshened entry's headers under the HEAD
  response's own status code. A HEAD response whose validators (`ETag`,
  `Last-Modified`) or `Content-Length` do not match the stored entry
  leaves it stale instead, per the §4.3.5 gate. Fixes the `cache-tests`
  failures `head-200-update`, `head-200-retain`,
  `head-200-freshness-update`, and `head-410-update`; the conformance
  score moves to **349/365 (95.6%)**.
- **HEAD-led origin fetches no longer share singleflight flights with
  GET-led ones.** A HEAD representation fetch cannot substitute a GET
  one: sharing a revalidation or stale-fallback flight let a GET
  follower store the HEAD flight's empty body under the GET-shared
  cache key (the issue #752 poisoning class, via singleflight). HEAD
  requests still collapse with each other, and the cache key space is
  untouched (HEAD still folds into GET).
- **A client conditional that survives revalidation now gets a `304`,
  not a full replay.** When a stale object is revalidated and the origin
  answers `304`, a client `If-None-Match` / `If-Modified-Since` that
  matches the freshened validators is answered with `304 Not Modified`
  instead of a `200` re-serving of the stored body (RFC 9111 §4.3.1 —
  the complement of the rule that a 304 whose ETag is absent from the
  client's list MUST generate a 200). The revalidated `304` is labeled
  `X-Cache: REVALIDATED`. Closes the last `cache-tests` gap where
  Varnish scored higher than bouine (`conditional-lm-stale`).
- **Responses carrying `Cache-Control: no-cache` and a validator are now
  stored and revalidated on use.** RFC 9111 §5.2.2.4 forbids reuse of a
  no-cache response without successful validation, but storage itself
  stays permitted (§3). A no-cache response with an `ETag` (or
  `Last-Modified`, already covered by the heuristic path) is now stored
  with a zero freshness lifetime and conditionally revalidated on every
  use, instead of refetched in full. Error statuses are excluded; the
  negative-TTL policy still governs those. Fixes the `cache-tests`
  `cc-resp-no-cache-revalidate` failure (conditional revalidation was
  never reached because the response was never stored).
- **`Age` now accounts for the time an origin response spent in
  flight.** Per RFC 9111 §4.2.3, `corrected_age_value = Age +
  response_delay` — the time from sending the request to receiving the
  response headers is added to the origin's `Age`, floored by the
  apparent age from `Date` skew, and truncated to whole seconds (Age is
  delta-seconds; sub-second fetch jitter neither shaves freshness
  lifetime nor makes stored TTLs nondeterministic). The corrected value
  replaces any raw origin `Age` on served misses and becomes the stored
  object's initial age, so `max-age=3600` behind a 5s-slow origin is
  stored with `3595s` of remaining freshness. Fixes the `cache-tests`
  `other-age-delay` failure (Trafficserver was the only cache passing
  it). Zero-alloc on the miss path in the common no-Age/no-Date case,
  and singleflight followers of one origin flight report the same
  corrected `Age` as the flight leader (the follower path also no
  longer allocates a header map just to check for the origin `Age`).
  Revalidation is an origin response like any other: a `304` round
  trip feeds the same corrected age into the freshened object
  (`refreshFrom304` had been re-parsing the bare `Age` header), so a
  slow-origin `304` no longer restores full freshness to validators
  that were already response_delay seconds old.
- **A `Vary`-variant miss now reuses the stored resolver's `ETag`
  upstream.** RFC 9111 §4.3.1 allows a cache that cannot use a stored
  response (the request's `Vary` values differ) to still combine the
  stored entity-tag into the forwarded request — the origin then
  either answers `304` (the stored representation is proven current
  for this request: it is served as a `200`, or as a `304` when the
  client's own conditional was among the validated tags, per the
  complement of the spec's MUST-generate-200 clause) or delivers the
  full response, which fills the request's variant as an ordinary
  miss. A client-supplied `If-None-Match` is unioned with the stored
  tag instead of replaced (a bare `*` wildcard is forwarded verbatim —
  unioning it would be invalid field syntax). Requests carrying
  `Authorization` or `Cookie` never reuse another requester's stored
  validators (ADR-0052 posture); they fetch unconditionally as before.
  Upstream errors fall back to the unconditional fill; the attempt is
  never singleflight-shared with plain misses (a follower would
  receive a `304` with no usable response in scope).
  Cross-requester guards, hardened in review: the unioned list is
  only trusted when the origin's `304` names the stored resolver's tag
  (or the resolver's tag was the only condition sent upstream) — a
  `304` that names the client's own tag answers the client with its
  `304` and leaves the store untouched, and a `304` that names neither
  falls back to the unconditional fill, because the stored body was
  never proven current for this request. The served `304`-merged
  response is also never re-stored: RFC 9111 §4.3.4 limits freshening
  to stored responses that could have been chosen for the request, so
  the resolver's own variant keeps its own freshness clock instead of
  riding a window bought by a different requester's validation.
  Fixes the `cache-tests` `conditional-etag-vary-headers-mismatch`
  failure.
- **An origin `304` answering a cold miss is no longer stored.** The
  miss path forwards the client's `If-None-Match` verbatim; when the
  origin answers `304` on a cold cache, that bodiless response was
  previously stored as a cacheable object and later re-served as a
  `304 X-Cache: HIT` to unconditional clients. A `304` is only ever
  valid in reply to a conditional request (RFC 9110 §15.4.5) and
  carries no body, so it now reaches the requesting client but never
  the store — the Map, bytes, and POST-response gates all refuse it.

### Dependencies

- **fasthttp v1.75.0 → v1.76.0: HTTP framing hardening with no hit-path
  cost.** The data-plane HTTP stack gains fixes that align with our own
  smuggling defenses (RFC 9110 §7.6.1): requests carrying both
  `Content-Length` and `Transfer-Encoding` no longer reuse the
  connection, outgoing messages synchronize raw `Content-Length` with
  the body and reject conflicting framing headers, multipart epilogues
  are drained before connection reuse, and rejected TLS connections no
  longer stall the accept loop. Trailer parsing is no longer quadratic
  in the number of trailer names (CPU-amplification fix).
  `Accept-Encoding` now matches complete tokens and `Expect:
  100-continue` matches case-insensitively, both of which tighten
  upstream-conformance behavior. Verified locally: all zero-alloc
  hit-path gate budgets hold (`Reactor_Hit`, `Handler_CacheHit_…`,
  `H1Parse_Get`, `FastPath_*`) and ns/op on the hit path is unchanged
  within noise on darwin/arm64.
- **klauspost/compress v1.20.1 → v1.20.3: zstd decode security fix.**
  v1.20.2 fixes a `DecodeAll` crash on specially crafted input
  (GHSA-fpmh-frq8-7rj8) and tightens s2/dictionary input validation;
  v1.20.3 speeds up zstd and huff0 encode/decode, mostly on arm64.
  bouine does not import compress directly (it rides along with
  fasthttp), so the fix is defense-in-depth for any compressed-body
  handling below the cache.
- Routine indirect refresh: `grpc-gateway` v2.32.0 (gateway header
  spoofing and path-unescape fixes), `prometheus/common` v0.72.1,
  `tidwall/gjson` v1.20.0, `molecule-man/go-brrr` v1.3.0,
  `golang.org/x/{net,text}`, and `google.golang.org/genproto`
  datestamps. `govulncheck` is clean on the refreshed graph.

### Observability

- **Cache-layer log records now carry `upstream_pool` and `route`
  structured metadata.** Every warn/error/info/debug record emitted by
  the cache handler (vary cap exceeded, vary drift, cache lookup
  error, stayin-alive stale serving, streaming copy errors, peer
  fetch fallbacks) is attributed to the route and upstream pool that
  produced it, so operators no longer have to correlate a bare
  `primary_key` back to a route by hand. `upstream_pool` follows the
  metrics label conventions: the configured pool name, or `_default`
  for pool-less routes (e.g. static files), keeping log records
  joinable with the `bouine_requests_total` series.

### Performance

- **Vary pages no longer sit in RAM twice (ADR-0068, #824).** Every
  cacheable response with `Vary` was stored with its full body under
  the variant key AND as a byte-for-byte clone under the primary key
  (the "Vary resolver") — measured at 2.03x the hot-tier bytes of an
  identical no-`Vary` workload, plus a second disk copy above the warm
  threshold. The resolver is now metadata-only: it keeps the stored
  `Vary` list and validators but no body, and links its mirror variant
  via the new `PairedKey` (warm codec v7; v6-and-older blobs decode as
  legacy resolvers that still serve their own body). The resolver-304
  path serves the mirror's bytes, falling back to the ordinary fill
  when the mirror is gone from both tiers; resolvers no longer
  register for proactive refresh (one fewer origin fetch per `Vary`
  URL per TTL) and always warm-back so restarts restore variant
  routing. In strong mode, a node with no local Vary context now
  resolves variants legitimately: the primary key's owner answers the
  bare ask with the resolver metadata, and the requester re-asks the
  variant's owner with a real vary-key assertion — where it previously
  converged only through the resolver-body leak closed by this change.
  The fast path hands its fetched resolver to the slow path
  (`RawRequest.OwnerResolver`, transferred by the h1parser) so the
  identical bare ask is never repeated, and the answer class is
  observable via `bouine_peer_fetch_resolver_answers_total{side}`
  (owner answers and completed two-step resolutions).

### Fixed

- **Streaming fills stored the Vary resolver with a non-blank
  `VaryKey`.** The slow path blanks the primary-key resolver's
  `VaryKey` by protocol — the peer-fetch and fast-path gates classify
  resolvers by it — but the streaming fill path (the default cold-miss
  route) skipped the blanking, so streamed resolvers carried the
  variant's vary-key hash and could leak through those gates. Every
  fill now goes through one `buildResolver` constructor that blanks
  `VaryKey` (ADR-0068).
- **Cluster-wide URL purges missed peer-put variants (RFC 9111
  §4.4).** A variant stored on its owner via the write-to-owner RPC
  never entered the owner's variant set — the fill ran on another
  node, and the registration callback was only wired when some route
  enabled refresh-before-expiry — so the broadcast purge deleted the
  primary entry but left the variant alive. Variants now carry their
  primary key (`PairedKey`) and are registered on the owner
  regardless of refresh config; the registration's stale-incarnation
  reconciliation no longer wipes variant sets on nodes that own the
  variant but not the primary (ADR-0068). Peer-put registration
  always succeeds — the write-to-owner RPC has already stored the
  variant, so an untracked one would be purge-proof; the set may
  exceed `max_variants` via peer-put registrations, bounded by SIEVE
  eviction and the dead-variant sweep, while local fills keep the
  cap as a storage refusal. The cluster-mode reconciliation now
  prunes per-variant liveness instead of wiping the set when the
  primary is locally absent (a node may store a primary's variants
  without the primary — independent ring assignments; a wholesale
  wipe there deleted live purge registrations), and a URL purge now
  consults every route handler's tracked variants instead of
  stopping at the first that reports the key owned — a locally
  tracked variant under another route survived the purge before
  (RFC 9111 §4.4). Both were caught by the new cluster poisoning
  e2e suite in `test/integration`.
- **Peer-put objects were registered for a refresh that could never
  run.** The write-to-owner RPC delivers an `api.Object`, which
  carries no URL, yet its store-side callback registered the object
  for proactive refresh; the refresh executor rebuilds its fetch from
  the registry entry's URL, so every such refresh fired an empty-URI
  fetch that failed locally and retried until the TTL lapsed —
  scheduler churn and error metrics, never a refresh. Registration
  now requires a request URI; peer-put objects keep request-driven
  revalidation (SWR/SIE/stale-on-hit), the strong-mode refresh path
  (ADR-0068).

## [0.5.29] - 2026-10-19

### Performance

- **The peer variant check no longer allocates.** When a peer answers
  with a Vary-carrying object, both the H1 fast path and the slow path
  confirm that the peer's variant matches the requesting client. That
  check used to copy the request headers into a map, split the Vary
  list, and format the hex key on every peer hit. It now reads the
  headers in place and hashes into a stack buffer, then compares the
  result to the stored key. Inputs that do not fit (more than 16 Vary
  fields, a hash input over 256 bytes, or non-ASCII field names) fall
  back to the previous code. The stored key format is unchanged, and a
  fuzz test pins parity with the previous implementation on every
  input. `FastPath_PeerHitVary` drops from 253 ns, 88 B, 6 allocs/op
  to 153 ns, 0 B, 0 allocs/op on Apple M5 (−40%), and its
  `make bench-gate` budget is lowered from 7 to 0. Header-map lookups
  by non-canonical names (such as lowercase Vary fields) no longer
  allocate either.
- **Peer fetches on a healthy cluster no longer take the circuit-breaker
  lock.** Every peer fetch and write-to-owner RPC checked and cleared the
  per-address failure breaker under a single process-wide mutex, so
  concurrent peer RPCs serialized on it twice each. When no address has
  recorded a failure, both checks now return after one atomic load; the
  mutex is only taken once some address is failing, and trip, cooldown
  and recovery behave as before. Under parallel load the per-RPC breaker
  bookkeeping drops from 146 ns to 0.3 ns on Apple M5. Each peer fetch
  also allocates one object less (28 to 27 allocs/op), because releasing
  the fetch slot no longer goes through a heap-allocated closure.
- **Outbound TCP Fast Open on origin and peer connections
  (`TCP_FASTOPEN_CONNECT`).** bouine already supported server-side TFO on
  its listeners (`listen.tcp_fast_open`); the outbound side was missing:
  every fresh origin or peer connection paid a full handshake before the
  first request byte. The origin pool's shared and SSE clients
  (`connect.tcp_fast_open`, default disabled — opt-in, Linux 4.11+), the
  peer-fetch/put pipeline clients, and the invalidation-broadcast fan-out
  client (`cluster.peer_tcp_fast_open`, same opt-in default) now set
  `TCP_FASTOPEN_CONNECT` before connect when enabled, so with a
  kernel-cached TFO cookie the first request bytes ride in the SYN packet
  — one full RTT saved on every fresh connection. The option is
  advisory: origins or peers without TFO never issue a cookie and the
  dial silently falls back to the regular handshake, so there is no
  penalty for enabling it (bouine↔bouine peer dials can use TFO
  end-to-end when both peers opt in — `cluster.peer_tcp_fast_open` on
  the dialing side, `listen.tcp_fast_open` on the answering side — and
  peers' kernels need `net.ipv4.tcp_fastopen` to include the server
  bit). The kernel is probed once at startup
  (`platform.TCPFastOpenConnectSupported`) and the option is left
  unwired when unsupported, logging one warn line; per-socket failures
  are best-effort and never fail a dial. Loopback peer-RPC benchmarks
  are unchanged (benchstat n=10, 0 allocs/op change); the per-dial cost
  is one setsockopt on connection establishment, amortized to ~0 by
  connection pooling. Layering note: `internal/origin` and
  `internal/cluster` declare the `DialControl` injection point
  themselves (depguard keeps them off `internal/platform`); `cmd` wires
  it.
- **Release artifacts now build at `GOAMD64=v3` / `GOARM64=v8.1`
  microarchitecture floors.** The container image (Dockerfile) and the
  linux release binaries (release + nightly workflows) were building at
  Go's baseline levels (`GOAMD64=v1`, `GOARM64=v8.0`), leaving AVX2 /
  BMI2 (amd64) and LSE atomics + CRC32 instructions (arm64) unused on
  every production CPU. `v3` covers every x86 server core since Haswell
  (2013); `v8.1` covers Graviton2, Ampere Altra and every later arm64
  server core. Darwin binaries stay at baseline — they run on mixed
  dev-laptop fleets where performance is not the product. darwin/arm64
  (Apple M5) benchstat, n=10, `GOARM64` v8.0 → v8.1 (LSE atomics on the
  atomic-heavy hit path): `FastPath_Hit` −5.9%, `Evaluate_Hit` −2.8%,
  `HotStore_Get_Hit` −2.7%, `SIEVE_Access` −2.8%, `H1Parse_Get` −2.0%,
  zero B/op or allocs/op change on every gated benchmark; all
  `make bench-gate` budgets pass unchanged at v8.1. linux/amd64
  `GOAMD64` v1 → v3 was measured under QEMU TCG emulation (directional
  only; native validation happens on the self-hosted bench-gate runner
  at merge): focused hot-path geomeans −9.3% (cache), −5.6% (storage),
  −1.6% (h1parser). The bench-gate runner itself keeps baseline levels
  so gate comparisons stay apples-to-apples; both variables are
  overridable (`--build-arg` / workflow edit) for older fleets.

### Changed

- **The default `cluster.peer_fetch_concurrency` rises from 4 to 16.**
  Slot capacity is slots divided by peer-RPC hold-time, and four slots
  sit at the queueing knee on 3-node clusters of the 6k req/s class,
  where any peer-RPC slowdown cascades into shed-runaway and origin
  ejections. Deployments that pin the key are unaffected; the 128-slot
  cap and the 64 MiB per-fetch decode limit still bound worst-case
  memory.
- **TCP Fast Open now defaults to disabled on every surface.** All
  three TFO settings — `listen.tcp_fast_open` (server side, data-plane
  listeners), `connect.tcp_fast_open` (origin-bound dials), and
  `cluster.peer_tcp_fast_open` (peer-bound dials) — now stay off when
  unset. Previously an unset key meant "enabled" (listener-side since
  v0.2.6; outbound since it landed earlier in this release cycle).
  **Operator-visible change:** deployments relying on the old default
  and wanting the saved RTT on fresh connections must set the keys
  explicitly (`listen.tcp_fast_open: true`, `connect.tcp_fast_open:
  true` per upstream pool, `cluster.peer_tcp_fast_open: true`). The
  option remains Linux-only (no-op elsewhere) and advisory — dials and
  accepts never fail because of it.

### Fixed

- **Release images and linux/amd64 binaries no longer build at
  `GOAMD64=v3`; amd64 artifacts return to the `GOAMD64=v1` baseline.**
  Measured on the stress cluster, the v3 codegen costs ~45% peer-RPC
  hold-time p50 with erratic tails at identical CPU per request, and
  it collapses the peer-fetch queueing knee where v1 holds. There is
  no offsetting gain: fasthttp/xxhash SIMD paths are runtime
  CPU-dispatched, so v1 loses nothing claimed for v3. `GOARM64=v8.1`
  stays (LSE atomics, a natively measured win). Operators wanting v3
  can pass `--build-arg GOAMD64=v3` after re-validating on their
  hardware. ADR-0060 has the measurement detail.

- **Upstream timeouts now return 504, not 502.** A fetch against an
  upstream pool that times out (dial, response-header, or the per-route
  fetch deadline) surfaces as `504 Gateway Timeout` per RFC 9110
  §15.6.5, with the body "upstream timeout" and the usual X-Cache /
  X-Cache-Source attribution. Every other upstream failure (refused,
  reset, DNS) keeps `502 Bad Gateway`. The timeout classification is
  the same string the `bouine_origin_connection_errors_total` reason
  label carries, so the wire status and the metric agree. Covers the
  cached data plane (miss, BYPASS, revalidation, invalidating proxy)
  and the uncached proxy path; the `only-if-cached` 504 and the
  no-client 502 branches are unchanged. The invalidating-proxy path
  also had its attribution headers written before `ctx.Error`'s
  response reset, wiping them; they are now written after it, matching
  the sibling paths.
- **Bans no longer poison objects stored after them** (regression in
  v0.5.13). A ban registered without `created_at` — how the admin
  `/v1/ban` endpoint issues bans — treated every object as subject
  forever, including objects stored long after the ban. An over-broad
  ban (e.g. `host_regex: ".*"`) therefore permanently banned every
  later cache fill. Per RFC 9111 §4.4, invalidation only removes
  responses that existed at invalidation time; objects stored after
  the ban's registration are now exempt on all snapshot paths
  (literal sets, anchored prefixes, and opaque regex bans).
- **`ttl_override` no longer pins error responses fresh.** A route with
  `ttl_override` applied the override to *every* storable response,
  including errors: an origin that opts a 404 into negative caching
  (`Cache-Control: public, max-age=30`) got cached for the full override
  duration (30 minutes instead of 30 seconds on affected routes), and
  `negative_ttl` policies were bypassed entirely. The override now gates
  on status < 400: success and redirect responses keep the ADR-0011
  behavior, while error responses follow the negative-caching TTL ladder
  (origin explicit freshness > `negative_ttl` > heuristic > `ttl_default`),
  matching the protection `ttl_default` already had. **Operator-visible
  change:** storable errors on `ttl_override` routes now expire per the
  ladder instead of the override — bouine-config owners should re-check
  routes that pair `ttl_override` with `negative_ttl` (ADR-0059).
- **The request-head terminator scan no longer allocates when PGO
  inlining engages.** With the committed profile, the Go compiler
  raised the inline budget enough to inline the h1 reactor's
  `findHeaderEndFrom` into the connection-advance loop, and the
  per-call `[]byte("\r\n\r\n")` conversion it carried escaped to the
  heap: +1 alloc per request on the reactor hit path
  (`Reactor_Hit`/`Reactor_Hit_Metrics` benches went 0 → 1 allocs/op
  under `-pgo`). The terminator is now a package-level slice, which
  keeps the scan allocation-free at every inline depth; all 35
  `make bench-gate` alloc budgets stay at their committed values with
  the profile installed.

### Added

- **Profile-Guided Optimization: a committed `cmd/bouine/default.pgo`
  profile is now picked up by every build of the main package
  (ADR-0060).** The profile is a
  composite captured from three load-test traffic legs (hit-only,
  miss-storm, mixed-realistic) via the admin pprof endpoints, so both
  hit-heavy and miss-heavy deployments are represented. `make
  pgo-refresh` re-captures and merges it; the `release-pgo.yml`
  workflow rebuilds the load-test image and pushes a freshly captured
  profile onto every `chore(release): prepare vX.Y.Z` PR before the tag
  is cut, so the capture always profiles the release candidate's own
  code. The load-test config now enables `admin.pprof_enabled: true`.
  Allocs/op budgets are unaffected.
- `bench/pgo/run.sh` + Make targets `pgo-capture`, `pgo-merge`,
  `pgo-refresh`, `pgo-verify` manage the profile lifecycle.

## [0.5.28] - 2026-10-09

### Performance

- **`bouine-cache/xxhash` bumped v3.0.0 → v3.0.1 — XXH3-128 hot loops
  unrolled for register allocation** — the upstream fork's scalar unroll
  keeps the eight hash accumulators in registers instead of spilling
  them every lane (the same unroll the official C reference uses).
  Output is bit-for-bit identical, so cache keys and stored objects stay
  valid across rolling deploys. Hit-path benchmarks (`benchstat`, n=10,
  Apple M5): `FastPath_Hit` −7.8%, `Evaluate_Hit` −7.5%,
  `H1Parse_Get` −4.6%, `Reactor_Hit` −3.7%, `BuildKey` family −4–6.5%,
  `BuildKey_LongURL` −8.1%; upstream microbench: XXH3-128 +68% geomean
  throughput. Zero B/op and allocs/op change on every gated benchmark;
  all 35 `make bench-gate` budgets pass unchanged. v3.0.1 also adds a
  permanent differential test with 2028 C-reference vectors from
  `xxhsum 0.8.4`, hardening the fork against future hash drift.

### Added

- **`connect.preserve_host` keeps the request's own Host header on
  origin-bound fetches.** The origin pool's fetch paths
  (`PoolFastClient.doSingleFetch`, the hedged duplicate, and the
  `FastHandler` bypass) rewrite the request URI to absolute form
  (`http://pool-target/...`), and fasthttp's `Request.Write` then
  replaces the outbound Host header with the URI's host — the pool
  target — whatever Host the request carried. Origins that derive
  behaviour from the request Host (market/country selection,
  virtual-host routing) therefore saw the pool target instead of the
  public hostname. A `preserve_host: true` pool sets fasthttp's
  `UseHostHeader` flag on every origin-bound fetch, so the request's
  own Host header (which the cache handler sets to the client's
  Host) reaches the origin. The dial target is always the configured
  pool target — only the wire-level Host header changes — and the
  cache key, `Vary` variant key, `X-Bouine-Host` attribution,
  ban/purge matching, and `request.forwarded` are untouched (the flag
  lives on the outbound copy only). Default `false`: host-blind
  origins keep the historical behaviour exactly, and
  `request.forwarded: forwarded.host` remains the telling mechanism
  for origins that read `X-Forwarded-Host`. Pinned by wire-level unit
  tests (default keeps the pool target as Host, preserve_host
  forwards the request Host, the hedge duplicate keeps it too, the
  `FastHandler` proxy path keeps it) and by integration tests on a
  `preserve_host` cluster against an origin that echoes its received
  Host.

### Security

- **Toolchain and `golang.org/x/net` upgraded for GO-2026-6605…GO-2026-6617**
  — the pinned Go toolchain (`go 1.27.1 → 1.27.2`) fixes the stdlib
  advisories (`crypto/tls`, `mime/multipart`, the `net/http` HPACK
  encoder race); `golang.org/x/net v0.59.0 → v0.60.0` fixes the
  `golang.org/x/net` halves. The same PR syncs every pin of the old
  version: `GO_VERSION_STAMP` (`.pre-commit-config.yaml` — it keys the
  CI prek cache), `GO_VERSION` in `ci.yml`/`nightly.yml`/`release.yml`,
  and the `golang:1.27.2-bookworm` build-stage image (digest-pinned) in
  the `Dockerfile`. `govulncheck ./...` is clean on 1.27.2 + v0.60.0.

### Fixed

- **The SSE no-client 502 lost its `X-Cache: BYPASS` header to the response
  reset** — in `handleSSE`'s no-`FastClient` branch, the attribution
  headers were written *before* `ctx.Error`, whose `Response.Reset()` wipes
  every response header, so the 502 shipped with neither `X-Cache` nor
  `X-Cache-Source` and the metrics layer classified it as `MISS` (not
  BYPASS). The reset now runs before the headers are written, matching the
  sibling 50x branches. A duplicated `X-Cache` set in the same branch was
  removed.
- **The no-client-no-upstream 502 is back on the `bouine` source slot
  (was briefly `origin`)** — the preceding BYPASS-attribution change had
  labelled the "no fast client configured and no upstream" 502 with
  `X-Cache-Source: origin`, but no fetch was ever dispatched toward an
  origin; by the same predicate as the shed 503 and the only-if-cached 504
  (nothing dispatched → empty wire source, metrics label `bouine`) the
  misconfiguration 502 now keeps the empty source. Fetch-error 502s — where
  an origin fetch was attempted and failed — keep the `origin` attribution.
  Series-identity note: the `BYPASS`/`origin` series for this population
  (misconfigured deployments only) moves to `bouine`.
- **The closed `source` label set is now pinned by a cross-invariant test**
  — `metricSourceSlots`, `sourceIndex`, `sourceIndexBytes`,
  `normaliseSource`, and the middleware index switch were four hand-synced
  encodings of one set (`sourceIndexBytes` had already drifted: no
  `bouine` case). `TestSourceLabelSetClosed` declares the set once, as
  data, and fails the build when any encoding drifts again.
- **BYPASS traffic is attributed to `origin` on the data-plane metrics** —
  BYPASS responses are proxied uncached from the upstream, but no bypass
  path ever set `X-Cache-Source`, so the whole BYPASS population landed on
  the `source` axis's default slot (rendered as the unnamed/"Value" series
  in dashboards). Every bypass branch — streamed origin fetch, SSE, the
  upstream-in-process fallback, and their 502 dispatch-error variants —
  now carries `X-Cache-Source: origin`, matching the miss paths' origin
  attribution; the shed 503 keeps the empty source (the origin was never
  reached).
- **The `source` label's default slot is named `bouine` instead of the
  empty string** — responses bouine synthesized itself (the only-if-cached
  504, the shed 503) previously carried `source=""` on
  `bouine_requests_total`/`bouine_response_bytes_total`, which dashboards
  rendered as an unnamed "Value" series. The label now reads
  `source="bouine"` — the same named-fallback pattern as `upstream_pool
  "_default"` and `traffic_class "unclassified"` — while the wire
  `X-Cache-Source` value stays empty for those responses. This is a
  series-identity reset: the former `source=""` series and the BYPASS
  series move to their new labels, so `rate()` queries show one gap window
  at the deploy boundary.

## [0.5.27] - 2026-10-07

### Fixed

- **Collapsing flights are keyed on the response's declared variation
  dimensions instead of the primary cache key (ADR-0057)**: on a cold
  miss, two requests differing only in a selector header could
  collapse onto one leader and every follower received the leader's
  variant body. Warm flights keep the lookup key; cold flights on a
  declared route extend the key with the declared headers; cold
  flights on an include-free route are refused (one extra origin
  fetch per concurrent caller, first fill only).
- **`bouine_peer_fetch_duration_seconds` no longer truncates sub-millisecond
  peer fetches to 0**. `PeerFetcher.Fetch` observed
  `time.Since(start).Milliseconds()/1000`, flooring sub-ms RPCs to 0;
  since ~95% of production peer fetches complete under 1 ms, the
  `bouine_peer_fetch_duration_seconds` histogram collapsed p50/p95 into
  the zero bucket and the "Peer fetch latency p99 by pod" panel rendered
  them flat at 0. The histogram now observes the untruncated
  `lat.Seconds()`. `PeerFetchStats`' `AvgLatMs` readout and the
  `dur_ms` log field keep integer-ms resolution.
- **`metrics.traffic_classes` validation reports every invalid field
  at once** — aligned with the errCollector behaviour the other config
  sections already use: findings append (no early return), each
  anchored to its own FieldError path
  (`metrics.traffic_classes[i].name` / `.hosts[j]`), instead of the
  first invalid class aborting startup with an unprefixed error.

### Added

- **Vary-declaration drift detection at revalidation (ADR-0058)**.
  An origin that changes its `Vary` under a live cache previously left
  variant keys computed under the abandoned surface until TTL —
  serving wrong-variant HITs. Every revalidation now compares the
  stored declaration against the fresh response's as field sets and,
  on a change, purges the primary key (resolver and variants).
  `bouine_vary_drift_total` is the operator signal (expect a
  one-cycle hit-ratio dip per drifted key).
- **Wildcard-host and regex-path route matching (issue #772,
  ADR-0056)**. `routes[].match.host` now accepts a leading `*.`
  wildcard (suffix match anchored on the label boundary —
  `*.staging.example.com` covers the whole per-PR subdomain tree,
  never the bare suffix host), and a new `routes[].match.path` accepts
  an anchored RE2 pattern (`^/[a-z]{2}-[a-z]{2}/l/campaign-.*$`) for
  path classes a prefix cannot express. `path` and `path_prefix` are
  mutually exclusive; `config.Validate` rejects invalid regexes,
  unanchored patterns, oversized patterns (> 512 B), control bytes,
  and any host wildcard that is not the single leading `*.` form.
  Regexes compile once at startup, so route resolution never pays
  compile cost; prefix-only route tables keep their zero-alloc
  hit-path gates unchanged (the new
  `BenchmarkGate_RoutedFastPath_Hit_WildcardHost` gate pins the
  wildcard form at 0 allocs/op; the regex form is measured by an
  ungated benchmark — 0 allocs/op steady state, not budget-guaranteed
  for arbitrary operator patterns). A later route fully covered by an
  earlier one (host, path, and methods all covered) is dead config and
  is reported at Error level at boot while boot proceeds, mirroring the
  traffic-class shadow report (ADR-0047); detection is conservative and
  stays silent on undecidable regex-vs-prefix pairs. Admin purge/refresh
  key building (`MatchByHostPath`), the H1 fast path, the dashboard
  route tables, and the config insights all resolve through the same
  matcher, and route names auto-derive with the regex shown verbatim.
  Regex and wildcard routes reduce `route`-label and config cardinality
  versus the per-host/per-page route explosion they replace.
- **`request.forwarded` per-route client-identity injection (issue
  #769)**. Opt-in per-route block that injects `X-Forwarded-For`
  (appends the address of bouine's immediate peer — the edge — to the
  carried chain, never rewriting existing entries),
  `X-Forwarded-Proto` (the scheme bouine received the request on, not
  the scheme to origin), `X-Forwarded-Host` (the received Host, for
  multi-host origins and `include_host: false` deployments), and `Via:
  1.1 bouine` (RFC 9110 §7.6.3) onto origin-bound requests: miss,
  invalidating proxy (POST/PUT/DELETE), bypass, revalidate,
  streaming/SSE, and the background fetchers. The hit path is
  untouched, the headers never join the cache key or the stored
  request headers (threat-model T06), client-supplied chains are
  append-only untrusted input (T04), and the XFF/Via chains are capped
  at `max_append` entries (default 5, range 1..64) and the 8 KiB
  per-header budget (T37). Background fetches (SWR revalidate,
  refresh-before-expiry, shed refill) inject proto/host/Via from the
  captured request but deliberately do not append
  `X-Forwarded-For`: there is no live peer, and replaying the
  original requester's address would attribute one user's identity to
  an anonymous refresh. Mutually exclusive with `header_set` entries
  targeting the same header; requires a pool (rejected on static
  routes).
- **Compact `request.forwarded` forms and `route_defaults`**. The
  forwarded block accepts four YAML shapes: the `standard` preset
  (all four headers, one line), a token list
  (`forwarded: [client_ip, proto]` — exactly these headers), the
  explicit opt-out (`forwarded: false` / `none`), and the original
  mapping. A new top-level `route_defaults` block
  (`route_defaults.request.forwarded`) declares the default once for
  every route instead of repeating it per route; routes inherit it
  wholesale, override it with a preset/token list, combine with it
  field-by-field via the mapping form (OR; only `max_append` falls
  back), or opt out with `none`. `route_defaults` accepts only
  `request.forwarded` today — other route fields are rejected at
  decode so their merge semantics get designed when needed. Static
  routes ignore an inherited default (no origin-bound request exists);
  validation (pool requirement, `header_set` conflict, `max_append`
  bounds) runs on the resolved value.
- **`traffic_class` metric label (issue #707, ADR-0047)** — a new
  `metrics.traffic_classes` config section declares up to 8 named
  traffic populations matched by host patterns (exact, leading `*.`,
  or trailing `.*`/`*`; declaration order is precedence). The label is
  added — always present, values exclusively from the configured set
  plus the `unclassified` fallback — to `bouine_requests_total`,
  `bouine_request_duration_seconds`, and
  `bouine_response_bytes_total`, enabling per-population hit-ratio,
  latency, and saved-bandwidth queries inside one instance. Access
  logs gain a matching `traffic_class` attribute. Zero allocations on
  the hit path; the label set is closed and spoof-proof by
  construction.
- **Boot-time traffic-class shadow detection (ADR-0047)** — a host
  pattern in a later class that an earlier class fully shadows (it can
  never match under declaration-order precedence) is reported at Error
  level at startup; boot proceeds and first-match precedence is kept.
- **Cardinality exception (ADR-0047)** — `bouine_requests_total`
  crosses the AGENTS.md §9 10 000-series line whenever
  `pools × (1 + #classes) > 57`; the overage is opt-in (no configured
  classes ⇒ no multiplication) and documented with the
  `metric_relabel_configs` mitigation in the native-histogram runbook.
- **`cache.bypass_on_user_agent` per-route pattern list and
  `route_defaults.cache.bypass_on_user_agent` inheritance (ADR-0055,
  issue #771)**. When configured, a request whose `User-Agent` matches
  one of the `*`-glob patterns never touches the cache on that route:
  no lookup, no storage, no in-flight sharing — the request proxies to
  origin with headers preserved, attributed `X-Cache: BYPASS` /
  `cache_result="BYPASS"` (the `cache.bypass_on_cookie` contract,
  ADR-0054, triggered by the UA instead of a cookie). Built for
  layered deployments (client → edge → bouine) where the edge already
  bypasses its own cache for a verified crawler (e.g. a shopping-feed
  bot that must see current product data): without mirroring the rule,
  bouine would serve its own stored copy and silently defeat the edge
  rule's freshness intent. Patterns are matched case-insensitively
  against the full UA string — an exact pattern matches the whole
  string (`*Bot*` for substring semantics); `*` matches any run of
  bytes including `/`; validation caps the list at 16 entries / 256
  bytes each and rejects lone `*`, `**`, `?`/`[`/`]`/`\`, bytes outside
  graphic ASCII 0x21-0x7E (spaces included — real UA strings contain
  spaces, so an exact pattern could never match one; use the `*Bot*`
  substring form), and duplicates. The pattern list can be declared once under
  `route_defaults.cache.bypass_on_user_agent` instead of repeated per
  route: a route without its own list inherits the default wholesale,
  a route's own list replaces it (never a union), an explicit empty
  list (`[]`) opts the route out, and static routes inherit nothing;
  an invalid default is reported once at `route_defaults`' own path.
  The UA is spoofable client input (threat-model T52): a spoofed UA
  merely costs an origin fetch (same as a `no-cache` request) — bypass
  never invalidates, evicts, or stores anything. The H1 fast path
  declines matching requests (falls through to the slow path's bypass
  branch); pattern-less routes pay one nil check, so the zero-alloc
  hit-path gates are unchanged. Default off: RFC 9111 semantics and
  the cache-tests score are untouched; invalidating methods
  (POST/PUT/DELETE) keep invalidating the shared key.
- **`cache.bypass_on_cookie_names` per-route list (issue #768)**. A
  request carrying any listed cookie name bypasses the cache
  entirely — same contract as `bypass_on_cookie` (no lookup, no
  storage, no in-flight sharing, `X-Cache: BYPASS`) — while requests
  carrying only unlisted cookies participate in the cache per RFC
  9111. On cookie-personalized SSR routes the presence trigger is
  too blunt (ubiquitous analytics/consent cookies turn it into
  "cache off"); this knob scopes the bypass to the session/debug
  cookies. Matching is on the cookie-name token (case-insensitive,
  never a substring or a value), after OWS trimming — a listed
  cookie matches in every "; "-separated position, and on every
  repeated Cookie field line (the slow path scans fasthttp's
  PeekAll because Peek returns only the first line until cookie
  collection; the H1 fast path scans each line the h1parser keeps
  individually). Capped at 16 names, mutually exclusive with
  `bypass_on_cookie`.
- **`cache.key.cookie_presence` per-route list (issue #768)**. Each
  listed cookie name contributes one presence bit (present/absent,
  never the value) to the Vary variant key — the CDN `check_presence`
  equivalent for origins that render different content depending on
  whether a consent/analytics cookie exists. Presence rides a
  synthetic Vary field unioned into the stored VaryValue, so
  store/lookup pairing, peer-gate assertions, 304 revalidation, and
  the refresh registry replay hash the same bits everywhere. Every
  request representation canonicalizes repeated Cookie field lines
  to the RFC 6265 §4.2 form before the bits are computed (the new
  `header.Map.CookieAll`), so a presence bit never depends on which
  line a cookie landed on. The refresh registry now saves the
  Cookie header on presence-keyed routes so the background-refresh
  replay cannot skew the VaryValue/VaryKey pair. Capped at 16 names,
  mutually exclusive with both bypass knobs.
  `docs/architecture.md` §3.4's stale `cache.cookies.key` reference
  corrected to the implemented surface.

### Fixed

- Cookie-bypass and presence-keying correctness on multi-line and
  non-first-position cookies (review of #773): the
  `bypass_on_cookie_names` scanner rejected a listed cookie whose
  name arrived with a leading separator space (the length gate ran
  before OWS trimming, so `" session_id"` never matched — real
  browsers put the session cookie last in one `"; "`-joined line,
  meaning the knob almost never fired and the personalized response
  was stored and served to other users); the slow-path gate saw
  only the first Cookie field line (fasthttp's Peek pre-collection)
  so a listed cookie on a later line was served from cache; and
  presence bits hashed over a `", "`-joined Cookie value
  (header.Map.GetAll), folding the second line's pairs into the
  first line's last value — the peer gate then rejected every
  presence-keyed exchange of a multi-line cookied request. All
  three are pinned by new regression tests covering every position,
  real 2-line wire shapes, the peer-gate assertion, the refresh
  replay, and cross-representation key parity.

### Changed

- **Metric series identity reset** — adding the `traffic_class` label
  changes every data-plane series' identity; expect one `rate()` gap
  window at the upgrade boundary (see the upgrade note in
  docs/runbook/native-histogram.md).

## [0.5.26] - 2026-10-05

### Added

- **`cache.bypass_on_cookie` per-route flag (ADR-0054, issue #762)**.
  When enabled, a request carrying any non-empty `Cookie` header never
  touches the cache on that route: no lookup, no storage, no in-flight
  sharing — the request proxies to origin (Varnish `return (pass)` on
  `req.http.Cookie`). Designed for personalized SSR HTML: an origin
  that renders per-user content from the request cookie must never see
  its response stored under a shared key (served to other users) or
  handed to a concurrent singleflight follower (another user's body
  in-flight). Default off: cookied requests participate in the cache
  per RFC 9111, and the cache-tests `other-cookie` optimal case keeps
  passing. SSE-intent requests keep live-stream semantics; invalidating
  methods (POST/PUT/DELETE) keep invalidating the shared key. Flag-on
  routes pay one Cookie-header presence check; flag-off routes one
  Peek.
- **Dashboard insight `config-cookie-bypass-missing`** (ADR-0054).
  The dashboard now counts cookie-bearing requests per route
  (`RouteStat.Cookied`, dashboard ring only — no new Prometheus
  label) and fires a MED insight when a route stores responses
  (`ttl_default`/`ttl_override` > 0) while ≥5% of its measured
  traffic carries a Cookie header and `bypass_on_cookie` is off —
  the personalized-SSR leak shape (origin reads the cookie, so the
  Set-Cookie storage block never fires). Surfaces the footgun
  without changing any default.

### Changed

- **Requests carrying a `Cookie` header no longer share in-flight
  origin fetches (ADR-0054)**. `collapseDenied` (the ADR-0052 gate
  that already refuses `Authorization`) now refuses Cookie-carrying
  requests too, unconditionally on every route: concurrent cookied
  misses on one URL each perform their own origin fetch, so a
  follower can never receive another user's in-flight SSR render.
  Cookied requests keep participating in the cache per RFC 9111 —
  stored responses are still served to them — so the cache-tests
  `other-cookie` optimal case keeps passing (it asserts sequential
  serving from store, never concurrent fetching). Anonymous requests
  keep collapsing bit-for-bit. Same-URL concurrent cookied bursts now
  cost one origin fetch per caller, bounded by the fetch semaphore
  and shed machinery — the same trade ADR-0052 made for authorized
  traffic.
- **All Go dependencies bumped**. `fasthttp` moves to the released
  `v1.75.0`, picking up the
  upstream hot-path work: one-pass validating header parsing, 8-byte
  scanning of header values/control bytes/target, memoized authority
  parsing, cached Date header line, writev-based response serialization
  for large bodies, fewer copies in header serialization, and
  redundant-deadline-skipping on client connections; the tag also
  carries a CL.0-style desync fix (unread streamed request bodies are
  drained or the connection closed), a zero-length suffix range fix,
  and a drain-vs-response ordering fix. Also bumps
  OTel 1.46 → 1.47 (PeriodicReader data-race fix, hex-table
  traceparent decoding), gRPC 1.83.2 → 1.84.0 (idleness-stuck RPC fix,
  STS token-leak fix), prometheus/common 0.71 → 0.72 (OpenMetrics 2
  encoding, faster JSON sample unmarshaling), klauspost/compress
  1.20.0 → 1.20.1, molecule-man/go-brrr 1.0.1 → 1.2.0,
  golang.org/x/net 0.58 → 0.59, and the genproto pins. The SSE
  fall-through test now pins the per-Write deadline re-arm contract
  rather than fasthttp's internal write granularity (upstream now
  coalesces the terminal chunk with the trailer section).

### Fixed

- **Data-plane invalidation now propagates across the cluster.** A
  `POST`/`PUT`/`DELETE` request (RFC 9111 §4.4 invalidation, including
  `Location`/`Content-Location`-derived keys) previously purged only the
  receiving node's local store. In strong mode an invalidating request
  landing on a non-owner left the owner serving stale content until TTL;
  in eventual mode every other node stayed stale. Invalidations from the
  data plane now broadcast to peers through the same batching pipeline
  (ADR-0044) as the admin purge API, in every cluster mode.
- **A `HEAD` exchange can no longer poison the cache with an empty
  body.** When a stale object was revalidated by a `HEAD` request and the
  origin answered `200` (content changed), the empty HEAD response was
  stored under the shared GET cache key, so every subsequent `GET` served
  an empty body as a cache hit until TTL expiry. In strong cluster mode
  the empty-body object was also forwarded to the key's owner, blanking
  the resource fleet-wide. The same poison was reachable through the
  background fetchers: a `HEAD` inside a stale-while-revalidate window
  (or a shed refill) scheduled an origin refresh whose empty-body
  response replaced the stored object. `HEAD` exchanges now never
  replace a stored object, and background refreshes remap `HEAD` to
  `GET` (RFC 9110 §9.3.2) so they reproduce the stored representation.
  Revalidation answered by `304` was and remains correct.
- **Large invalidation batches now propagate over gossip** (issue
  #754). Batches flushed at 256 events encoded to a single gossip
  frame of ~10 KiB — far above memberlist's ~1.4 KiB UDP gossip
  window — so the frame never fit any gossip round and was re-queued
  forever: eventual-mode clusters silently lost the whole batch's
  invalidations, and every cluster mode grew the gossip queue without
  bound. Batch frames are now split at flush time into standalone
  sub-frames (≤ 1,300 bytes each), and the gossip drain drops — with a
  `bouine_cluster_gossip_oversized_drops_total` metric — any frame
  that could never fit a gossip round, so a regression can no longer
  wedge the queue. HTTP fan-out is unaffected.
- Helm chart StatefulSet rolling-update settings are now passed through from
  `updateStrategy.rollingUpdate` as raw Kubernetes values. The default is an
  empty object, so the chart no longer emits the beta `maxUnavailable` field
  on GKE versions that silently drop it and cause permanent Argo CD drift.
  Existing overrides move `maxUnavailable` and `partition` under
  `updateStrategy.rollingUpdate`.
- **Unsafe methods (POST/PUT/DELETE) can never share an in-flight
  origin fetch** (ADR-0052, extended). They never did in practice —
  the dispatcher routes them to the invalidating proxy, which fetches
  directly — but that guarantee was purely structural: one dispatcher
  refactor away from leaking a POST into the miss pipeline, where the
  flight key is the cache key (method included) and two identical
  POSTs would merge onto one origin mutation, silently dropping the
  follower's body. The request-collapsing gate (`collapseDenied`) now
  denies every method outside the safe set (GET, HEAD, OPTIONS) in
  addition to `Authorization`-bearing requests, at every flight site.
  Zero behavioral change for GET/HEAD/OPTIONS traffic; zero added
  allocations on the anonymous miss path.
- **Cached responses no longer carry a duplicate `Date` header**
  (ADR-0053). Objects forwarded cluster-to-cluster (peer put) and
  warm-tier blobs decoded with the pre-v6 wire codec lost the
  pre-computed `HasDate` flag, so every fast-path hit emitted the
  stored origin `Date` *and* a freshly synthesized one — logged by
  downstream nginx as `upstream sent duplicate header line` at
  ~100 warnings/hour in prod-eu. The object codec now carries
  `HasDate` (and the other transient flags) on the wire; pre-v6
  blobs are backfilled at decode time, and both Date-emitting sites
  re-check the header map when the flag is false.
- **`no-cache` and `must-revalidate` responses stored via peer put no
  longer serve unvalidated fresh hits** (ADR-0053). The same lost-flag
  bug zeroed `RespNoCache`/`RespMustRevalidate`, silently disabling
  RFC 9111 §5.2.2 revalidation for such objects on the owner node;
  `no-cache="fields"` field stripping was skipped as well. The codec
  v6 flags byte carries both gate flags; pre-v6 blobs re-derive them
  from the stored `Cache-Control`.
- **Warm-tier promotion no longer clobbers merged `Cache-Control` and
  apparent-age-adjusted `OriginAge`**: the re-derivation in
  `TieredStore.Get` now only fills empty fields instead of
  overwriting both with single-header approximations.
- **The RFC 9111 §5.2 Cache-Control tokenizer moved to the
  `pkg/header` shared kernel** (ADR-0053) so the storage layer can
  re-derive transient flags at decode time; `internal/cache` keeps
  API-compatible aliases (`cache.ParseCacheControl`,
  `cache.Directives`), so no call-site changes were required.
- **Ban snapshot reads on the hit path are lock-free** (issue #757).
  Every cache hit — the fast path included — evaluated lazy bans
  through a snapshot read that took a single global mutex even when
  the ban list was empty and the snapshot clean; under a concurrent
  ban registration, the next reader rebuilt the O(list) snapshot
  (up to 1,024 bans) while holding the lock, parking all cores
  behind it. The compiled snapshot is now published through an
  atomic pointer with an atomic dirty flag: one uncontended load in
  the clean steady state, one winner rebuilds when registrations
  mark the state dirty, and concurrent hits keep serving the
  previous snapshot. Measured on the gating benchmarks: hot-tier hit
  31.0 → 22.6 ns/op (−27%), parallel hit −17%, contended hit +
  registrations 594–776 → 178 ns/op with 0 allocs/op (the old
  design charged 2–3 allocs/op to hits under contention). No
  behavior change; enforcement freshness is pinned by tests.

## [0.5.25] - 2026-09-30

### Added

- **`cache.max_variants` is now configurable per route**. The Vary
  variant cap (the number of distinct Vary variants stored per primary
  cache key, guarding against Vary blow-up per RFC 9110 §12.5.5) was a
  hard-coded constant. It can now be set per route; unset (or 0) applies
  the built-in default (1024). Negative values are rejected at config
  validation. The cap itself cannot be disabled. When the cap is hit,
  further variant storage is skipped and `vary_cap_hits_total`
  increments; requests keep being proxied, only caching is affected.

### Fixed

- **Requests carrying `Authorization` no longer share an in-flight
  origin response with any other request** (ADR-0052). The singleflight
  dedup (miss, revalidate, background refresh, shed refill) was keyed
  by the cache key alone, so concurrent requests for the same URI
  collapsed onto one origin fetch and every follower received the
  leader's response — including authorized callers receiving each
  other's data. Storage was never involved (RFC 9111 §3.5 gates
  storage, not in-flight sharing), which is exactly how a pass-through
  route leaked one tenant's data to another in production; the leak
  shape had *identical* credentials (a shared service JWT with the
  tenant selected by an undeclared custom header), so no
  credential-equality scheme can prove sharing safe. Authorized
  requests now always fetch their own copy; anonymous traffic is
  bit-for-bit unchanged; authorized responses the origin marks
  shareable (`public, s-maxage`) still converge to stored HITs.
- **Fixed a data race in the buffered miss follower path**. The
  singleflight leader published its `header.Map` to followers and
  then mutated the same Map while building the stored object
  (`buildObject` stamps `X-Bouine-Path`/`X-Bouine-Host`, strips
  `Set-Cookie`, sets `Content-Length`), racing with followers reading
  it after `close(done)`. Followers now receive a detached clone —
  the ownership split the singleflight contract always promised.
- **kubeconform gate now validates the ServiceMonitor CRD**. The
  `helm-kubeconform` prek hook (ADR-0048) renders the chart with
  `serviceMonitor.enabled=true` and validates the rendered ServiceMonitor
  against the `monitoring.coreos.com/v1` CRD via the datree
  CRDs-catalog. Previously the ServiceMonitor was neither rendered (it
  defaults to disabled) nor schema-covered (kubeconform's default
  schema location only has Kubernetes built-ins), which let PR #738
  ship `scrapeNativeHistograms`/`scrapeProtocols`/`scrapeClassicHistograms`
  inside `endpoints[]` — a spec-level field — past every gate.

## [0.5.24] - 2026-09-29

### Fixed
- Helm chart: the ServiceMonitor rendered `scrapeNativeHistograms`,
  `scrapeProtocols`, and `scrapeClassicHistograms` inside `endpoints[]`,
  but the prometheus-operator CRD defines them at the `spec` level —
  the API server rejected the ServiceMonitor for any install with
  `serviceMonitor.enabled: true` (since chart 0.5.23). They now render
  on the ServiceMonitor spec where they belong, applying to every
  endpoint.

## [0.5.23] - 2026-09-29

## [0.5.22] - 2026-09-28

### Changed

- **Accept-Encoding now keys variants by negotiation bucket**
  (ADR-0051). The header value is reduced to the coding bouine
  negotiates (`br | zstd | gzip`, highest q-value wins with ties
  preferring br — the sharing-maximizing order — `q=0` excludes;
  absent or no acceptable coding -> `identity`), and
  origin-bound requests carry the canonical bucket token instead of
  the client's raw dialect. A resource's variant count becomes the
  number of distinct negotiated codings (at most four) instead of the
  number of header spellings; in particular every br-capable
  browser — zstd spelling or not — shares one stored variant.
  This finally implements the behavior `docs/architecture.md` §3.3
  has claimed since v1.0. Expect a one-TTL miss-rate step on
  `Vary: Accept-Encoding` routes after upgrading (old variant keys
  become unreachable); mixed-version clusters cannot share AE
  variants until the rollout completes (peer gates fail safe — miss,
  never a wrong body). Origins that genuinely vary bodies by the
  full AE string can restore the old behavior with
  `cache.key.verbatim_encoding: true`.

### Fixed

- **`Accept-Language` variants now key by negotiated language**
  (ADR-0051 follow-up, plan §10). The highest-weight tag — subtag
  preserved, ties resolved lexicographically — replaces the raw chain
  in the variant key, and origin-bound requests carry the winner tag,
  so q-cascade spellings that select the same language share one
  stored variant instead of fragmenting one per spelling. Subtags
  (en-US vs en-GB) deliberately do not collapse. Unbucketable chains
  (absent, `*`, malformed, all q=0) keep the legacy keying. This is
  the behavior the upstream cache-tests suite specifies in
  `vary-normalise-lang-select` (kind: optimal); the test flipped
  fail→pass with zero regressions (order/case/space stay green).
  Variant-key hot path: 3 allocs vs the legacy 6. Zero new config
  fields.

- **Origin-fetch spans now join the client trace** (CCC-32). On the
  miss, revalidate, invalidating-proxy, bypass, and streaming paths,
  the `bouine.origin` span is parented on the request's
  `bouine.pipeline` span instead of starting a detached root trace,
  and carries `http.method`, `http.path`, `http.route`,
  `upstream_pool` attributes so slow fetches are filterable by route
  (bounded label) and pool in Tempo. The span context comes from the
  middleware's stored value (built on `context.Background()`), never
  the `*fasthttp.RequestCtx`, so the transport goroutine can still
  safely outlive the request. Linked spans inherit the root sampling
  decision, ending the 50/50 random drop of detached origin traces
  under partial sampling. Streaming fetches now also end their span
  (released with the body stream) instead of leaking it unended.
  Background fetches (SWR revalidation, shed refill, background
  refresh) are not linked to a client trace — the triggering
  request's span is already ended by the time they run — but now
  carry the same method/path/route/pool attributes on their detached
  root spans.

### Changed

- `internal/config` is now a shared kernel (ADR-0050): every layer may
  import it directly, and it stays a leaf. The `EvictionAlgorithm` enum
  moved back from `pkg/api` to `internal/config`, ending the
  alias indirection through the wire-stable `pkg/api` package; config
  vocabulary types (`EvictionAlgorithm`, `ClusterMode`, `TLSVersion`)
  now all live in one place.

### Added

- **stayin_alive grace retention** (ADR-0051). The TTL reaper no longer
  deletes expired entries from `stayin_alive` routes while the route's
  origin pool has no healthy target — the route's
  serve-stale-while-outage promise now survives outages longer than
  `TTL + stale_while_revalidate + stale_if_error` (previously the
  reaper deleted the stale copies one reaper tick after the freshness
  horizon, breaking the promise mid-outage). When the pool has a
  healthy target again, the next reaper pass collects everything on
  the normal schedule. Objects carry `keep_grace` + `pool` stamps
  (additive wire fields); graced fills are eagerly warm-backed
  regardless of `body_threshold`, so hot SIEVE pressure demotes them
  to a recoverable warm copy instead of deleting them. New metric:
  `bouine_hot_store_reaper_grace_holds_total`. Full protection
  requires the pool to have passive
  (`health.passive.consecutive_5xx`) or active health checks
  configured. Related fix: the cache-path fetch client now records
  passive health (consecutive connection errors / 5xx eject, success
  resets) exactly like the proxy path, so pool ejection — and
  fail-fast picks once all targets are ejected — finally works on
  cached routes. The grace stamps round-trip the binary object codec
  (v5, cluster protocol header "4"): the warm tier and the
  peer-fetch/peer-put wire carry them, so a SIEVE demote →
  re-promotion and an owner-stored peer put keep entries
  grace-gated; pre-v5 blobs decode with the stamps unset
  (historical reap) and are rewritten on the next Put.

- `routes[].cache.negative_ttl` now accepts a per-status map, mirroring
  Cloudflare's "Cache TTL by status code": `negative_ttl: {404: 1m,
  5xx: 10s, 410: 0}`. Keys are a single error status ("404") or a
  class ("4xx", "5xx"); exact codes are limited to 400-599 (2xx/3xx
  entries are rejected as configuration errors). An exact code shadows
  its class ("blanket + exception": `5xx: 10s, 503: 30s`). Values are
  durations; zero explicitly disables caching for that status. The
  policy only applies when the origin sends no explicit freshness, and
  RFC 9111 blocking directives still win.
- `cache.key.include_host` (issue #700) — an explicitly-false value drops
  the host segment from the primary cache key, so the same URL+query
  resolves to one entry regardless of the request Host. Motivated by
  routes fronted by a router that forwards both an internal service
  host and public site hosts to the same cache (same bytes, two
  entries, each fed by only part of the URL's traffic). Absent and
  `true` keep today's `scheme|host|path|query|method` key byte-for-byte
  — the field is a `*bool` precisely so the default cannot silently
  re-key existing deployments. Requests are still forwarded with the
  client's original Host; only key computation changes. All three
  primary-key builders (`BuildKey`, `BuildKeyFast`, `buildKeyFromRaw`,
  stack and heap variants) gate the host segment identically, pinned
  by a cross-builder parity test; scheme and method stay keyed. The
  admin URL-key surfaces (`/v1/purge`, `/v1/purge/batch`,
  `/v1/refresh`, `/v1/cachecheck`) now resolve the matching route's
  compiled key policy before rebuilding keys from raw URLs — a
  host-agnostic route would otherwise purge and inspect keys that were
  never stored. Stored `X-Bouine-Host` metadata keeps the filling
  request's host, so host-regex ban predicates match only the fragment
  that filled an entry; prefer path-regex or surrogate-key bans on
  such routes. Validation rejects `include_host: false` on a route
  that sets `match.host`, and — like `include_headers`/`exclude_headers`
  — the flag must be identical on every cluster node serving the
  route or ownership of the merged keyspace splits across the ring.

### Changed

- **Cluster wire format dropped unversioned JSON.** memberlist node
  metadata (peer info) and push/pull state (ring digests) are now
  binary frames (magic + version header, fixed-width little-endian
  payloads, same `binaryMagic` as gossip invalidation frames);
  receivers reject unversioned or unknown-version frames. Peer-fetch
  requests no longer accept the legacy JSON body — only the binary v2
  format is served. Mixed-version clusters running the previous build
  will fail to exchange meta/state during a rolling upgrade; upgrade
  all nodes together.

- **Admin API and SDK use `encoding/json/v2`.** Same wire format, but
  parsing is stricter: request bodies with duplicate JSON keys are now
  rejected with `400` (previously the last value silently won) and
  member matching is case-sensitive. The in-repo SDK is unaffected;
  hand-rolled clients sending duplicate keys or misspelled field
  casing will start receiving `400`s.

- **One negative-caching key.** The scalar `negative_ttl: 30s` and the
  new map form are the same setting written two ways; the scalar is
  shorthand for the default error set (404/405/410/501). There is no
  separate `status_ttl` key and no fallback interaction: the map form
  is the complete policy.
- **Negative-caching TTL precedence.** A negative-caching policy now
  outranks `ttl_default` and heuristic freshness (Last-Modified) — but
  only for the statuses it covers. Previously, a route with both
  `negative_ttl` and `ttl_default` cached 404s for the `ttl_default`
  duration, and an error response echoing `Last-Modified` could be
  heuristic-cached for far longer than the operator-configured negative
  TTL. If you relied on the old shadowing, remove the negative-caching
  entry for the affected statuses. Statuses the policy does not cover
  keep the pre-existing resolution unchanged: heuristic freshness
  (Last-Modified) still outranks `ttl_default`.
- **Refresh exclusion is policy-driven.** Objects with an error status
  covered by the negative-caching policy are never proactively
  refreshed, regardless of how they were cached. Statuses outside the
  policy (including all 2xx/3xx) refresh normally.
- docs: condense documentation without losing knowledge — fixed stale
  HTTP-stack facts in `README.md` and `docs/architecture.md`, removed
  `full` cluster-mode content (removed in ADR-0025) from the
  cluster-modes runbook, deduplicated the runbook index, replaced the
  duplicated ADR-0016 draft in the refresh-before-expiry plan with a
  pointer, condensed the refresh-prioritization revision history, and
  repaired a dangling plan reference in ADR-0023.
- docs: remove completed one-time migration plans with no inbound
  references (`transfer-to-bouine-cache-org`,
  `cluster-local-cache-mode`), resolve duplicate ADR numbers by
  reassigning changelog-automation to ADR-0047, the kubeconform hook to
  ADR-0048, and PurgeEvent.VaryKey to ADR-0049, and complete the ADR
  index in `docs/decisions/README.md` (including marking the removed
  0002/0003 records).

## [0.5.21] - 2026-09-17

### Changed
- **Unified RFC 9111 evaluation (issue #589)** — the three hand-maintained
  copies of the cache decision state machine (`Evaluate` on the header.Map
  path, `evaluateFast` on the fasthttp Peek path, `evaluateFromRaw` on the
  H1 fast path) and the three Vary variant-key computations (`VariantKey`,
  `VariantKeyFast`, `variantKeyFromRaw`) were collapsed into one shared
  `evaluate` core and one generic `variantKeyCore`. The H1 fast path gains
  the stale-if-error, validator-aware no-cache, and heuristic-freshness
  branches its mirror had drifted to lack; its variant-key overflow now
  falls back to the allocation path instead of silently returning the
  primary key (which could select the wrong variant).
### Removed
- **Dead scaffolding from completed ADR migrations (issue #593)** —
  zero-caller leftovers of ADR-0015/0034/0036 removed: the `server`
  package's fast-path type aliases, the `reportFastPathError` no-op stub
  and its `errCh` plumbing, the never-implemented
  `api.FastPathHandlerCtx` interface, the `NewPeerFetcher` /
  `NewPeerFetcherWithLogger` convenience constructors (use
  `NewPeerFetcherWithConfig`), the pre-ADR-0015 `Bouine-Issuer` /
  `Bouine-Seq` / `Bouine-Issued-At` / `Bouine-Method` header constants,
  `header.Map.SetValues`, and the `mergeHeaderValues` wrapper (callers now
  use `header.Map.GetAll` directly). `InternKeyCanonical`/`InternValue`
  were unexported to `internKeyCanonical`/`internValue` (used only inside
  `pkg/header`).
- **`experimental.fasthttp_migration` config flag** — the ADR-0034
  migration is complete and the flag gated nothing; it is ignored if
  still present in existing configs.

### Added
- **Regex path rewriting (`request.path_rewrite`)** — a per-route regex
  rewrite applied to the origin-bound request path, the nginx
  `rewrite ... break` / Varnish `regsub` equivalent. `match` (Go RE2 —
  linear time, no ReDoS) and `replace` (`$1` index and `$name` capture
  references, `${1}x` braced disambiguation) are compiled once at config
  load and applied exactly once on every origin-bound fetch: miss,
  bypass, invalidating methods (POST/PUT/DELETE), foreground
  revalidation, SWR background revalidation, refresh-before-expiry, and
  stream fetches. Hardening, each pinned by tests: the query string is
  split off before matching and re-appended unchanged (the pattern can
  never swallow `?signature=...`), only the first match is replaced
  (nginx semantics), a relative result is discarded (the origin request
  line is never corrupted), output is capped at 16 KiB (blocking
  `$1$1$1` amplification), pattern and template are capped at 512 B,
  raw control bytes and raw request-target bytes (space, `?`, `#`) are
  rejected in the template, and every `$reference` in the template must
  resolve against the pattern's capture groups at config load — Go's
  Expand would otherwise silently expand an unknown reference to the
  empty string (the `$1x` typo is a lookup of group "1x"; a padded
  index like `$01` is a name lookup, not group 1). The `${VAR}` config
  interpolation only applies to env-var-shaped names, so `${1}x` loads
  exactly as written. Mutually exclusive with `request.strip_prefix`
  (validation rejects both). The cache key, ban matching, purges, and
  all client-facing surfaces keep the original public path, so
  invalidation addresses the URLs clients request. The hit path is
  untouched: zero allocs/op gates hold, and non-matching URIs pass
  through at 4 ns / 0 allocs.
- `cache.key.include_headers` (issue #632) — a per-route allow-list of
  request headers that participate in the variant key exactly as if the
  origin had listed them in `Vary`: the include list is unioned with the
  response's `Vary` at object-build time (never a replacement), so the
  hit path, the H1 fast path, and every peer variant gate work
  unchanged. A request header absent from the request hashes as an
  empty value (one variant), matching RFC 9111 Vary semantics. Use it
  when the origin varies by a header (e.g. `Accept-Language`) but does
  not send `Vary`. Validation (trimmed entries, compared as stored)
  rejects `*` (padded or not), whitespace-only entries, non-token
  entries (commas, spaces — RFC 9110 §5.1), case-insensitive
  duplicates, entries also present in `exclude_headers`, and lists
  longer than 16 entries. Routes without
  an include list keep the zero-allocation passthrough, so miss-path
  alloc budgets are unchanged (ADR-0046). The flagship config example
  in `docs/architecture.md` now parses under the strict decoder — a
  regression test extracts and validates it on every run. 304
  revalidation recomputes `VaryKey` from the merged union so the
  stored `VaryValue`/`VaryKey` pair can never skew across a Vary
  change, and a `Vary: *` 304 blanks `VaryKey` (fail-safe: failed
  hits, never wrong bodies).

### Fixed
- `request.strip_prefix` on cache-enabled static routes was applied
  twice on every origin fetch: the strip/rewrite wrappers were wired
  into the upstream handler chain that the cache handler invokes, on
  top of the cache handler's own origin-bound URI rewriting. A public
  path carrying the prefix twice (`/api/api/f`) was stripped down to
  `/f` instead of `/api/f`. The upstream handed to the cache handler is
  now the bare static handler; the cache handler's origin-bound URI
  rewriting is the single application point, and the in-process bypass
  fallback applies it in place. The same restructure keeps
  `request.path_rewrite` single-application on cached static routes
  (non-idempotent patterns were silently applied twice).
- `${VAR}` environment-variable interpolation in config files now
  applies only to env-var-shaped names (a letter or underscore, then
  letters, digits, or underscores). Braced runs that are not plausible
  environment variable names — digit-leading sequences such as `${1}`
  (a path_rewrite capture-group reference) — were silently replaced
  with the value of an env var that cannot exist, usually the empty
  string. They now survive the loader verbatim.
- H1 fast-path hits are attributed to the route's `upstream_pool`
  (issue #696). The fast path was built from the bare store with no
  route knowledge, so every fast-path hit — local and, with
  `experimental.h1_fast_peer_path`, peer-fetched — was recorded with
  `upstream_pool="_default"`; enabling `h1_fast_path` fleet-wide made
  per-pool dashboard series vanish wholesale (a prod incident read as
  "peer fetch stopped working" while the service was healthy). The
  fast path is now built per route from that route's cache handler and
  selected by a router-backed wrapper (`RoutedFastPath`), so hits
  carry the route's configured pool and run under the route's
  `cache.key` policy (fewer `exclude_headers`/`include_headers` Vary
  fall-throughs). Three incidental fixes land with it: per-route
  `onStale` wires SWR through the route's own upstream (the old
  store-level wiring used the first refresh-enabled handler for every
  route, and nothing when no route configured `refresh_before_expiry`);
  the peer branch is no longer inherited by handler construction (it
  is applied explicitly behind `h1_fast_peer_path`, never under the
  reactor); and requests matching no route or a non-cached route fall
  through to the slow path instead of being served store-level ghost
  hits. Route resolution adds 0 allocs/op and ~22 ns per hit
  (`BenchmarkGate_RoutedFastPath_Hit`).
- The cluster's peer PipelineClient diagnostics no longer bypass the
  structured log pipeline. Every "error in PipelineClient(...)" line
  from fasthttp's pipeline worker — dial refusals, EOFs, broken pipes,
  timeouts — went to fasthttp's raw stderr logger and landed in log
  shippers as unstructured info-level lines (a production log export
  during a single
  rolling-restart window: 59 entries, 41 of them bouine's own retired-address
  parking). The per-peer PipelineClient is now built with the
  client-side FastHTTPLogger adapter: records are tagged
  `component=cluster` and classified by transport error — routine
  teardown (EOF, broken pipe) and retired-address drain log at Debug,
  degraded peers (connection refused, timeouts, anything unrecognized)
  log at Warn. Peer fetch/put on the hit path is unchanged (0 allocs/op
  bench-gate maintained); the adapter only runs on the worker's error
  path.

## [0.5.20] - 2026-09-16

### Added
- The H1 fast path can now serve peer-fetched objects without falling
  through to the slow path (issue #636, experimental). On a strong-cluster
  node, a plain-key miss on the fast path asks the key's ring owner first
  and serves the peer's object directly through `FastPathHandler` with
  `X-Cache-Source: peer` — removing one full parser/handler round-trip
  per peer hit — without storing (no ring placement to enforce) and
  without allocating. The transient fields the wire codec drops
  (CacheControl flags, HasDate) are re-derived so freshness
  evaluation matches local hits, and on any peer error the fast path
  falls through to the slow path's shed/origin machinery unchanged.
  The branch requires the new `experimental.h1_fast_peer_path` flag
  (default off, rejected at load time without `h1_fast_path`), is
  not wired under the epoll reactor (TryHit must never block on
  network I/O), and logs an error at startup when requested but
  unavailable (cluster not in strong mode) instead of silently
  no-oping. Two gating benchmarks pin the budgets:
  `FastPath_PeerHit` at 0 allocs/op and `FastPath_PeerHitVary`
  (the RFC 9111 §4.1 variant gate) at 7 allocs/op. An end-to-end
  integration test (3-node ring, fixed-Host key) proves non-owner
  requests are served with zero origin traffic. On a definitive
  owner miss the fast path flags the request so the slow path skips
  its identical second owner lookup + peer RPC and goes straight to
  origin; errors and variant-gate rejections keep the slow-path
  retry, and policied routes keep their retry too since the slow
  path's gate computes a different VaryKey.
- `bouine_peer_fetch_shed_total` — peer fetch/put RPCs no longer
  park indefinitely when the concurrency semaphores are
  saturated (see the saturation fix below): a shed is counted, and
  the queue wait that led to it is observed in
  `peer_fetch_queue_wait_seconds` (previously only successful
  acquisitions landed in the histogram, so a fully-shedding queue
  disappeared from the metrics).
- `bouine_rewarm_fill_total` — background refills scheduled after a
  shed foreground miss (see the saturation fix below) are counted
  next to `bouine_fetch_shed_total`.

### Fixed
- A 3-node miss-storm stress run (surrogate-key purge of 80% of a
  360k keyspace at T+15m, 6k req/s, fast path OFF) exposed two
  compounding saturation behaviors and one operational trap. All
  three are closed; rationale and alternatives in ADR-0045
  (bounded-peer-shed-and-rewarm):
  1. Peer-fetch/put semaphore waits are now bounded. A caller with
     an undelined context (the fast path passes
     context.Background to stay zero-alloc) previously parked
     forever when all slots were busy — every keep-alive
     connection goroutine parked in the queue (4,386 parked
     goroutines at end of run vs 225 on the slow-path arm). Slot
     acquisition now uses the same two-stage shape the origin
     fetch path got in issue #562: non-blocking send, then a
     100ms timer, then shed with `ErrPeerFetchShed`. Clients keep
     their 503/stale protection; the fast path already falls
     through on any peer error.
  2. A shed miss no longer loses the refill. After a purge ban,
     every shed foreground miss fetched and stored nothing, so
     the miss storm pinned the hit ratio at the shed equilibrium
     (~7% for the rest of the run, 461k sheds) — each shed was a
     lost refill and re-warm never converged. A shed miss now
     schedules a bounded background refill on a dedicated pool
     (32 per handler, separate from the foreground fetchSem it
     was just shed from), singleflight-collapsed with foreground
     fetches and drained on Close. Clients keep their
     503/stale protection; the store re-warms anyway.
  3. The lazy-ban list TTL is now configurable via
     `cluster.ban_ttl` (default 24h, validated >= 1s when set).
     The TTL was a hard 24h constant, so a typo in a
     surrogate-key ban poisoned the hit ratio for a full day.
     RFC 9111 §4.4 exempts post-ban copies and the reaper reclaims
     pre-ban ones, so external invalidation traffic is safe at
     minutes scale.
- The fast-path owner-miss hint is only honored on routes with no
  KeyPolicy. The fast path builds keys without the route's
  KeyPolicy (it is constructed per-engine from the shared store),
  so on a policied route its miss was computed under a different
  key and proved nothing about the slow path's key — honoring it
  silently converted peer hits into origin fetches on routes with
  query-param stripping. A variant-gate rejection now also flags
  the request so a nil-policy slow path skips the deterministically
  rejected duplicate peer RPC and goes straight to origin;
  reqHeaderMapFromRaw right-trims OWS so both parsers provably
  agree (parity test gained a trailing-OWS case).
- The Helm chart again accepts an empty `config.listen.https` (and any
  empty listen address). The 0.5.19 schema patterns and the
  `bouine.listenPort` helper turned the app's documented "empty string
  disables the plane" form — the shape used by `make test-k8s-setup` and
  by every deployment that terminates TLS at an upstream proxy/LB — into
  an install-time error, leaving rendered manifests failing with
  "Does not match pattern" in CD pipelines. An empty address now disables
  the derived wiring with it: the StatefulSet containerPort, the
  data-plane Service port (its named targetPort would otherwise dangle),
  the NetworkPolicy rule, and the NOTES port listing. Non-empty values
  are validated exactly as before, and the kubeconform gate now renders
  the https-disabled variant on every chart change so this cannot ship
  silently again. Downstream consumers pinned to chart 0.5.18 for this
  reason can unpin on the next chart release.
- Non-200 access-log entries are emitted at Info instead of Warn.
  Warn made every error response look like a system degradation to
  log-based alerting. Error entries stay unsampled in the
  middleware and now follow the sampled logger's 1-in-N Info
  sampling like all access-log entries.
- Flaky/failing tests: the shared fasthttptest helper bounds Close
  with a 2s deadline so a stuck fasthttp graceful-shutdown drain
  (a never-idle peer-fetch pipeline client connection) falls
  through to the listener close instead of hanging the whole
  internal/cluster package (a CI run hit the 2-minute package
  timeout); TestDoHedged_NoGoroutineLeak now runs sequentially so
  the process-wide goroutine baseline is not inflated by parallel
  tests spinning up real fasthttp servers and clients.

## [0.5.19] - 2026-09-16

### Added
- Peer-fetch variant-assertion rejections are now counted, not just
  logged. PR #630 added the RFC 9111 §4.1 variant-assertion gate on
  both peer-fetch sides, but operators could not distinguish a rare
  foreign variant from a broken cluster.
  `bouine_peer_fetch_variant_mismatch_total{side="server|consumer"}`
  counts rejections in the peer-fetch handler (server side) and in
  the cache handler (consumer side, wired via an OnPeerVariantMismatch
  callback so the cache package keeps no cluster dependency). The
  metric carries only the side label (§9 cardinality budget, pinned
  by a unit test); a sustained non-zero rate indicates a mixed-version
  fleet or a peer serving wrong-variant content. Runbook alert guidance
  added.

### Fixed
- The origin client now uses a 64 KiB read buffer, matching the
  data-plane and admin servers, instead of fasthttp's 4 KiB default.
  Origin responses whose header block exceeds 4 KiB — an SSR
  route's `/compare/` responses carry a `Cache-Tag` header with one
  product UUID per variant (~4-5 KiB on dense comparisons) — failed
  response header parse with `ErrSmallBuffer` on every attempt: the
  idempotent retry replayed the same deterministic parse error five
  times and the request surfaced as a 502 (~1 rps in one production
  environment, exclusively on that route's `/compare/*` paths,
  observed from the
  routing rollout on 2026-09-16).
- Cached static routes (cache.enabled: true) no longer return 502
  "no fast client configured" exactly when the cache cannot answer.
  These routes wire the staticfile handler as Upstream and no
  FastClient, so every fetch path that only consulted the fast client
  failed on cold MISS, no-cache/no-store BYPASS, revalidation, POST
  invalidation, and SSE. The miss fetch, the bypass paths, and SSE now
  fall back to the Upstream handler, replaying the request into a
  scratch fasthttp RequestCtx bounded by fetch_timeout; the scratch
  response is converted to the shared fetchResult shape with an
  exact-size body copy so singleflight followers and storage never
  alias the scratch buffer.
- Four config surfaces that were parsed, validated, and documented
  while having zero effect on behavior now work — or fail loudly
  instead of silently. request/response header_set + header_remove
  rewrite headers on every origin fetch and on every emitted response
  (hit, stale, revalidated, miss, bypass, SSE), covering proxied and
  static routes; health.passive.eject_for restores passively ejected
  targets once the window elapses, with a restore counter label and
  automatic re-ejection for still-broken targets; connect.hedge_timeout
  fires a duplicate idempotent (non-SSE) request after the delay and
  returns the first response, replacing the dead net/http-era
  HedgeClient (deleted with it). In the chart, containerPorts, the
  NetworkPolicy's post-DNAT ports, and the listen-address schema
  patterns now derive from config.listen, so an override keeps
  routing, probes, and policy coherent instead of blackholing traffic.
- The documented header-rewrite contract ("every response this
  handler emits") is now honored on the failure paths: 502s from
  unreachable origins, no-fast-client bypasses, shed 503s, and 304
  conditional responses previously skipped
  response.header_set/header_remove. Every emit site routes through
  the same rewrite path, pinned by a test on the 502 case; the
  origin-ejection runbook documents the new eject_for restore path
  and the origin_restores_total source label.
- Two latent data races reported by -race are closed, each with a
  regression test verified to fail against the pre-fix code.
  Cluster.metrics was assigned by SetMetrics after memberlist.Create
  had already started the gossip dispatch, reconcile, and logging
  goroutines that read it; the field is now an atomic.Pointer[Metrics]
  (the same pattern the package's slogAdapter already used). And
  hot.Get's slow path incremented the stored object's Hits under
  the shard write lock while the warm-sync cycle read the same pointer
  with no lock held; the increment is now an atomic add and the
  encoder reads atomically — the field stays a plain uint64 so JSON
  shape and struct copies are unchanged, and the hit path still
  pays zero allocs. The clone helpers (CloneForReturn,
  CloneForRefresh) read Hits atomically too: both receive store.Get
  pointers, and the revalidation path raced the same increment from
  the other side.
- The peer-fetch queue-wait histogram records the abandoned wait
  when a queued caller cancels — exactly the case the 150ms budget
  produces. The wait was previously observed only after the semaphore
  slot was acquired, so the saturation signal the metric exists to
  surface (a production postmortem on 2026-09-12) was invisible whenever the queued
  caller gave up, and TestPeerFetcher_QueueWaitMeasuredWhenSaturated
  flaked when the observe-vs-cancel race lost.
- PurgeEvent.VaryKey is documented as metadata. The field's comment
  claimed a non-empty value scoped the purge to one variant, but every
  receive path (gossip, HTTP peer-purge, batch endpoints) purges the
  primary key plus all locally tracked variants, and a scoped delete
  built from the field would silently no-op — the assertion hex the
  field carries cannot be composed into a variant store key, which
  would leave stale variant bodies serving. Receivers stay RFC 9111
  §4.2.4-conformant (resource-wide invalidation); the decision is
  recorded in ADR-0045, and new unit and integration tests pin the
  purge-all receive path.

### Removed
- cache.key.canonicalize_path, whose listener-level wiring never
  landed: configs setting the knob now fail at parse time with the
  strict loader instead of being silently accepted and ignored.

### Security
- The upstream-replay scratch requests no longer trip CodeQL's
  go/request-forgery model. The three hand-rolled replay sites
  (SetRequestURIBytes on user-derived request URIs) now replay via
  fasthttp's Request.Copy and derive the replayed URI from the parsed
  URI object — the same accessor shape as every other origin-bound
  sink in the package, with the strip-prefix rewrite documented at the
  sink. No behavior change: URI, host, headers, body, and conditional
  headers replay identically, and doFetchBg drops a duplicate
  request-build its caller already performed.

## [0.5.18] - 2026-09-14

### Added
- All duration metrics now expose the native sparse-bucket histogram
  representation alongside their classic `_bucket` series. Six
  remaining classic-only histograms (cloudflare_purge, startup,
  peer_fetch, warm_compaction, wal_write, origin_request_duration)
  join the request_duration_seconds histogram that already had it.
  Native series keep bucket cardinality bounded while resolving
  latencies across the full range — no more 5-second-wide buckets
  hiding multi-second stalls on peer-served fetches. None of the
  converted histograms are on the cache-hit path, so the zero-alloc
  hit-path budget is unchanged (pinned by the existing
  BenchmarkGate_HistogramObserve_Native benchmarks at 0 allocs/op);
  per-package tests pin the native schema on each metric, and the
  runbook documents how to query the series in PromQL.

### Fixed
- After a rolling restart, a pod's cached fasthttp PipelineClient
  for a peer's pre-restart address re-dialed the dead IP every ~3s
  for the life of the process (observed in production: ~60
  "error in PipelineClient" log lines per minute toward addresses
  dead since the restart). The v0.5.17 breaker could not stop it: it
  gates new Fetch/Put submissions, and none reach the healed ring.
  The Cluster now retires an address as soon as it stops being
  current — pruned from the ring, or the peer restarted at a new
  address: the cached pipeline client is evicted and the stale
  worker's dial parks until the fetcher closes. One parked goroutine
  per retired address replaces the perpetual dial-restart loop, and
  a later request for a returned address transparently gets a fresh
  client.
- Retirement is now lifted only where the address is provably
  current again. A Fetch holding a stale owner PeerInfo captured
  before a ring change could race RetireAddress and re-arm the
  dial-restart loop — resurrecting the zombie the retire mechanism
  exists to park. getPipelineClient no longer clears the retired
  mark; the Cluster lifts it from addPeer via a new PeerFetcher
  UnretireAddress callback (registered alongside SetOnPeerRetired),
  so a stale-owner fetch fails fast and falls back to origin while
  the dead address stays dead.
- Peer fetches were submitted with the caller's context — a
  *fasthttp.RequestCtx carrying no deadline — so hung RPCs fell
  back to the transport's 60s DoTimeout default, and only the
  pipeline client's 500ms ReadTimeout eventually killed them. On
  one production fleet this pinned fetch-semaphore slots behind RPCs slow to fail
  against dead addresses and surfaced as 1-2.5s peer-served "HIT"
  latencies (that fleet logged ~3600 dial i/o timeouts/hour to pod IPs
  dead since the previous day's restart, each pinning a fetch slot;
  zero successful fetches above 500ms). All peer-fetch and peer-put
  RPCs are now bounded by the 500ms budget regardless of the
  caller's context — a shorter caller deadline is honoured, anything
  looser is capped — and the peer dial timeout drops from 2s to
  200ms: healthy intra-cluster dials complete in single-digit
  milliseconds, so the old budget only ever fired against dead
  addresses.
- The fetch RPC duration histogram started after the fetch-semaphore,
  so fetches queued behind slow-to-fail RPCs were invisible — the
  blind spot that let the peer-stall above go undiagnosed for a day
  (peer-served "HITs" sat in the 1-2.5s request-duration bucket while
  every peer-fetch metric looked healthy). A new
  bouine_peer_fetch_queue_wait_seconds histogram observes the
  semaphore wait, with a runbook note on reading it against the RPC
  histogram.
- The eager ban-scan coalescing window is now anchored at scan
  completion. It was previously recorded at the registration
  timestamp captured before the scan, so the scan's own duration ate
  the window — under CPU contention a slow first scan could shrink
  the window to zero and the next registration paid a full eager
  pass. Anchoring at completion keeps the window whole for slow
  scans in production (large stores under load); exposed by the new
  concurrent-registration hammer test under -race.

## [0.5.17] - 2026-09-11

### Changed
- Every ban registration previously rebuilt the full compiled snapshot:
  a fresh 1024-entry list copy plus the three host/path/surrogate maps —
  about 624 KB of garbage per registration once the list sits at
  banListCap, which is the production steady state (an external
  invalidation service registers 100+ surrogate-key bans/s over a list
  saturated at the cap;
  bursts reach 130/s for minutes). With GOGC=200 the heap fills to 3x
  live before GC, so these rebuild bursts showed up as periodic
  working-set spikes to 13-16 GB on every pod of the affected fleet
  during ban storms
  (measured: heap_alloc 6.5 → 13.4 GB in ~4 min at the 08:05 UTC
  storm, heap objects flat — large transient buffers, not object
  growth). Registration now only marks the snapshot dirty and mutates
  the list in place — re-issued patterns refresh the existing entry,
  expired bans drop, and the cap eviction shifts in place during one
  scan — and the compile happens on the next snapshot() read, so a
  batch of N registrations costs one O(list) compile instead of N.
  Enforcement is unchanged: the first lookup after registration reads
  a fresh snapshot and sees the new ban (no staleness window).
  Measured (darwin/arm64, list saturated at banListCap=1024): register
  (refresh) 95 µs / 624 KB / 32 allocs → 6.8 µs / 128 B / 1 alloc;
  register (evict+append) 88 µs / 624 KB → 6.9 µs / 128 B. The hit
  path is untouched: BenchmarkGate_HotStore_Get_Hit_Bans stays at
  0 allocs/op, and new bench gates pin the batching itself.

### Fixed
- Since the v0.5.16 rolling restart, a pod could keep routing
  peer-fetch RPCs to a peer address that died with the restart: every
  fetch paid the full RPC timeout while fasthttp's pipeline worker
  hot-restarted the dial (2s dial timeout + 1s throttle), logging
  "error in PipelineClient" roughly every 3 seconds for 12+ hours.
  Two complementary fixes: a background reconcile pass (default every
  30s, `ReconcileInterval`) now re-derives the peer set from
  memberlist's live member view — entries absent from the live set are
  pruned even when no push/pull merge arrives, and live members whose
  recorded address no longer matches their memberlist metadata are
  refreshed in place — healing both a missed NotifyLeave and a missed
  NotifyUpdate after a peer restart; and a per-address failure breaker
  in the peer fetcher blacklists an address after three consecutive
  transport failures for a 30s cooldown, so Fetch and Put return
  immediately and the handler falls back to origin instead of
  stalling on a dead address. The cooldown expiry allows one re-probe
  and a retained failure count re-trips the breaker; a successful
  round trip (including a 404 miss) resets the count, and canceled
  caller contexts never count as peer failures. A new
  `bouine_peer_addr_blacklisted` gauge surfaces tripped addresses.

## [0.5.16] - 2026-09-10

### Changed
- Pure surrogate-key bans previously walked every shard under a write
  lock to find the few tagged entries — ~550 µs per ban at 50K entries,
  measured — work entirely redundant with the O(1) lazy check (the ban
  snapshot's surrogates set, landed in 0.5.15) that evicts matching
  entries on lookup and with the TTL reaper that collects entries never
  accessed again. Surrogate-only bans now skip the eager scan entirely:
  enforcement is identical (a banned entry is never served) and memory
  reclaim moves from invalidation time to the reaper's pass (bounded by
  entry TTL + SWR + SIE). Host/path bans and multi-condition bans
  carrying a surrogate key plus patterns keep the coalesced scan.
  `Ban` now returns 0 for surrogate-only bans instead of the
  eager-match count. Measured (darwin/arm64, 50K entries): surrogate
  ban ~550 µs → ~300 ns (~1800x faster), 8 allocs; hit path, put path,
  and alloc budgets unchanged. This targets the production invalidation
  workload — 100% surrogate-key bans, ~110K distinct bans/day bursting
  to ~18/s during storms over ~500K hot entries — where each scan
  held shard write locks for an O(entries) pass, the suspected driver
  of storm-window HIT p99 spikes (245-323 ms vs 130 ms average).

## [0.5.15] - 2026-09-10

### Changed
- With many active bans, every cache hit previously walked the lazy
  ban list and evaluated each ban predicate against the object's host,
  path, and surrogate keys — 3.8 µs at 256 bans and 10.6 µs at the
  1024-entry cap, measured, taxing hot and warm hits alike for the
  full 24 h banTTL even after traffic stopped. Ban registration now
  compiles the list into an immutable snapshot: literal hosts, paths,
  and surrogate keys become set lookups carrying the per-ban exemption
  time (RFC 9111 §4.4), anchored prefixes (^api\., ^/blog/) become
  HasPrefix checks with the full predicate applied only on a prefix
  hit, and genuinely regex or multi-condition bans keep the linear
  predicate walk. The rejection is sound: a miss in every set rules
  out all literal bans, and multi-condition bans never join the sets
  because a host hit alone would be a false positive. Measured:
  hit at 256 bans 3.8 µs → 21 ns (-99.45%), hit at 1024 bans
  10.6 µs → 22 ns (-99.79%), flat in ban count; opaque regex bans
  unchanged by design; zero allocations on all paths. At 30k RPS with
  a full ban list this removes ~0.3 core of pure ban-walk CPU.
- The TTL reaper now prunes expired lazy bans each tick (30 s default)
  and rebuilds the ban snapshot, so a quiet period after a ban storm
  stops taxing hits within one reaper interval instead of the full
  24 h banTTL.

### Fixed
- Admin-API invalidations (purge/ban/refresh) are recorded in the
  ops history ring so operators can audit recent invalidation
  activity from the dashboard.
- The dashboard no longer claims h2c or HTTP/3 support on the data
  plane (HTTP/1.1 only, ADR-0034).
- Ban feedback on the dashboard no longer implies a coalesced scan
  was a no-op.
- The insights page polls every 15 seconds and surfaces origin
  fetch shedding as a high-severity insight.
- Avg peer-fetch latency is wired and cumulative counters are
  relabeled correctly on the cluster page.
- Cloudflare status fields are wired into the dashboard CF card.
- The routes TTL column shows ttl_override, the config viewer shows
  recently added knobs, and the cluster page shows the effective hop
  limit default.
- The 24H range tab that displayed only 6h of data was dropped.

## [0.5.14] - 2026-09-09

### Changed
- Invalidation storms no longer fan out one HTTP POST per event per
  peer. Purge and refresh events now coalesce into count-prefixed
  batch frames (new msgTypes 4/5) flushed by a bounded batcher on 256
  events, a 10 ms interval, or Close. Events arriving on an idle
  queue still flush synchronously, preserving the purge API's
  fan-out-before-return guarantee. Receivers dedup by per-issuer
  monotonic Seq, collapsing the double delivery and post-partition
  replays. A 1000-key purge burst in a 3-peer cluster now produces a
  handful of batched POSTs instead of 3000, with gossip frames
  reduced ~256x per batch; apply-side work is halved under storms.
  Ban events stay unbatched (rare, immediacy dominates). See ADR-0044
  for the latency trade-offs and fallback semantics.
- The `/v1/purge/batch` endpoint no longer purges each URL
  independently: one store delete plus one full cluster broadcast and
  one Cloudflare propagation per URL was replaced by a single local
  purge pass, one batched fan-out via the broadcaster's batch frame
  (ADR-0044), and per-URL Cloudflare propagation for successfully
  purged entries only. A 1000-URL batch previously fired 1000
  broadcasts (3000 peer POSTs in a 3-node cluster); now it produces a
  single batched fan-out.
- Ban scans now coalesce across concurrent callers and dedup
  identical bans, reducing redundant cache walks and duplicate ban
  entries when multiple invalidations target overlapping key ranges
  simultaneously.

## [0.5.13] - 2026-09-09

### Fixed
- Concurrent cache-miss callers could crash a pod with "index out of
  range [1] with length 1": collapsed fetches share one fetch result
  across all singleflight callers, but that result kept a live pointer
  into a pooled fasthttp response that every caller released. Multiple
  releases of the same pooled response corrupted fasthttp's response
  pool, so two requests could hold the same response at once, one
  parsing origin headers into it while the other iterated its headers.
  The fetch now detaches headers into an owned map and releases the
  pooled response exactly once; each singleflight caller also gets a
  private header-map clone, closing a related latent race where
  concurrent callers mutated one shared header map.
- An HPA scale-down could leave a dead peer permanently stuck in the
  consistent-hash ring: push/pull resurrected the node during the
  convergence window, so every surviving peer ended up with the same
  stale ring, whose digest matched and therefore skipped the pruning
  path. The dead peer kept receiving peer-fetch RPCs (dial timeouts)
  until a rolling restart broke digest symmetry. The prune now runs
  unconditionally (only the add-missing-peers path is gated on the
  digest comparison), and re-adding a known peer removes its existing
  virtual nodes first, so resurrecting a peer no longer accumulates
  duplicate ring entries across scale-up/down cycles.

### Added
- 2.5 s, 5 s, and 10 s tail buckets on the `request_duration_seconds`
  and `peer_fetch_duration_seconds` Prometheus histograms (and the
  matching in-process latency bounds): both previously capped at 1 s,
  collapsing all slow misses and hung fetches into a single +Inf
  bucket, making a 1.01 s miss indistinguishable from a 30 s miss via
  PromQL. Series count per tuple grows 13 → 16 and stays well under
  the cardinality budget.
- The admin API now emits an OpenTelemetry server span for
  invalidation calls (`POST /v1/ban`, `/v1/refresh`): the admin server
  previously ran uninstrumented, so a distributed trace initiated by
  an external invalidation service ended at the caller's client span. The admin handler
  chain joins the caller's trace via the propagated W3C traceparent
  (`bouine.admin` span), and a test-only tracing helper lets other
  packages' tests assert on exported spans (PR #653, 06eb7be).

### Dependencies
- fasthttp v1.73.0 → v1.74.0 (replaces the indirect Brotli dependency
  with a pure-Go RFC 7932 implementation), golang.org/x/sync →
  v0.23.0, golang.org/x/sys → v0.48.0, and the genproto api/rpc pins
  to their 2026-09-08 revisions. All gate benchmarks stay within
  their allocs/op budgets.

## [0.5.12] - 2026-09-08

### Fixed
- Peer fetch could serve the Vary resolver body as a peer HIT: the
  follow-up to the cross-variant fix (#630) left a second hole in strong
  cluster mode. A non-owner that misses locally peer-fetches the key
  owner for the PRIMARY key with a blank variant assertion (it cannot
  know the Vary list yet); the owner's only stored entry is the
  primary-key Vary resolver, whose body belongs to whichever variant
  filled first. Both of the prior gates skip in this flow: the
  requester's assertion is blank and the storage codec never serialized
  `VaryValue` (always empty over the wire), so `servePeerHit`'s
  recompute could not run. Observed in a staging environment on a
  per-locale `/content/` route: an `it-IT` request filled from origin, then an
  `fr-FR` request on another pod got `Content-Language: it-IT` as a
  peer HIT. Two complementary fixes: the owner never serves a Vary
  resolver body from a peer fetch (blank `VaryKey`, non-empty
  `VaryValue` is answered with a miss), and the storage codec now
  serializes `VaryValue` (version 4) so the cross-variant recompute
  gate works on peer-delivered objects; v3 blobs decode unchanged
  (warm-tier entries survive the rolling upgrade). New 3-node
  integration test sweeps fill-node × request-node crossings and fails
  on main (PR #641, fa0c1e7).

## [0.5.11] - 2026-09-08

### Fixed
- Peer fetch could serve another variant's cached body as a HIT: in
  strong cluster mode a non-owner that misses locally peer-fetches the
  key's owner, which could return the primary-key Vary resolver (the
  first fill's body) for a request selecting a different variant — the
  handler re-checked only freshness, never the Vary dimension. Observed
  in production on a per-locale route, where per-market content differs
  only in request headers. Two complementary gates close the hole: the
  requesting node stamps its variant assertion on the peer-fetch RPC
  (the previously ignored `VaryKey` field) and, on receipt, recomputes
  the variant dimension for the actual request, rejecting a foreign
  body as a miss (origin fallback); the peer honors the assertion,
  missing with 404 when the only stored entry under the key is another
  variant's or the resolver's, and the resolver entry is stored with a
  blank `VaryKey` so protocol-strict peers classify it correctly.
  Regression tests replay the cross-market incident end to end and pin
  the protocol semantics in both directions; miss-path alloc budget
  unchanged (PR #630, e98b7da).

### Added
- `cluster.peer_fetch_concurrency` (default 4, capped at 128): bounds
  the peer-fetch/peer-put semaphore, previously hardcoded to 4. In
  strong-mode clusters most cache hits are peer hits (non-owner pods
  fetch from the key owner), so the semaphore sits on the hot path and
  its fixed value queued requests behind in-flight fetches, adding tail
  latency under load; production could not raise it without a code
  change. Config-loader validation rejects negative and >128 values;
  the knob and its relationship to `peer_max_conns_per_host` are
  documented in ADR-0039 (PR #627).
- Per-route origin timeout: `routes[].cache.fetch_timeout` is now the
  authoritative origin-wait bound and can exceed the pool-wide
  `connect.response_header_timeout`. Previously the origin client baked
  `response_header_timeout` into its `ReadTimeout`, and fasthttp
  composes the effective read deadline as `min(per-request deadline,
  client.ReadTimeout)` — silently capping every route at the pool knob
  (default 30s), so a slow endpoint could never be given more time
  without raising the wait for every other route on the pool. Routes
  without an explicit `fetch_timeout` now inherit
  `connect.response_header_timeout` (same effective default as
  before); the pool knob is also validated to stay below the 5-minute
  data-plane safety net, mirroring `fetch_timeout` (ADR-0043, PR #624).

## [0.5.10] - 2026-09-08

### Fixed
- Vary variants were keyed on the first `Vary` field line only (fasthttp
  `Map.Get`), so an origin sending `Vary: Accept-Encoding,Accept-Language`
  plus `Vary: X-Region` produced a variant key that dropped `X-Region` —
  a request differing only in that header was served the wrong market's
  cached body. RFC 9110 §5.2 makes Vary a list-based field: multi-line
  values are equivalent to one comma-joined value. The joined read (GetAll)
  is now used everywhere a Vary value is observed (store keys, star
  detection already joined, 304 recompute); `MergeHeaders304` replaces
  `Vary` wholesale instead of writing per-line entries that corrupted
  stored multi-line values. Miss-path alloc budget unchanged; regression
  tests cover variant isolation and 304 merge (PR #628, ca4aec4).

## [0.5.9] - 2026-09-08

### Added
- `listen.read_timeout` config option (default 30s): bounds how long
  reading a single request's header and body may take on data-plane
  connections. Previously hard-coded. It is the slowloris defense —
  raise it for slow mobile clients or large uploads. Validated to stay
  below the 5-minute data-plane safety-net WriteTimeout, and exposed in
  the Helm chart values (`config.listen.read_timeout`).

## [0.5.8] - 2026-09-04

### Fixed
- Data race on shutdown caught by the nightly -race integration run
  (TestTLS_CertRotation): `PeerFetcher.Close` swapped the bare
  `pipelineClients` sync.Map field while concurrent Fetch/Put goroutines
  read it. The client map now lives behind an `atomic.Pointer`;
  `Close` drops it atomically and post-Close RPCs fail fast with a
  "fetcher closed" error (callers already fall back to origin).
  Regression-tested with concurrent Close/Fetch/Put under -race.
- Nightly conformance job failed on GitHub's transient unauthenticated
  clone rate limit ("temporarily limiting some unauthenticated
  downloads"): the cache-tests clone now uses `gh` when available
  (authenticated, as on Actions runners) and retries plain git up to 3
  times with a 30s gap.
- Nightly cluster and dashboard-under-load jobs failed because the
  self-hosted load-test-k8s runner image is missing `make`: both jobs
  now self-heal by installing it when absent (the runner user has
  sudo), keeping the nightly green until the runner image is rebuilt
  with make baked in — after which the steps become no-ops and can be
  dropped.
- `bouine_request_duration_seconds` minted ~9,600 idle series per
  configured route at startup and attributed every request to
  `_default`, because the router published the route as a request
  header the metrics middleware never read (Grafana Cloud showed the
  metric at ~20% of total scrape cardinality, bouine#607). Attribution
  now rides process-local fasthttp UserValues and reports the serving
  route's upstream pool — a small config-bounded set that still answers
  "which upstream is slow or 5xx-ing" — with pool-less and unmatched
  traffic landing on `_default` (a static-file route name can no longer
  leak into the `upstream_pool` label). The duration histogram drops
  the `source` axis (correlated with `cache_result`; no consumer
  queries it) and the 2.5/5/10s tail buckets (a cache's latency mass
  sits far below 1s; hung-fetch tails are already 5xx counts on
  `bouine_requests_total`), shrinking the histogram footprint ~90%.
  The dashboard rings keep per-route attribution, so the routes panel
  loses nothing.
- Singleflight followers of unbuffered streams (non-hinted SSE and
  Vary variant-overflow responses) got a 200 with an empty body: the
  leader streamed unbuffered but still published a body-less result,
  so followers waited out the leader's entire stream (up to
  `fetch_timeout`) for nothing — silent data loss for concurrent
  clients of the same URL. The leader now releases followers at
  header time with `ErrStreamUnshareable` and each follower fetches
  its own response outside singleflight (ADR-0042).

### Added
- Data-integrity regression net for the hot-store ownership bug class
  (bouine#611): a slow-client body-lifetime race on the standard
  fasthttp hit path (`ServeRequest` — the path that kept corrupting
  after the fast path was disabled) and on the Linux epoll reactor hit
  path; a chaos scenario that validates every payload byte under SIEVE
  eviction churn with a buffer-reusing origin (working set over a 2 MiB
  hot budget, `ClusterOptions.HotMaxBytes` knob added to the driver);
  and load-test scenario §3.7 (payload integrity under eviction churn,
  50k deterministic 64 KiB payloads, per-request boundary/rotating-probe
  checks plus sampled full byte compares, zero-tolerance threshold)
  registered in the nightly suite. All integrity layers verified
  red-capable: reverting the CloneForStorage fix makes each fail.
- Server-Sent Events now stream end to end. Requests announcing
  `Accept: text/event-stream` (the WHATWG client contract) are served
  as live unbuffered streams — never cached, never singleflight-
  collapsed, fetch slot released at header time, each event flushed
  as it arrives — including POST-based SSE (the dominant AI API
  shape), whose invalidation semantics are preserved (purge at header
  time on 2xx/3xx). A dedicated origin-pool client converts the
  absolute read deadline into per-read idle semantics (10-minute
  budget) and the H1 fall-through write path re-arms its write
  deadline per Write, so live streams survive indefinitely while
  dead peers and stalled clients are still cut. Non-hinted SSE
  responses stream unbuffered too but stay bounded by `fetch_timeout`
  (ADR-0042). Also fixes two latent bugs the work surfaced:
  `doFetchStream` dropped request bodies entirely, and `streamBypass`
  delivered streamed bodies in 4 KiB batches.
- The request-duration histogram is exposed natively (client_golang
  dual representation): classic `_bucket` series stay for
  layout-agnostic consumers, while the sparse-bucket native form lets
  Grafana Cloud / Mimir `histogram_quantile` work without
  materializing bucket series server-side. Resolution factor 1.1,
  capped at 80 sparse buckets with a 1h minimum reset window
  (adversarially probed: 10k distinct latencies hold the spread at 44
  buckets). The runbook documents the `metric_relabel_configs` recipe
  that drops the classic bucket series from scrapes and the one-field
  rollback. Zero-alloc gates `BenchmarkGate_HistogramObserve_Native`
  and `..._Distinct` pin 0 allocs/op; enabling the feature exposed a
  pre-existing `strconv.Itoa` per hit in `RecordHit`, now replaced by
  the existing statusStrings table.

### Changed
- The `method` label is gone from the data-plane RED metrics: no
  dashboard or SLO query used it, response bytes and status already
  answer everything consumers plot, and dropping the axis shrinks the
  pre-resolved slot table (the reactor metrics ring record is now
  entirely stable handler-owned strings). The access log keeps the
  method: logs are per-request, not label spaces.
- Go toolchain bumped from 1.27.0 to 1.27.1 (go.mod, CI workflow
  envs, digest-pinned `golang:1.27.1-bookworm` build image, prek
  GO_VERSION_STAMP refreshed) and all direct and indirect dependencies
  rolled forward.

## [0.5.7] - 2026-09-03

### Fixed
- Hot-store entries aliased the caller's body and header buffers when
  the slab was disabled (the default): `Put` stored the caller's
  `*Object` as-is, so any post-Put mutation or buffer reuse on the
  origin/revalidation/peer-promote paths changed the bytes an in-flight
  fast-path hit writev was serving — clients received well-framed 200
  responses with mutated or reused body bytes (the preprod front-office
  `Cannot read properties of undefined (reading 'forEach')` 500s on
  `/content/page/*`). `Put` now always stores a cache-owned clone
  (`Object.CloneForStorage`: copied body, deep-cloned header map), so
  every body a hit can alias is immutable-after-store and GC-pinned
  for the life of the write. The hit path stays zero-allocation; the
  copy lands on the miss path only. Regression-tested with a
  slow-reading client racing concurrent Put-overwrite, SIEVE eviction
  pressure, and caller buffer reuse.

## [0.5.6] - 2026-09-03

### Added
- Helm chart metadata controls (PR #602): global `commonLabels` /
  `commonAnnotations` applied to every rendered resource, and
  resource-specific labels/annotations for the data-plane Service
  (plus `loadBalancerSourceRanges` and `externalTrafficPolicy` when
  `type: LoadBalancer`), StatefulSet, HPA, NetworkPolicy, PDB,
  PrometheusRule, ServiceMonitor, Ingress, and ServiceAccount. A new
  dedicated `adminService` (ClusterIP by default) splits the admin
  plane (metrics, pprof, `/drain`, admin API) off the data-plane
  Service, so exposing the data plane via LoadBalancer can never
  expose the admin surface. With `autoscaling.enabled: true` the
  StatefulSet no longer renders `spec.replicas` — the HPA owns the
  replica count; GitOps users (e.g. ArgoCD) should add an
  `ignoreDifferences` entry for `/spec/replicas`.
- `admin.idle_timeout` (default 300s, PR #606): keep-alive idle
  timeout for admin-server connections, including cluster peer RPCs
  (`/v1/peer/*`). Previously a hard-coded 30s.

### Fixed
- Cluster peer RPC stale-connection failures (PR #606): the admin
  server's 30s idle timeout reaped keep-alive connections while peer
  clients still held them pooled, so the next peer-fetch/peer-put
  failed with EOF or broken pipe ("error in PipelineClient: EOF" in
  preprod) and fell back to origin, spiking latency and wasting origin
  bandwidth; `fasthttp.PipelineClient` does not retry requests that
  die on a pooled connection. The fix orders the timeouts instead of
  papering over them with retries: the peer client idle default stays
  at 120s, the admin server default rises to 300s so idle peer
  connections survive quiet periods, and config validation rejects any
  explicit `cluster.peer_max_idle_conn_duration >= admin.idle_timeout`
  at load time (plus negative values for either) so operator overrides
  cannot reintroduce the race.
- WAL async drain wrote one O_DSYNC `Write` syscall per entry, so
  draining a full sync channel (4096 entries) at Close issued 4096
  synchronous writes — slow enough on saturated disks to exceed test
  timeouts (CI hung in `TestAsyncDropOnFull` /
  `TestDroppedEntriesResets` cleanup) and avoidable syscall overhead in
  production. Each drain batch is now coalesced into a single durable
  Write on a reused ~168 KiB scratch buffer. The WAL write-duration
  metrics test is also made deterministic via `Sync()` instead of a
  fixed sleep racing the sync-loop ticker.

### Changed
- Helm: the `podAntiAffinity` values key (added in 0.5.3) is removed
  in favor of the raw `affinity` values (explicit affinity takes
  precedence); templates are normalized on `with` statements instead
  of mixed `if`/`with` logic.

## [0.5.5] - 2026-09-02

### Added
- **H1 epoll reactor** (`experimental.h1_reactor`, Linux-only, requires
  `experimental.h1_fast_path`, default off; ADR-0041): a
  single-goroutine event loop per plaintext listener that serves
  batches of cache hits from one `epoll_wait` wakeup — parse, cache
  lookup, and `writev` flush inline on raw fds, with no goroutine
  park/unpark per request. Gate benchmark: 370–405 ns and 0 allocs/op
  per reactor hit. Non-hit traffic (miss, conditional, range, pipelined
  bodies, oversize headers, malformed input) hands off *before any
  response byte is written* to the existing blocking parser with the
  buffered bytes replayed, so fall-through framing, smuggling 400s, and
  SWR semantics are shared, not reimplemented. Bounded by design: 4096
  connections per loop (overflow falls back to the blocking path), a
  bounded handoff-spawn queue, and the loop goroutine as sole owner of
  the epoll set. TLS listeners are never reactor-served. Config
  validation rejects `h1_reactor` without `h1_fast_path` at load time.
  The reactor is enabled in the nightly load-test configuration, so
  benchmark numbers from 0.5.4 and earlier are not comparable.
- Reactor steady-state safety nets, each observable per runbook
  `docs/runbook/51-h1-reactor.md`: a 5-minute write-timeout sweep drops
  clients that stop reading mid-response (they would otherwise pin the
  per-loop connection budget); an idle sweep closes keep-alive
  connections at `listen.idle_timeout` parity with the blocking path;
  async hit metrics use a per-loop ring (drop-newest on overflow,
  counted and logged at shutdown) so the metric hook is never serial
  loop time; and stuck-writer, spawner-saturation, and shutdown-storm
  regression tests pin the contracts.

### Fixed
- `request.strip_prefix` on proxied routes was parsed and validated but
  never applied since the fasthttp-native migration (v0.5.0): origins
  received the full prefixed path (issue #595). The stripped URI is now
  written at every origin-bound request site (foreground and streaming
  miss, bypass, foreground and SWR-background revalidation,
  refresh-before-expiry, POST invalidation), while cache keys, ban
  matching, `X-Bouine-Path`, and `Location` keep the original path per
  the documented contract. `stripPrefixFastHTTP` (static routes) now
  strips path and query together, fixing a dropped query string; the
  boundary rules live in one exported helper shared by both sites.
- Nightly load-test runner: the k6 install had failed with "Permission
  denied" on every nightly since Aug 9 (23 consecutive red runs, no
  performance baseline since the fast path landed) because the container
  runs as uid 1001 against a root-owned `/usr/local/bin`. The install
  now uses sudo and hands ownership to the runner user; a prerequisites
  check fails fast with a clear message.
- Nightly load-test suite reliability: the load-gen container needed
  bash for its scenario drivers, its memory limit OOM-killed every k6
  scenario, it could not write to the `/results` bind mount, and
  compose reused stale per-project images instead of the built ones —
  all now fixed; the restored origin Dockerfile needed its fasthttp
  dependency.

### Changed
- Reactor loop cost work (all measured, gates and cache-tests
  conformance unchanged): hit responses flush via one zero-copy,
  zero-alloc `writev` over the fast path's `net.Buffers` with
  exact-offset resume on partial writes (previously a full-body memcpy
  per hit); redundant `epoll_ctl` re-arming is elided by tracking
  per-connection interest; four O(NHeaders) header re-scans and the
  ~3.3 KB per-request struct memset collapse into a fused header-parse
  pass with a ScanFlags bitmask; hits within a cached wall-clock second
  reuse a fully serialized response head stored on the object.
  FastPath_Hit gate: 181→129 ns (−29%, benchstat p=0.002).
- Reactor keep-alive RTT: a bounded adaptive busy-poll after each
  served batch cut single-client keep-alive p50 from 41.7 to 10.2 µs
  (−75%) and lifted sustained 16-client throughput from 138k to 160k
  RPS (+16%) at equal CPU, with measured zero CPU ticks over an idle
  2 s window (not a busy loop). The spin budget defaults to 80 and is
  operator-overridable via `BOUINE_REACTOR_SPIN_BUDGET` (0 disables) for
  A/B and field rollback.
- The nightly scenario set is trimmed to fit the job budget: the
  20-minute `3.4_working_set_overflow` eviction scenario and the
  duplicated 50k/100k ramp legs are cut from the nightly default
  (restorable ad hoc via `SCENARIOS`/`RATES_OVERRIDE`), and a
  competitor's k6 threshold no longer fails the suite.

## [0.5.4] - 2026-09-01

### Added
- `listen.idle_timeout` (default 120s): one knob for the client-facing
  keep-alive idle timeout, replacing the hard-coded 120s literals
  duplicated across the fasthttp listeners and the H1 fast-path parser
  (which remain as zero-value fallbacks). With an upstream proxy or LB
  in front, keep its keep-alive idle timeout below this value so it
  closes idle connections first.
- `upstream_pools[].connect.max_idle_conn_duration` (default 90s): how long
  idle pooled origin connections are kept. Keep it below any LB idle
  timeout between bouine and the origin (e.g. AWS NLB 350s).

### Fixed
- Helm chart: the HPA rendered `behavior.scaleDown.stabilizationSeconds`,
  a field that does not exist in the `autoscaling/v2` API, so the API
  server rejected the HPA at apply time for any install with
  `autoscaling.enabled: true` (present since chart 0.1.2, issue #582).
  The template now renders `stabilizationWindowSeconds`; the
  `autoscaling.scaleDownStabilizationSeconds` values key is unchanged
  but its default is lowered from 300 to 120 for faster scale-down
  reaction.
  Rendered chart manifests are now validated against Kubernetes strict
  schemas (kubeconform) on every commit that touches the chart.
- The `upstream_pools[].connect.*` settings (`timeout`, `keep_alive`,
  `max_connections`, `response_header_timeout`) were validated but silently
  ignored by the origin client (issue #579; `hedge_timeout` remains
  reserved for future use). They now flow into the shared origin fasthttp
  client. Zero values keep the previous hard-coded defaults (10s dial,
  30s keep-alive, 64 conns/host, 30s response header), so no config
  change is needed.
- Origin connections are now pooled per upstream pool instead of per route
  handler: `connect.max_connections` is enforced once per origin host even
  when several routes share a pool, and repeated handler construction no
  longer replaces the pool's client.

## [0.5.3] - 2026-08-31

### Added
- Slow-origin overload shedding (issue #562): foreground misses that
  cannot acquire an origin-fetch slot within the new
  `fetch_wait_timeout` (default 100ms, validated max 1s) shed instead of
  parking without bound — a stale object in scope is served stale
  (RFC 5861-style), otherwise the client gets 503 + `Retry-After: 1`,
  distinct from the 502 origin-failure mapping. Singleflight and
  inflight-stream followers un-park with the leader's shed result. The
  new `bouine_fetch_shed_total` counter exposes the shed rate for
  alerting.
- Helm: expanded StatefulSet controls — pod annotations/labels,
  affinity and raw podAntiAffinity, nodeSelector, tolerations,
  priorityClassName, dnsPolicy/dnsConfig, updateStrategy.type,
  podManagementPolicy, warm-volume-claim labels/annotations, optional
  persistentVolumeClaimRetentionPolicy, and ServiceMonitor
  relabelings/metricRelabelings.

### Fixed
- Slow-origin livelock (issue #562): foreground miss paths parked on
  the per-route origin-fetch semaphore with a dead cancellation arm
  (`context.Background()`), so arrival rate above drain rate piled
  request goroutines without bound until the pod entered a
  non-recovering livelock. Slot acquisition now tries non-blocking
  first (zero allocs), then a timer-bounded wait before shedding.
- H1 fast path (experimental.h1_fast_path): five latent correctness
  gaps closed, then enabled in the loadtest configuration — every
  previous nginx/varnish/envoy comparison had accidentally measured
  the slow middleware path with the zero-alloc hit parser unused.
  - Fast-path StaleHit now triggers stale-while-revalidate background
    revalidation (an `onStale` hook wired by the engine); previously
    stale objects served via the fast path never refreshed.
  - Fall-through request bodies are no longer truncated when they span
    multiple TCP reads: the fallback handler re-parses the request
    from a buffered prefix + the live socket with full framing
    (Content-Length, chunked, trailers, Expect: 100-continue).
  - Bytes pipelined after a cache-hit request are consumed by the
    fallback handler instead of being silently discarded.
  - Requests with headers larger than the 16 KiB parser buffer are
    served via the fallback handler instead of being dropped.
  - Ambiguous framing (Content-Length + Transfer-Encoding, duplicate
    Content-Length) is rejected with 400 and connection close per
    RFC 9110 §6.6.2 instead of being served.
- h1parser keep-alive idle timeout raised from 10s to 120s to match
  the fasthttp listener (visible in k6 as elevated reconnection time).
- Fast-path hits report `route=_default` in Prometheus labels (was the
  empty string, taking the slow WithLabelValues fallback path).
- h1parser clock now uses `platform.CoarseNow` on Linux, matching the
  dataplane middleware (~2-4ns vs ~25-40ns per call).

### Added
- Experimental epoll reactor for batch cache-hit serving
  (`experimental.h1_reactor`, Linux only, requires `h1_fast_path`,
  default off; ADR-0041). One goroutine per listener multiplexes all
  hit-path connections — one `epoll_wait` wakeup serves a batch
  instead of one goroutine park/unpark per request, which is the
  residual structural gap to nginx's worker event loop. Misses,
  conditional requests, ranges, pipelined bodies, and oversize
  headers hand off to the existing blocking parser path unchanged.
  Enabled in the loadtest configuration as the measured increment on
  top of the blocking-path fast-path numbers the nightly runner
  established; if nightly numbers don't move, the flag goes back off.

### Fixed (reactor review round)
- Handed-off connections no longer leak their fd: the blocking-parser
  goroutine spawned at handoff now closes the connection when Serve
  returns (previously every miss/handoff pinned its fd in CLOSE_WAIT
  forever, burning the fd table at miss-heavy traffic).
- Reactor shutdown is wired: ctx cancellation closes the listener and
  stops the loop, Listener.Shutdown drains in-flight handed-off
  requests via a WaitGroup, and the accept loop survives transient
  Accept errors (EMFILE, ECONNABORTED) instead of dying permanently —
  previously the loop spun forever after cancellation and the shutdown
  sequencer closed the store under live handed-off requests.
- The reactor's idle budget is now per-request (measured from the
  request's first byte), closing the slowloris hole where a client
  dribbling one byte per interval kept resetting a last-byte-based
  clock forever.
- The idle sweep no longer kills connections that are mid-flush to a
  slow client: writers are governed by the write safety net, not the
  read idle budget.
- `Connection: close` on a cache hit is honored: the fast path emits
  the close trailer (RFC 9110 §9.6) and both the blocking parser and
  the reactor close the connection after the response instead of
  parking it for the full 120s idle window.
- The reactor's first hit no longer pays a redundant `epoll_ctl MOD`:
  registration records the armed interest mask, so the common
  full-flush case issues zero `epoll_ctl` syscalls per request, as the
  code comments always claimed.
- Fast-path hits reuse a per-second composed response head cached on
  the object: status line + static + dynamic headers are a pure
  function of the object, unix second, and composition inputs, so hits
  inside a cached second skip per-hit header appends entirely (the
  last real per-hit CPU in the fast path after the parser work).
- The reactor's per-hit scratch re-zero (~4 KiB copy per request,
  duplicating the reset parseBuffer already does) and a dead
  never-read `writeVecOffs` field were removed.
- The two broken epoll tests were fixed or deleted: the keep-alive
  test actually serves two hits on one connection now, and the
  miss-handoff test that asserted nothing is replaced by one that
  proves the handoff serves the miss and closes the connection.

### Changed
- `bench/loadtest/config/bouine.yaml` enables
  `experimental.h1_fast_path` so proxy comparisons exercise the
  production hit path. Nightly loadtest results from 0.5.2 and earlier
  were measured without it and are not comparable.
- `listen.max_connections` now ships enabled (4096 default config,
  8192 production / 16384 HA Helm values): under HTTP/1.1 a parked
  handler holds its connection, so the cap puts a hard ceiling on the
  goroutine pile even if parking is ever reintroduced. Idle keep-alive
  connections hold a slot too.
- Helm: the duplicate PodMonitor was removed in favor of the
  ServiceMonitor, whose default scrape interval relaxed from 15s to
  60s; default topologySpreadConstraints now use ScheduleAnyway with
  both zone and hostname keys.
- `request_duration_seconds` no longer enables Prometheus
  native-histogram bucketing: the sparse-bucket math cost per Observe
  was called out in the hit-path plan, and no dashboard queries native
  histograms (all PromQL uses classic `_bucket` series).

## [0.5.2] - 2026-08-30

### Added
- `fetch_timeout` is now actually enforced in production: the previous
  context-based timer never reached the transport, so every origin
  fetch ran under a fixed 60s fallback regardless of configuration.
  Foreground and streaming fetches now use kernel-level connection
  deadlines; background fetches use a deadline context so shutdown
  cancellation still works.
- `make bump-go-stamp` updates the GO_VERSION_STAMP that keys the CI
  prek cache (see below).
- Integration test for graceful shutdown over TLS (the protocol-
  independent intent previously covered by the deleted HTTP/2 test).

### Fixed
- Hit-path tail latency: the h1parser allocated a ~4KB request struct
  per request (99.3% of allocation volume under load), driving ~63 GC
  cycles/s. Requests now reuse a per-connection scratch struct —
  measured allocation drop of ~466× and GC cycles from 1074 to 5 per
  load window, p99 −10%.
- Data race in streaming singleflight: followers could read the
  leader's response headers while the pooled fasthttp response was
  being reset for reuse (visible in the chaos suite under `-race`).
- Data race in stale-while-revalidate: the background revalidation
  goroutine read request method/URI/host bytes from the connection's
  recycled request buffers after the handler returned.
- Integration driver: cross-node tests failed with `lookup testhost:
  no such host` — the driver dialed the Host-header override instead
  of only overriding the header.
- `Vary: *` on any field line now blocks storage: the Map-based check
  read only the first header value and missed stars on later lines
  (caught by cache-tests vary-syntax-empty-star-lines).
- Multi-line `Cache-Control` and `Vary` response headers now combine
  per RFC 9110 §5.2 in the miss-path cacheability check.
- Prometheus label classification: the middleware fallback path now
  reports the real HTTP method instead of squashing it to "OTHER".
- Nightly stress test (k8s): the kubeconfig step hard-failed with
  `base64: invalid input` when the secret was stored as raw YAML; it
  now accepts either encoding and fails with an actionable message.
- False-positive goleak failures from fasthttp background goroutines.
- Deleted the accidentally resurrected HTTP/2 integration tests: the
  data plane is HTTP/1.1-only by ADR-0034, so multiplexing and h2c
  tests cannot pass by design.

### Changed
- MISS-path allocation cuts (measured on the cacheable-miss benchmark:
  24 → 13 allocs/op, −30% CPU; no-store miss −14%; Vary miss −13%;
  data-plane middleware 4 → 0 allocs/op with access logging off):
  transient origin bodies are transferred by buffer ownership instead
  of a full-body copy; non-cacheable misses no longer build a header
  map (byte-level cacheability precheck); unique per-object header
  values (X-Bouine-Path/Host) skip global interning; the singleflight
  leader table is sharded instead of a sync.Map; the access-log-only
  cacheKey user value is stored only when key logging is enabled.
- Benchmark gate `H1Parse_Get` now exercises the full production parse
  path so per-request allocations fail the zero-alloc budget.
- The `Handler_CacheMiss_Cacheable` allocation budget is 13 (was 23
  pre-optimization; briefly 24 while `pkg/unique` header interning
  added an entry-node allocation per miss).
- CI prek hook-environment cache re-enabled: its cache key is now
  Go-version-stamped via `.pre-commit-config.yaml`, so a Go bump can
  no longer serve a stale golangci-lint binary (the failure that
  originally forced the cache off). A new prek hook enforces the
  stamp stays in sync with go.mod.

## [0.5.1] - 2026-08-26

### Added
- Stress-test diagnostics metrics for WAL, warm tier, origin, and peer
  fetch subsystems (15 new Prometheus metrics).
- `hot_store_max_bytes` and `warm_store_max_bytes` gauges for fill-ratio
  computation.
- `request_queue_depth` and `peer_fetch_active` gauges for CPU starvation
  and in-flight RPC detection.

### Changed
- Reordered Go struct fields across 58 files to minimize padding waste
  (govet fieldalignment), and enabled the fieldalignment linter to
  prevent regressions.
- Zero-copy header interning with `unsafe.String` in `FromFastHTTP` —
  header keys and values are converted to strings without allocation,
  then interned via `unique.Make`.
- `warm_mmap_page_faults_total` renamed to
  `warm_mmap_resident_page_delta_total` to accurately describe the
  mincore-based resident-page delta it measures.
- WAL `WriteTotal` now counts all write attempts including drops; drop
  rate is `drops / writes`.
- `classifyConnError` helper distinguishes timeout/refused/reset/error
  instead of hardcoding generic labels.

### Fixed
- Keep-alive preserved after cache miss in h1parser — the connection is
  no longer terminated on every fallthrough, reducing connection churn
  under mixed hit/miss workloads.
- Reduced `SetReadDeadline` syscalls: deadline is set once at connection
  start and refreshed lazily (only when remaining time drops below 2s).
- `Connection: close` propagation from request to response per
  RFC 9110 §7.6.1.
- `Compact()` early return now observes compaction duration even for
  no-op compactions.
- `TestLog_QueueDepth` now asserts the correct queue depth instead of
  `>= 0`.
- `TestMetrics_ObserveDurationZero` no longer uses a pointless
  `time.Sleep`.

## [0.4.3] - 2026-08-21

### Added
- Nightly build workflow.
- Cloudflare invalidation propagation with batching, circuit breaker, DLQ,
  and multi-token support.

### Changed
- Go toolchain bumped from 1.26.6 to 1.27.0.
- Per-segment incremental compaction to eliminate periodic latency spikes.

### Fixed
- Cluster: gated storage behind ownership in strong mode for 3x fleet cache.
- Bench: skipped unit tests in bench-gate to prevent CI timeout.
- Multiple nightly workflow failures resolved across lint, fuzz, docker, and
  stress-test jobs.

## [0.4.2] - 2026-08-19

### Added
- Cachaner eviction policy with pluggable selection.
- Evictor package for pluggable eviction policies.

### Changed
- Dashboard accessibility improvements for WCAG 2.0 AA.
- DCO sign-off required on all commits.
- Docker build context trimmed via `.dockerignore`.
- CI jobs (conformance, bench, integration) run in parallel.

### Fixed
- Stayin-alive log levels corrected, WAL snapshot written on close.
- Build env vars, debug stripping, and reproducible builds.
- Decoupled hot SIEVE eviction from warm tombstone.
- Poll `/readyz` instead of `/healthz` in integration driver.
- Test coverage increased across dashboard, server, admin, `pkg/api`, and
  `cmd` packages.

## [0.4.1] - 2026-08-17

### Fixed
- Go stdlib CVE fixes (toolchain bumped to 1.26.6).
- Static-file handler: removed global MIME table mutation, fixed range
  double-open, added mtime ETag fallback.
- Platform `pwritev`: completed short writes and returned a typed error
  from the non-Linux stub.
- Admin API: wired `MaxBodyBytes` through config and rejected empty batch
  URLs (adversarial input hardening).

### Added
- Homebrew formula and automated update workflow.
- CodeQL code-scanning workflow for Go.
- Codecov coverage reporting and badge.
- Fuzz targets for cache key, Vary, storage codec, and cluster codec.
- Goroutine-leak detection and storage-corruption tests.
- TLS and HTTP/2 integration tests.

### Changed
- Test coverage push: cache 67.8% → 91.1%, server 34.1% → 65.2%,
  dashboard 27.8% → 58.4%, observability 55.0% → 79.8%, platform 9.1% →
  100% (non-Linux).
- Merged standalone `_extra_test.go` / `coverage_test.go` files into
  existing test files.
- Auto-rebase CI hardened (PAT, mergeStateStatus UNKNOWN, self-hosted
  runner no-op).

## [0.4.0] - 2026-08-11

URL normalization, 128-bit cache keys, admin API & CLI additions,
Helm/Grafana expansion. A release candidate (`v0.4.0-rc1`) was published
on 2026-08-11 with the same content.

### Added
- **URL normalization** for cache-key canonicalisation (maximises hit
  ratio across equivalent URLs).
- **128-bit cache key** via a single XXH128, replacing the previous
  double-hash scheme.
- **Admin API:** `GET /v1/stats`, `GET /v1/config`, and
  `GET /v1/debug/cachecheck` (cache-key debugging endpoint).
- **CLI:** `config validate`, `config schema`, shell completion commands,
  and `surrogate_key` support on purge/ban/refresh.
- **Config:** environment-variable interpolation in config files.
- **Helm chart:** ServiceAccount, Ingress, PodMonitor, extraVolumes,
  NOTES.txt, values schema, GPG signing for Artifact Hub,
  PrometheusRule CRD with alerting rules, chart tests, and values
  examples.
- **Grafana:** storage, cluster, and ops dashboards.
- **OpenAPI 3.0** spec for the admin API.
- Warm-tier disk-exhaustion runbook.
- Community section, contributors section, architecture diagram, and
  pronunciation guide in README.
- CodeQL and benchmark/conformance/integration/chaos CI gates enabled.

### Changed
- **Breaking (SDK):** removed `bouineapi.Client.Reload` and `ReloadResult`
  (see `[Unreleased]` above). The admin `POST /v1/config/reload` endpoint,
  the dashboard "Reload config" button, and `ReloadFn` are gone; bouine
  applies config via rolling pod restart.
- Simplified config by dropping dead fields and inferring others.
- Test assertions migrated to testify (ADR-0028).
- Linux CI jobs moved to self-hosted runners.
- Cosign-signed Docker images in the release workflow.
- Docker images signed; base image and dependencies bumped for CVE fixes.

### Fixed
- Cache: purge now deletes Vary variants stored under composite keys;
  `Vary:*` is non-matchable per RFC 9111 §4.1; restored stale-on-error
  fallback without SIE window; stopped value-copying
  `api.Object`'s `atomic.Pointer[[]byte]`; owned SWR background
  goroutines to prevent use-after-close on shutdown.
- Cluster: capped `HandoffQueueDepth` upper bound in `cluster.New`;
  eliminated data race in gossip drop metric; detached broadcast context
  from engine lifecycle and shared fetcher TLS transport; increased
  handoff queue depth.
- Storage: prevented warm.Compact racing with concurrent Puts; prevented
  tombstone queue overflow with a dedicated drain goroutine; report
  dropped tombstones in drain goroutine.
- Admin: exempted `/v1/peer/metrics` from auth; cleared per-request write
  deadline on `/drain` so the preStop hook survives; dropped no-op
  config-reload feature.
- Origin: split active/passive health counters, fixed ejection dead under
  load.
- Server: added HTTP smuggling defenses to `h1parser`.
- Observability: prevented attacker-controlled `route` label via inbound
  header.
- Dashboard: closed reflected-XSS in `apiOK`/`apiError` via templ.
- SDK: capped error body, added default timeout, removed dead `Stable`
  types.
- Bench: raised `Handler_CacheMiss_Cacheable` gate to 58.
- Six low-effort correctness and security fixes from status review.
- Anonymised internal infrastructure leaks and added benchmark disclaimer.
- Corrected inaccurate NGINX and Varnish migration guides.

## [0.3.7] - 2026-07-16

### Changed
- Hot tier Go heap moved into mmap to reduce GC pressure at scale.

## [0.3.6] - 2026-07-16

### Fixed
- `serializeHead` was too memory-intensive when no cache hits were present.

## [0.3.5] - 2026-07-15

### Changed
- Major warm-tier performance improvements (fewer allocations, faster
  compaction).

## [0.3.4] - 2026-07-16

### Fixed
- Bounded concurrent connections to prevent FD exhaustion under load.

### Changed
- Pre-serialized response headers in the HTTP/1.1 fast path.

## [0.3.3] - 2026-07-15

### Fixed
- Zero-allocation hit-path regression on the fast path.

## [0.3.2] - 2026-07-15

### Fixed
- Performance regression on the fast path introduced in v0.3.0.

## [0.3.1] - 2026-07-15

### Fixed
- Race condition and deadlock in the cluster peer-fetch path.

## [0.3.0] - 2026-07-14

### Changed
- Major performance improvements: RPS-per-core closure across 9 optimisation
  phases to close the gap with other HTTP caches. Includes fast-path tricks
  for the hit path.

## [0.2.7] - 2026-07-13

### Changed
- Drastically improved eviction efficiency in the SIEVE hot-tier implementation.

## [0.2.6] - 2026-07-13

### Fixed
- Cluster joining regression introduced in v0.2.5.

## [0.2.5] - 2026-07-13

### Fixed
- Startup failure under WAL pressure and lock contention.

## [0.2.4] - 2026-07-12

### Changed
- Performance tuning to match expected RPS targets.

## [0.2.3] - 2026-07-12

### Changed
- Massive performance tuning, including Linux-specific optimisations.

## [0.2.2] - 2026-07-11

### Added
- Advanced refresh feature for high-cardinality and low-TTL scenarios
  (refresh-before-expiry with configurable thresholds).

## [0.2.1] - 2026-07-11

### Fixed
- In-flight crashes on origin errors (nil-pointer on cancelled upstream
  responses).

## [0.2.0] - 2026-07-08

### Changed
- Repository transferred to `bouine-cache` org and `bouine.org` domain.
- Async WAL fsync to eliminate goroutine serialisation.
- Warm-tier eviction (SIEVE) implemented with proper cross-tier coordination.
- Warm-tier metrics and dashboard panels exposed.

### Fixed
- WAL init wired to `OpenAsync` and flushed on `Close`.
- SIEVE `Delete` leak, `Put` overwrite stats, `Compact` pool drain.
- Compaction temp-store eviction, `stats.bytes` recomputed from index after
  compact.

## [0.1.25] - 2026-07-07

### Fixed
- WAL slow startup under large segment count.

## [0.1.24] - 2026-07-06

### Changed
- Improved refresh feature to increase cache hit ratio.

## [0.1.23] - 2026-07-06

### Changed
- Major improvements to the refresh (soft-purge) feature.

## [0.1.22] - 2026-07-06

### Changed
- Peer-fetch performance improvements.

## [0.1.21] - 2026-07-05

### Fixed
- Release automation fix (no code change).

## [0.1.20] - 2026-07-05

### Added
- pprof endpoints on the admin port.

### Changed
- Object size reporting accuracy (`objSize` honesty).
- `hot_store_bytes` documentation.

## [0.1.19] - 2026-07-03

### Added
- Refresh-before-expiration feature.
- Source metrics for cache objects.
- Warm-tier blob eviction.

### Fixed
- Eviction vs anti-entropy interaction.

## [0.1.18] - 2026-07-03

### Changed
- RAM and heap enhancements, autoscaling improvements.

## [0.1.17] - 2026-07-02

### Added
- Custom binary codec for gossip serialisation (lower CPU + bandwidth).
- Admin auth and rate limiting hardening.

## [0.1.16] - 2026-07-02

### Added
- Anti-entropy metrics and fix.

### Changed
- Go dependency updates, cache memory improvement.

## [0.1.15] - 2026-07-01

### Fixed
- Warm-tier fix, cache RAM stability improvements.

## [0.1.14] - 2026-07-01

### Fixed
- Cache and OOM fixes.

### Changed
- Insights dashboard improvement.

## [0.1.13] - 2026-07-01

### Fixed
- Same fixes as v0.1.12; bumped to force Docker pull (stale layer cache).

## [0.1.12] - 2026-07-01

### Fixed
- Cache OOM improvement (bounded inline eviction).
- Dashboard improvements.

### Fixed
- Cache correctness fixes.

## [0.1.11] - 2026-06-30

### Added
- Dashboard improvements, full-mode replication reconciliation.

### Fixed
- Multiple bug fixes across cluster and dashboard.

## [0.1.10] - 2026-06-29

### Fixed
- Multiple critical fixes across cache, cluster, and storage.

## [0.1.9] - 2026-06-26

### Fixed
- OTLP endpoint scheme stripping (final OpenTelemetry fix).

## [0.1.8] - 2026-06-26

### Fixed
- Negative duration rejection in route cache and pool policies.
- OpenTelemetry configuration fix.

## [0.1.7] - 2026-06-26

### Fixed
- Latency histogram merging across peer summaries.
- Multiple bug fixes.

## [0.1.6] - 2026-06-25

### Added
- `exclude_headers` config field to exclude request headers from
  Vary-based cache keys.

## [0.1.5] - 2026-06-25

### Fixed
- Long URL issue (stack buffer bumped to 4 KB, long-URL benchmark added).

## [0.1.4] - 2026-06-25

### Fixed
- Peer-fetch latency measurement (around the RPC, not after it).
- Multiple performance improvements and fixes.

## [0.1.3] - 2026-06-19

### Fixed
- `ttl_default` now honored for responses with no freshness headers.

## [0.1.2] - 2026-06-15

### Added
- New operator dashboard **Performance** page collecting latency telemetry:
  p50 / p90 / p99 and average latency KPIs, a latency-distribution
  histogram, a latency-over-time chart (p99 + average), and derived health
  signals — Apdex score, SLO compliance bars (≤10ms / ≤100ms / ≤1s), and
  tail-latency ratios.

### Changed
- De-cluttered the dashboard **Overview**: the latency-distribution chart
  moved to the new Performance page and the stale-serving panel was removed.
- Moved the **Cloudflare CDN** status block from the Overview to the
  **Invalidation** page, where CDN propagation is operationally relevant.
- The chart release no longer claims the repository "Latest" pointer; the
  application release always owns it, so the documented install one-liner
  never resolves to a binary-less chart release.

## [0.1.1] - 2026-06-15

### Added
- Operator dashboard overview now reports a real latency distribution:
  p50 / p90 / p99 percentiles and a log-scale histogram chart, replacing the
  previous running-max p99 approximation. Latency is recorded on the
  alloc-free request hot path.
- Overview stale-serving panel surfacing stale-served and revalidation rates
  per minute and the stale share.
- Route table now shows the request methods and per-route cache features
  (TTL overrides, query-param stripping, max object size, etc.).
- Full-replication clusters get a dedicated dashboard replication panel
  (objects/bytes sent and received, throughput, last activity).
- Build version is shown in the dashboard sidebar.

### Changed
- Dashboard tagline no longer describes bouine as a "reverse-proxy".
- Migrated `cloudflare-go` v2 → v4 (maintained major; identical purge surface).
- Documentation corrected for open-source release (project layout, Makefile
  targets, security reporting channel).

## [0.1.0] - 2026-06-10

First tagged feature release of bouine — a cloud-native HTTP cache in Go
(RFC 9111 compliant, zero-alloc hit path, gossip clustering, no external
K/V store).

### Added

Five new per-route configuration capabilities for production caching:

- **Method-based route matching (`match.methods`)** — restrict a route to
  specific HTTP methods (e.g. `[GET, HEAD]`), so reads and writes on the same
  path can have independent cache policies and pools.
- **Upstream path rewriting (`request.strip_prefix`)** — strip a path prefix
  before forwarding to the upstream (e.g. `/api/v1/users` → `/users`). The
  cache key keeps the original path, so routes never collide.
- **Object size limit (`cache.max_object_size`)** — skip caching responses
  larger than a configured size; they are still proxied, so large downloads
  don't evict useful entries.
- **Cache-key query stripping (`cache.key.strip_query_params`)** — drop
  tracking/analytics params (`utm_source`, `fbclid`, …) from the cache key
  while still forwarding them to the origin — eliminating cache fragmentation.
  Zero added allocations on the hit path.
- **Per-route `ttl_override`** — decouple bouine's storage lifetime from the
  upstream `Cache-Control` forwarded to a downstream CDN.

### Changed

- **Breaking:** Responses carrying `Set-Cookie` are **no longer cached by
  default**, matching nginx's `proxy_cache` behaviour and preventing
  session-cookie replay across users. Opt back in per-route with
  `cache.allow_set_cookie: true` (which caches but strips `Set-Cookie` from
  the stored copy). Operators who intentionally cached such responses must
  add this field.

## [0.0.9] - 2026-06-09

Helm and documentation public release. Pre-release covering open-source
readiness: documentation sync, security hardening, dependency audit,
Helm chart publishing to Artifact Hub, and CI pipeline.

### Added
- Helm chart published to Artifact Hub.
- Gitleaks allowlist and dependency license audit.
- Storage metrics, exemplars, trace propagation, dashboard panels.
- Hot store panels to RED dashboard.
- Cloudflare CDN invalidation propagation.
- Eventual and full consistency modes for clustering.
- SLO documentation, rolling-restart runbook, OTel L1 tracing.
- Conformance +21 tests, broadcast metrics, soak/chaos, Varnish guide.
- Background sweeper + bounded inline eviction.
- Lock-free ban check on hot Get path.
- In-process integration tests (Docker dropped).
- Chaos test suite with 8 scenarios.

### Changed
- Layer renumbering: L3–L9 → L2–L8 after L1+L2 merge.
- Merged L1+L2, replaced collapse with singleflight, dropped prefetch and
  TLS watcher.
- Dropped PROXY protocol, HTTP/3, W-TinyLFU phantom, Experimental struct.
- `cloudflare-go` v2 → v4 migration.
- Docker image location switched to Docker Hub.

### Fixed
- All 16 audit findings (correctness, cluster, observability, maintenance).
- PartialPartition chaos test de-flake.
- Golangci-lint errors from full-scan CI step.

## [1.0.0] - 2026-06-XX

First public release. A horizontally-scalable, observability-first HTTP/1.1
+ HTTP/2 reverse-proxy cache, designed for Kubernetes.

### Added

- **Cache engine (RFC 9111)** — freshness, `stale-while-revalidate`,
  `stale-if-error`, heuristic caching, `Vary` canonicalisation, conditional
  requests (ETag / Last-Modified), `CDN-Cache-Control`, `must-understand`,
  negative caching, jittered TTLs, soft-purge (refresh).
- **Storage (L2)** — sharded in-RAM hot tier with SIEVE eviction and a
  lock-free ban check on the Get path; mmap-backed warm tier with a
  write-ahead index log and background tombstone compaction; background
  eviction sweeper.
- **Clustering (L5)** — `memberlist` gossip membership, consistent-hash ring
  with bounded loads, peer fetch (HTTP/2 over mTLS), purge/ban broadcast,
  anti-entropy reconciliation, versioned wire protocol. Strong / eventual /
  full-replication consistency modes.
- **Origin (L4)** — connection pool, active + passive health checks, hedged
  requests, request collapsing, circuit breaker, per-pool upstream TLS
  (mTLS, custom CA, SPKI pinning).
- **Control plane (L6)** — `net/http` admin API: purge, ban, refresh,
  config reload, cluster peers, stats, health/readiness, Prometheus,
  pprof. Bearer-token / mTLS auth on write endpoints.
- **Operator dashboard** — embedded `templ` + htmx UI (throughput, cache
  breakdown, cluster ring, invalidation log), session-cookie auth.
- **Observability (L7)** — Prometheus metrics, OpenTelemetry traces (OTLP),
  structured `slog` access logs, pprof.
- **Cloudflare integration** — propagates purge/ban/refresh to the
  Cloudflare Cache API.
- **CLI** — `serve`, `purge`, `ban`, `refresh`, `cluster peers`, `version`.
- **Go SDK** — `pkg/bouineapi` typed client for the admin API.
- **Kubernetes** — Helm chart (StatefulSet, headless Service, PDB,
  topology spread, NetworkPolicy), graceful shutdown sequence.

### Performance

- Zero-allocation hit path (`allocs/op = 0` on `HotStore_Get_Hit`,
  `SIEVE_Access`, `Evaluate_Hit`), benchmark-gated in CI.

### Compliance

- **342/365 (93.7%)** on
  [`http-tests/cache-tests`](https://github.com/http-tests/cache-tests).

### Not yet implemented (deferred — see `docs/architecture.md §1.2`)

- Prefetching (Link preload / sitemap crawler).
- HTTP/3 (client- and origin-facing).
- VCL-compatible shim.
- Data-plane authentication and per-route rate limiting.
- AI traffic-analysis insights.

[Unreleased]: https://github.com/bouine-cache/bouine/compare/v0.9.1...HEAD
[0.9.1]: https://github.com/bouine-cache/bouine/releases/tag/v0.9.1
[0.9.0]: https://github.com/bouine-cache/bouine/releases/tag/v0.9.0
[0.8.1]: https://github.com/bouine-cache/bouine/releases/tag/v0.8.1
[0.8.0]: https://github.com/bouine-cache/bouine/releases/tag/v0.8.0
[0.7.6]: https://github.com/bouine-cache/bouine/releases/tag/v0.7.6
[0.7.5]: https://github.com/bouine-cache/bouine/releases/tag/v0.7.5
[0.7.4]: https://github.com/bouine-cache/bouine/releases/tag/v0.7.4
[0.7.3]: https://github.com/bouine-cache/bouine/releases/tag/v0.7.3
[0.7.2]: https://github.com/bouine-cache/bouine/releases/tag/v0.7.2
[0.7.1]: https://github.com/bouine-cache/bouine/releases/tag/v0.7.1
[0.7.0]: https://github.com/bouine-cache/bouine/releases/tag/v0.7.0
[0.6.7]: https://github.com/bouine-cache/bouine/releases/tag/v0.6.7
[0.6.6]: https://github.com/bouine-cache/bouine/releases/tag/v0.6.6
[0.6.5]: https://github.com/bouine-cache/bouine/releases/tag/v0.6.5
[0.6.4]: https://github.com/bouine-cache/bouine/releases/tag/v0.6.4
[0.6.3]: https://github.com/bouine-cache/bouine/releases/tag/v0.6.3
[0.6.2]: https://github.com/bouine-cache/bouine/releases/tag/v0.6.2
[0.6.1]: https://github.com/bouine-cache/bouine/releases/tag/v0.6.1
[0.6.0]: https://github.com/bouine-cache/bouine/releases/tag/v0.6.0
[0.5.30]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.30
[0.5.29]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.29
[0.5.28]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.28
[0.5.27]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.27
[0.5.26]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.26
[0.5.25]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.25
[0.5.24]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.24
[0.5.23]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.23
[0.5.22]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.22
[0.5.21]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.21
[0.5.20]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.20
[0.5.19]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.19
[0.5.18]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.18
[0.5.17]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.17
[0.5.16]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.16
[0.5.15]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.15
[0.5.14]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.14
[0.5.13]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.13
[0.5.12]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.12
[0.5.11]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.11
[0.5.10]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.10
[0.5.9]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.9
[0.5.8]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.8
[0.5.6]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.6
[0.5.5]: https://github.com/bouine-cache/bouine/compare/v0.5.4...v0.5.5
[0.5.4]: https://github.com/bouine-cache/bouine/compare/v0.5.3...v0.5.4
[0.5.3]: https://github.com/bouine-cache/bouine/releases/tag/v0.5.3

[0.5.2]: https://github.com/bouine-cache/bouine/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/bouine-cache/bouine/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/bouine-cache/bouine/compare/v0.4.3...v0.5.0
[0.4.3]: https://github.com/bouine-cache/bouine/releases/tag/v0.4.3
[0.4.2]: https://github.com/bouine-cache/bouine/releases/tag/v0.4.2
[0.4.1]: https://github.com/bouine-cache/bouine/releases/tag/v0.4.1
[0.4.0]: https://github.com/bouine-cache/bouine/releases/tag/v0.4.0
[0.3.7]: https://github.com/bouine-cache/bouine/releases/tag/v0.3.7
[0.3.6]: https://github.com/bouine-cache/bouine/releases/tag/v0.3.6
[0.3.5]: https://github.com/bouine-cache/bouine/releases/tag/v0.3.5
[0.3.4]: https://github.com/bouine-cache/bouine/releases/tag/v0.3.4
[0.3.3]: https://github.com/bouine-cache/bouine/releases/tag/v0.3.3
[0.3.2]: https://github.com/bouine-cache/bouine/releases/tag/v0.3.2
[0.3.1]: https://github.com/bouine-cache/bouine/releases/tag/v0.3.1
[0.3.0]: https://github.com/bouine-cache/bouine/releases/tag/v0.3.0
[0.2.7]: https://github.com/bouine-cache/bouine/releases/tag/v0.2.7
[0.2.6]: https://github.com/bouine-cache/bouine/releases/tag/v0.2.6
[0.2.5]: https://github.com/bouine-cache/bouine/releases/tag/v0.2.5
[0.2.4]: https://github.com/bouine-cache/bouine/releases/tag/v0.2.4
[0.2.3]: https://github.com/bouine-cache/bouine/releases/tag/v0.2.3
[0.2.2]: https://github.com/bouine-cache/bouine/releases/tag/v0.2.2
[0.2.1]: https://github.com/bouine-cache/bouine/releases/tag/v0.2.1
[0.2.0]: https://github.com/bouine-cache/bouine/releases/tag/v0.2.0
[0.1.25]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.25
[0.1.24]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.24
[0.1.23]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.23
[0.1.22]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.22
[0.1.21]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.21
[0.1.20]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.20
[0.1.19]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.19
[0.1.18]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.18
[0.1.17]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.17
[0.1.16]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.16
[0.1.15]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.15
[0.1.14]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.14
[0.1.13]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.13
[0.1.12]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.12
[0.1.11]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.11
[0.1.10]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.10
[0.1.9]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.9
[0.1.8]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.8
[0.1.7]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.7
[0.1.6]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.6
[0.1.5]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.5
[0.1.4]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.4
[0.1.3]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.3
[0.1.2]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.2
[0.1.1]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.1
[0.1.0]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.0
[0.0.9]: https://github.com/bouine-cache/bouine/releases/tag/v0.0.9
[1.0.0]: https://github.com/bouine-cache/bouine/releases/tag/v1.0.0

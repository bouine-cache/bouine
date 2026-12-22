# bouine — Architecture Reference

`bouine` is a horizontally-scalable, observability-first HTTP reverse-proxy
cache written in Go 1.27. This document is the design reference: goals,
layer model, implementation decisions, and operational characteristics.

---

## 1. Goals & Non-Goals

### 1.1 Goals

- **Protocol coverage** — terminate HTTP/1.1 with TLS (ALPN pinned to
  `http/1.1`; HTTP upgrade is a backlog item, not implemented).
- **RFC 9111 compliance** — score at least on par with Varnish on
  [`http-tests/cache-tests`](https://github.com/http-tests/cache-tests).
- **Embedded storage** — no external KV (Redis, Memcached, etcd…). Hot tier
  in RAM, warm tier on local disk, optional cluster fan-out.
- **Multi-instance clustering** — consistent-hash sharding, peer fetch,
  gossip-based membership; eventual consistency is acceptable.
- **High performance** — zero-allocation hot path on hits, regression-gated
  by a benchmark CI job (≥ Varnish single-node RPS for the canonical workload).
- **Fault tolerance** — active and passive upstream health checks, hedged
  requests, circuit breakers, request collapsing.
- **Operator UX** — Cobra-based CLI, declarative YAML config,
  purge & ban APIs (URL, regex, full).
- **Observability built-in** — OpenTelemetry traces, Prometheus metrics,
  slog structured access logs, pprof.
- **Advanced caching** — prefetching, stale-while-revalidate, stale-if-error,
  request collapsing, Vary canonicalisation.
- **AI-assisted insights (phase 8)** — traffic analysis daemon plus a
  dashboard suggesting cache-strategy improvements.

### 1.2 Non-Goals

- WAF / DDoS scrubbing (delegated to a sidecar or Layer-7 LB).
- Generic L3 load-balancing (we are an L6 HTTP cache).
- WebSockets as cached objects (passed through but never cached).
- Becoming a drop-in VCL interpreter — we expose a richer config DSL.
- End-user authentication / authorization on the data plane — bouine forwards
  `Authorization` / `Cookie` headers and lets the origin enforce.
- Per-route request-rate limiting on the data plane — only connection and
  slow-body backpressure ship in v1.0.
- Encryption at rest of the warm tier — delegated to the cloud volume
  (EBS/PD/Azure Disk).
- Built-in ACME / cert issuance — bouine reloads certs from disk; ACME is
  delegated to cert-manager or a sidecar.
- Multi-tenant isolation beyond virtual host — operators with strong tenancy
  needs run one bouine deployment per tenant.

---

## 2. High-Level Architecture

Layered design, each layer testable in isolation. Lower numbers are closer
to the wire.

```
┌──────────────────────────────────────────────────────────────────────┐
│ L8  AI Insights & Dashboard         (phase 8)                        │
├──────────────────────────────────────────────────────────────────────┤
│ L7  Observability         (metrics · traces · logs · pprof)          │
├──────────────────────────────────────────────────────────────────────┤
│ L6  Control Plane          admin API · purge · config · dashboard    │
├──────────────────────────────────────────────────────────────────────┤
│ L5  Cluster                gossip · hashring · peer fetch · digests  │
├──────────────────────────────────────────────────────────────────────┤
│ L4  Origin / Upstream      pool · health · hedge · circuit breaker   │
├──────────────────────────────────────────────────────────────────────┤
│ L3  Cache Engine           RFC 9111 · Vary · revalidation · SWR      │
├──────────────────────────────────────────────────────────────────────┤
│ L2  Storage                hot (RAM) · warm (mmap) · eviction · WAL  │
├──────────────────────────────────────────────────────────────────────┤
│ L1  Server                 HTTP/1.1 · TLS · route (fasthttp)          │
└──────────────────────────────────────────────────────────────────────┘
```

### 2.1 HTTP stack

The daemon runs on a **single** HTTP implementation (ADR-0034):
`github.com/valyala/fasthttp` for both the data plane (proxy/cache)
and the control plane (admin API, metrics, pprof). HTTP/1.1 only —
HTTP/2 and HTTP/3 are not supported. The control plane uses
`fasthttp.Server` with `fasthttpadaptor` for `net/http/pprof` and
`promhttp.Handler()` on its own port.

ADR-0006 originally dropped Fiber (which wrapped `fasthttp`) and
unified on `net/http`. ADR-0034 reverses that decision: the miss-path
allocation cost of `net/http` (37 allocs/op, 740K allocs/s at 100K
RPS) drove GC frequency to every 3-5 seconds and dominated hit-path
p99. fasthttp's pooled `RequestCtx`, byte-slice headers, and zero-copy
body transfer reduce miss-path allocations by 60-73%. See issue #521
for the full migration plan and performance analysis.

### 2.2 Module layout

```
/cmd/bouine                  CLI: entrypoint and command packages; Root assembles
                             the command tree in the main package
  /cmd/bouine/serve          the daemon: serve command + engine + builders
  /cmd/bouine/status         per-command packages (status, explain, keys,
                             purge, cluster, config, initcmd, remote,
                             version), each exporting New()
/internal/server             L1 — HTTP/1, /2, TLS, route matching
/internal/cache              L3 — RFC 9111 state machine, Vary, conditionals
/internal/storage            L2 — RAM tier, mmap tier, eviction, WAL
/internal/storage/evictor   Shared eviction Entry/List abstraction
/internal/storage/sieve     SIEVE eviction policy
/internal/storage/cachaner  cachaner eviction policy (SIEVE + freq counter)
/internal/origin             L4 — upstream pool, health, hedge, breaker
/internal/staticfile        L4 — local file serving (alternative to upstream pool)
/internal/cluster            L5 — memberlist gossip, consistent hash, peer fetch
/internal/admin              L6 — admin API (fasthttp): purge, ban, refresh, config
/internal/dashboard          L6 — embedded operator dashboard (templ + htmx)
/internal/observability      L7 — OTEL, Prom, slog, pprof
/internal/cdn              CDN invalidation propagation: the pipeline every CDN shares
                             (batching, circuit breaker, retry queue, shutdown drain) and the
                             fan-out to the configured CDNs (ADR-0087)
/internal/cdn/cloudflare    Cloudflare purge API: mapping and client
/internal/cdn/fastly        Fastly purge API: mapping and client (ADR-0087)
/internal/config             config loader, schema, validation
/internal/runtime            supervised goroutines, graceful shutdown
/internal/cli                CLI support, not a daemon layer (ADR-0085): flags, admin
                             client, remotes, fan-out, exit codes, rendering, config diff
/web/dashboard               embedded dashboard assets (embed.FS)
/pkg/client                  public Go SDK (purge/ban/refresh/stats client)
/pkg/api                     shared types between SDK, admin server, dashboard
/test/integration            in-process 3-node cluster scenarios + chaos
/test/cachetests             http-tests/cache-tests harness
/bench                       benchmark suite + nightly comparison
```

> L8 (AI insights, `/internal/ai`) is a **design target, not yet
> implemented** — see the backlog below. The same applies to
> prefetching and the VCL shim listed under Goals above.

### 2.3 Cross-cutting principles

- **Zero-alloc hot path** — pooled buffers, `sync.Pool` for headers, no
  `fmt.Sprintf` on lookups.
- **Context everywhere** — every request carries an OTEL span context.
- **Interface boundaries** — `cache.Store`, `origin.Fetcher`, `cluster.Peer`
  are interfaces so each layer can be unit-tested with fakes.
- **No global state** — the daemon is a single `Engine` struct instantiated by
  the Cobra command.

### 2.4 Security model

The full threat model lives in
[`docs/security/threat-model.md`](security/threat-model.md).
Headline trust-boundary guarantees:

- **TB1 — Internet ↔ data plane**: TLS terminates here. Strict RFC 9112 parser
  blocks request smuggling (T05). Header / URL / body caps always enforced
  (T37). HTTP/2 reset-flood mitigations on by default (T10).
- **TB3 — bouine ↔ origin**: `https://` targets use Go's default TLS
  verification. Per-pool mTLS, custom CA bundles, SPKI pinning, and
  server-name override are backlog features (see §6.1) — not yet
  configurable.
- **TB4 — bouine ↔ peer bouine**: cluster mTLS is mandatory, on its own CA,
  with versioned wire protocol.
- **TB5 — operator ↔ admin API**: bearer token (constant-time compare) or
  mTLS; admin port never bound externally in default manifests. Every write
  action is audit-logged.
- **TB6 — process ↔ disk**: warm-tier segments are `0600`; encryption-at-rest
  delegated to the cloud volume.

---

## 3. Cache Engine (L3) — RFC 9111

The engine is a deterministic state machine. Its only inputs are an
`http.Request`, the matching `*StoredObject` (if any), and "now"; its outputs
are an action (`HIT`, `MISS`, `REVALIDATE`, `STALE_HIT`, `BYPASS`) and a
`Disposition`.

### 3.1 RFC surface

- Request methods: `GET`, `HEAD`, `POST` (only when explicit), `PURGE`.
- Cacheability rules: `Cache-Control` (request & response), `Pragma`,
  `Authorization`, `Set-Cookie`, `Expires`, heuristic freshness.
- Response directives: `no-store`, `no-cache`, `private`, `public`,
  `max-age`, `s-maxage`, `must-revalidate`, `proxy-revalidate`, `immutable`,
  `stale-while-revalidate`, `stale-if-error`.
- Request directives: `no-cache`, `no-store`, `max-age`, `min-fresh`,
  `max-stale`, `only-if-cached`.
- `Vary` — canonical normalization, secondary cache key, `Vary: *` opt-out.
- Conditional revalidation: `ETag` (strong & weak), `Last-Modified`,
  `If-None-Match`, `If-Modified-Since`, `If-Match`, `If-Unmodified-Since`,
  `If-Range`.
- Range responses (206), partial cache (cache full body, serve range from
  stored bytes when possible).
- `Age` calculation including `Date` skew and forward proxies.
- Trailer headers, `Transfer-Encoding: chunked` for HTTP/1.1.
- Method invalidation (`POST`/`PUT`/`DELETE` evict matching URLs).
- Downstream freshness sync (`downstream_freshness: sync`, ADR-0063):
  a synthesized `CDN-Cache-Control` (RFC 9213) on client-facing serves —
  fresh carries the wall remaining, sanctioned stale mirrors the
  SWR/SIE window, fills carry `min(origin effective max-age, bouine
  final TTL)` — so a downstream CDN's clock cannot outlive bouine's.
  `Cache-Control` itself is never mutated (ADR-0011); the default
  `passthrough` forwards byte-for-byte.

### 3.5 Response streaming

Origin responses on the miss and bypass paths are streamed to the
client via `fasthttp.SetBodyStreamWriter` rather than fully buffered
(ADR-0038). Cache hits remain fully buffered (the stored object is
already in memory). Cacheable miss responses use `io.TeeReader` to
simultaneously stream to the client and buffer for storage; if the body
exceeds `maxResponseBytes`, buffering stops but the client continues
receiving the full response. Concurrent identical misses use an
`inflightStream` with a `done` channel for singleflight deduplication —
the leader streams, followers serve the buffered result. "Identical"
means identical cache key *and* anonymous (ADR-0052): a request
carrying `Authorization` never shares an in-flight response with any
other request — the in-flight counterpart of the RFC 9111 §3.5 storage
gate, which likewise refuses to share authorized responses unless the
origin explicitly opts in. The gate also denies every unsafe method
(POST/PUT/DELETE, anything outside GET/HEAD/OPTIONS): unsafe methods
normally dispatch to the invalidating proxy before the miss pipeline,
but the flight gate keeps that invariant local — a mutation is never
parked on another caller's flight whatever the dispatcher does.

A **cold flight** is keyed on the response's declared variation
dimensions (ADR-0057): warm flights keep the lookup key; a cold flight
on an `include_headers` route extends the primary key with the declared
headers; a cold flight on an include-free route is refused. The stored
declaration is *checked* at revalidation — a field-set change purges
the stale resolver and its variants (ADR-0058).

### 3.2 Cache key construction

The canonical cache key is deterministic and stable across nodes. The primary
key is built from (in order): scheme → host (lowercased, IDN → punycode,
default port stripped) → path (percent-decoded, re-encoded canonically) →
query (parameters sorted lexicographically) → method (GET and HEAD share
key space).

A route may drop the host segment (`cache.key.include_host: false`): the key
then resolves the same URL+query to one entry regardless of the request
Host, emitting the empty segment (`scheme||path|...`). Requests are still
forwarded with their original Host — only key computation changes. This is
an operator-verified claim about the origin (it must be host-blind: no
redirects, no absolute links, no host-keyed behaviour); collapsing two hosts
the origin serves differently is a wrong-body bug, not a miss. Stored
`X-Bouine-Host` metadata keeps the filling request's host, so host-regex ban
predicates match only the fragment that filled each entry — prefer path or
surrogate-key bans on such routes. The flag must be identical on every
cluster node serving the route, and validation rejects combining it with
`match.host`.

The secondary key (Vary) is derived from headers listed in the response's
`Vary`. Headers participate in the cache key **only** via `Vary` or an
explicit per-route allow-list — never implicitly. This is the primary
defense against cache-poisoning via unkeyed input (threat T06, T07).

`Accept-Encoding` and `Accept-Language` are additionally reduced to
their negotiation outcome before keying (ADR-0061): AE to the coding
bouine negotiates (see §3.3), AL to the highest-weight language tag —
subtag preserved, ties resolved lexicographically so the winner is
order-independent, unbucketable chains (absent, `*`, malformed, all
q=0) falling back to the sorted-string key. Origin-bound requests
carry the bucket token / winner tag, so a stored variant always
matches what its key claims; an origin that cannot honor the
selection falls back consistently for the whole bucket.

### 3.3 Compression policy

Store responses in the encoding the origin produced. `Accept-Encoding`
participates in the variant key as a **negotiation bucket**, not as the
raw header value: the highest-weight coding among `br | zstd | gzip`
wins (ties prefer br — the sharing-maximizing order, so the zstd-bearing
and zstd-less browser spellings share one variant; `q=0` excludes), and
an absent or no-acceptable-coding request buckets to `identity`. All
clients that accept the same best coding share one stored variant —
`gzip, deflate, br` and `br, gzip, deflate, zstd` are the `br` bucket.

Bucketing has a pairing rule without which it would serve wrong bytes:
origin-bound requests carry the canonical bucket token
(`Accept-Encoding: br`), never the client's raw dialect. The stored
variant then always matches the bucket its key claims, and an origin
that cannot produce the coding falls back to identity for the whole
bucket. Identity-bucket requests have the header removed rather than
set to `identity` (some origins read a bare identity token as "client
refuses compression"). The rewrite applies on every fill, revalidate,
and refill path; the hit path never touches it. See ADR-0061.

- `passthrough` (default) — store as-is, one variant per encoding-bucket.
- `verbatim_encoding: true` (`cache.key`) — restore the pre-bucketing
  key (lowercased+sorted raw value) and verbatim origin forwarding, for
  origins that genuinely vary bodies by the full AE string. Like
  `include_headers`, the setting must be identical across cluster nodes.
- `normalize_identity` — request `identity` from origin, recompress on
  egress (backlog; would break the zero-alloc egress path).
  Forbidden on routes serving secrets (mitigates BREACH-class oracles, T25).
- `cache.compression` (opt-in, default off, ADR-0075) — **fill-path edge
  compression**: on a cacheable fill whose origin response is
  identity-encoded and eligible (allow-listed Content-Type, no
  client-state headers, no request `Authorization`, not SSE, size within
  `[min_size, max_size]`, max_size hard-capped at 1 MiB), the body is
  compressed to the negotiated bucket coding and stored as that bucket's
  variant. Bodies up to 1 MiB stream through a pooled encoder in 32 KiB
  chunks with a sync-flush every 128 KiB, so only the compressed copy is
  buffered for storage. The stored encoding always equals the variant
  key's bucket, so no key or wire change is needed and hits are served
  verbatim — the hit path is untouched (one nil check on routes without
  the block). Bodies over `max_size`, under `min_size`, or that expand
  under compression are proxied/stored as identity. Like
  `verbatim_encoding`, the block must be identical across cluster nodes.
  Cacheable fills on a compression-enabled route are stamped
  `Vary: Accept-Encoding` before the variant key is computed (even when the
  origin sends no Vary), so each AE bucket resolves to its own variant and
  identity-bucket clients never receive encoded bytes; the combination with
  `verbatim_encoding: true` is rejected by validation.

### 3.4 Cookie & authorization policy

- **Request `Cookie`** — does NOT participate in the cache key by default.
  Per-route `cache.bypass_on_cookie: true` (ADR-0054) routes cookied
  requests entirely around the cache. Two finer-grained per-route
  keying opt-ins (issues #768, #870 / ADR-0072) and one bypass opt-in:
  - `cache.key.cookie_values: [name1, name2]` — each listed cookie's
    trimmed VALUE joins the Vary variant key through a second synthetic
    field (`x-bouine-cookie-values`), reduced canonically (RFC 6265
    §5.2 trimming, last-occurrence-wins duplicates per §5.4, absent ⇒
    empty value). The Cloudflare cache-rule `cookie.include`
    equivalent; capped at 4 names because values (unlike presence
    bits) are unbounded — `max_variants` still refuses over-cap
    stores, never a wrong variant. Values are PII: they exist only
    inside the transient variant-key hash input (ADR-0072).
  - `cache.key.cookie_presence: [name1, name2]` — each listed cookie
    name contributes one presence bit (present/absent, never its value)
    to the Vary variant key. Presence rides a synthetic Vary field
    unioned into the stored VaryValue, so store/lookup pairing, peer
    gates, and 304 revalidation hash the same bits everywhere. N names
    multiply the variant space by up to 2^N (bounded by `max_variants`).
    The Cloudflare `cookie.check_presence` equivalent.
  - `cache.bypass_on_cookie_names: [name1, name2]` — a request
    carrying any listed cookie bypasses the cache entirely (same
    contract as `bypass_on_cookie`, scoped to the names; ubiquitous
    analytics/consent cookies alone do not trigger it).
  Both keying lists ride the same machinery (union into the stored
  VaryValue, cluster-identical policy or the peer gates fail safe with
  a miss), compose with each other, and are rejected combined with the
  bypass knobs or with `include_headers: [cookie]`. A
  `route_defaults.cache.key.cookie_values` default merges per the
  list-knob precedent (unset inherits wholesale, own list replaces,
  `[]` opts out).
  In-flight sharing is refused for every cookied request
  unconditionally (ADR-0054): no request ever receives another user's
  in-flight body, on any route — value keying does not relax it.
- **Response `Set-Cookie`** — a response carrying `Set-Cookie` is NOT stored
  by default. Per-route opt-in requires explicit operator acknowledgement.
- **`Authorization` request header** — per RFC 9111 §3.5, responses to
  authorized requests are NOT stored unless the response carries
  `must-revalidate`, `public`, or `s-maxage`. No operator override.
- **Request `User-Agent`** — does NOT participate in the cache key, ever.
  Per-route opt-in `cache.bypass_on_user_agent: [patterns]` (ADR-0055,
  issue #771) routes matching requests entirely around the cache — no
  lookup, no storage, no in-flight sharing, `X-Cache: BYPASS` — so a
  layered deployment (client → edge → bouine) can mirror the edge's
  verified-crawler bypass rules on its inner cache layer. Patterns are
  `*`-globs matched case-insensitively against the full UA string; the
  list can be declared once under
  `route_defaults.cache.bypass_on_user_agent` (inherit wholesale,
  replace per route, opt out with `[]`); default off, so RFC 9111
  semantics and the cache-tests score are unchanged.

---

## 4. Storage (L2) — Embedded, Multi-Tier

### 4.1 Tiers

- **L0 / Hot** — in-memory `map[uint64]*Entry` keyed by 64-bit xxhash;
  sharded `N=runtime.NumCPU()` ways to avoid contention.
- **L1 / Warm** — append-only segmented mmap files (64 MiB segments), garbage
  collected by tombstone compaction.
- **Spillover** — small objects pinned in L0, large/cold objects demoted to L1.

### 4.2 Eviction

The hot tier supports pluggable eviction policies via the
`internal/storage/evictor` package. The policy is selected by
`storage.hot_eviction_algorithm` in config:

- **`sieve`** (default): SIEVE, a near-LRU-K algorithm with O(1)
  amortized per op and a 1-bit visited field. A hand pointer sweeps
  the list; visited entries get a second chance (visited cleared),
  unvisited entries are evicted.
- **`cachaner`**: SIEVE with a 3-bit saturating frequency counter
  packed into the `evictor.Entry`'s `ioBits` field. Hot objects get up
  to 7 second chances (vs SIEVE's 1) before eviction, reducing origin
  bandwidth and RSS at a small p50 latency cost. See ADR-0031.

Both tiers support both policies. `storage.eviction_algorithm` sets
the default for both tiers; `storage.hot_eviction_algorithm` and
`storage.warm_eviction_algorithm` override it per-tier. When non-empty,
the per-tier field takes precedence.

Both policies share the same `evictor.Entry` struct (40B on 64-bit).
The `ioBits` field fills the 4B padding slot after `atomic.Bool`, so
SIEVE users see zero memory overhead. The hit-path fast path reads
`Entry.Visited()` directly — no interface dispatch, zero allocations.

Ban check uses a lock-free atomic counter fast path — the global mutex
is only taken when the ban list is non-empty. Eviction runs off the
request critical path via a background sweeper with a bounded inline
cap per `Put`. The sweep is capped at `maxSweepProbes = 128` (see
ADR-0026) regardless of policy.

### 4.3 Durability

WAL for the index only (not bodies). Warm restart in seconds; mmap segments
validated on open. Optional `--no-persist` for ephemeral pods.

### 4.4 Public Store interface

```go
type Store interface {
    Get(ctx context.Context, key Key) (*Object, error)
    Put(ctx context.Context, key Key, obj *Object) error
    Delete(ctx context.Context, key Key) error
    Ban(ctx context.Context, predicate BanExpr) (int, error)
    Stats() Stats
}
```

---

## 5. Clustering (L5)

### 5.1 Membership

`hashicorp/memberlist` for gossip; nodes publish a hash ring digest. K8s:
headless `Service` + `StatefulSet`, bootstrap via DNS SRV lookups.

### 5.2 Sharding

Consistent hash with bounded loads (Google's "Consistent Hashing with Bounded
Loads"). 256 virtual nodes per real node; weight is configurable.

### 5.3 Peer fetch protocol

Internal HTTP/1.1 over mTLS (port `:8443` by default, ADR-0035). On miss: owner first,
two-hop fallback, then origin. Cuckoo-filter-based digests gossiped every 5s
to short-circuit fetches for keys known absent from peers. `Bouine-Hop` header
bounds traversal depth (default 2). HTTP/1.1 pipelining is enabled for peer
fetch via `fasthttp.PipelineClient` — 16 connections per peer with pipeline
depth 16 (256 concurrent fetches) — replacing the previous `fasthttp.Client`
with 256 connections per host. This reduces per-peer connection memory by
~97% (12.8 MiB → 400 KiB). Each peer address gets its own `PipelineClient`
cached in a `sync.Map` (ADR-0039).

### 5.4 Consistency

Writes are local-first; eventual replication is fire-and-forget to N-1
replicas with hinted handoff in a bounded queue. Purges are broadcast via
gossip. A
purge is monotonic — once a TTL marker is set, late writes for that key are
rejected until TTL expires.

### 5.5 Wire protocol versioning

Every gossip and peer-fetch frame carries a version header for mixed-version
rolling-deploy compatibility.

- **Framing**: magic `"BOUI"` (4 bytes) + `version` (`uint16`, big-endian) +
  `kind` (`uint16`).
- **Negotiation**: `X-Bouine-Cluster-Version` request header;
  `X-Bouine-Cluster-Accepts: 3-5` response header. Mismatch falls back to
  origin path — no panic.
- **Compatibility window**: every release supports N and N-1. N is dropped in
  the release after the transition (two-step bump).
- **Breaking changes** documented in `CHANGELOG.md`; a
  `bouine_cluster_protocol_mismatch_total` metric fires on mismatch.

---

## 6. Upstream / Origin (L4)

- Connection pool per upstream, keyed by host:port (single TLS profile
  today — Go defaults for `https://` targets, see §6.1).
- **Active health checks** — HTTP probe, expected status codes, EWMA latency,
  jittered interval.
- **Passive health checks** — outlier ejection based on rolling error rate.
- **Hedged requests** — fire a duplicate after p99 latency for idempotent
  methods only (`GET`, `HEAD`, `OPTIONS`, `PROPFIND`).
- **Request collapsing** — single-flight per cache key for anonymous
  safe-method requests only; requests carrying `Authorization` or an
  unsafe method (POST/PUT/DELETE, …) never collapse (ADR-0052), and cold
  flights are keyed on the declared variation dimensions — extended with
  `include_headers` on declared routes, refused on undeclared ones
  (ADR-0057).
- **Circuit breaker** — half-open probes, exponential backoff.

### 6.1 Upstream TLS

Targets using the `https://` scheme are fetched over TLS with Go's
default verification (system roots, hostname check, TLS 1.2+). There
are no per-pool TLS knobs yet: mTLS, custom CA bundles, SNI overrides,
SPKI pinning, and `insecure_skip_verify` are **backlog features, not
config** — none of them parse under the strict decoder. The pool
config surface is `name`, `targets`, `health`, and `connect`
(`internal/config/config.go UpstreamPool`).

---

## 7. Listeners (L1) & Pipeline

L1 owns sockets, TLS, and ALPN. L1 pipeline stages (configurable, ordered):

1. URL & host normalization (lowercasing, percent-decoding).
2. ACL / IP allow-list / geo block.
3. Cache key construction (with `Vary` injection from previous lookups).
4. Request collapsing latch acquisition.
5. Hand-off to L3.

Per-route client-identity forwarding (`request.forwarded`, issue #769)
happens at L3, at origin-bound request construction only — miss,
invalidating proxy, bypass, revalidate, streaming/SSE, and the
background fetchers (background revalidate / refresh-before-expiry /
shed refill). `X-Forwarded-For` appends the immediate peer's address
(never rewritten, chain capped at `max_append` entries and the 8 KiB
per-header budget), `X-Forwarded-Proto` / `X-Forwarded-Host` are set
from what bouine received, and `Via: 1.1 bouine` is appended
(RFC 9110 §7.6.3). The hit path never injects, and the injected
headers never join the cache key or the stored request headers (T06).
Background fetches do not append `X-Forwarded-For` — there is no live
peer to attribute. Cluster peer-fetch is unaffected: peers answer from
their local store and never fetch origin on a requester's behalf, so
the requesting node's own origin fetch always carries the client
context.

The block's configuration is written compactly (`forwarded: standard`
or a token list like `forwarded: [client_ip, proto]`; the full mapping
form remains for tuning `max_append` and subsets), and a top-level
`route_defaults.request.forwarded` declares it once for every route:
routes inherit wholesale, override with a preset/token list, OR flags
in via the mapping form, or opt out with `none`. `route_defaults`
accepts `request.forwarded`, `cache.bypass_on_user_agent` (pool
routes only), and `cache.downstream_freshness` (every route kind;
ADR-0063) today; static routes ignore an inherited forwarded default
(no origin-bound request exists), and all validation
runs on the resolved value (config contract:
`config.RouteDefaults`, `mergeRouteDefaults`).

---

## 8. Control Plane (L6)

`fasthttp.Server` on a dedicated admin port. Handler code uses
`net/http` semantics via `fasthttpadaptor` (pprof, Prom metrics).

| Endpoint | Description |
|----------|-------------|
| `POST /v1/purge` | Exact URL purge |
| `POST /v1/ban` | Predicate ban (regex on host/path/header) |
| `POST /v1/refresh` | Soft purge by URL or surrogate key: mark stale, revalidate on next request |
| `GET /v1/config` | Current effective config |
| `GET /v1/cluster/peers` | Gossip view |
| `GET /v1/stats` | JSON snapshot of counters |
| `GET /healthz` `/readyz` | K8s probes |
| `GET /metrics` | Prometheus |
| `GET /debug/pprof/*` | pprof (opt-in via `admin.pprof_enabled`, auth-exempt) |
| `GET /dashboard/*` | Embedded operator dashboard |

All write endpoints require a bearer token or mTLS.

**Purge / Ban / Refresh semantics:**
- **Purge** — synchronous local removal + async broadcast.
- **Ban** — predicate persisted in-memory; objects matched lazily on lookup.
  Compacted when the oldest still-live object is younger than the predicate.
- **Refresh** — sets `Age = max-age - 1` so the next request triggers a
  conditional revalidation. Accepts `{"url": ...}` or
  `{"surrogate_key": ...}` (exactly one); the surrogate form resolves the
  tag via a side-effect-free store scan (`Store.KeysBySurrogate`), soft
  purges every matching key locally, and fans out one
  `RefreshSurrogateEvent` (new gossip msgType + `/v1/peer/refresh/surrogate`)
  so each peer refreshes only what it holds.

---

## 9. Configuration

YAML by default, with envvar interpolation. Applied by rolling the pod
(no live reload).
Validated by a JSON-schema generated from struct tags (`bouine config schema`).

```yaml
listen:
  http:    ":80"
  https:   ":443"
  admin:   ":9000"
  cluster: ":8443"

tls:
  certs:
    - cert_file: /etc/bouine/tls/api.crt
      key_file:  /etc/bouine/tls/api.key
      sni:       ["api.example.com", "*.api.example.com"]
  min_version: "1.2"

storage:
  hot_max_bytes:  2Go
  warm_dir:       /var/lib/bouine
  warm_max_bytes: 20Go

cluster:
  join:      ["bouine-headless.default.svc.cluster.local"]
  hop_limit: 2

upstream_pools:
  - name: app
    targets: [app.default.svc:8080]
    health:
      active:
        path:                /healthz
        interval:            5s
        timeout:             1s
        unhealthy_threshold: 3
      passive:
        consecutive_5xx: 5

routes:
  - match: { host: "api.example.com" }
    name:  api
    pool:  app
    cache:
      ttl_default:           60s
      stale_while_revalidate: 30s
      stale_if_error:        5m
      key:
        include_headers: [Accept-Language]
  - match: { host: "*.staging.example.com" }   # leading-* wildcard: whole subdomain tree
    name:  staging
    pool:  app
    cache:
      enabled: false                          # bypass for the entire tree
  - match:
      host: "www.example.com"
      path: "^/[a-z]{2}-[a-z]{2}/l/campaign-.*$"   # RE2, anchored; mutually exclusive with path_prefix
    name:  campaign-pages
    pool:  app
    cache:
      ttl_override: 60s
```

`ttl_override` pins bouine's storage lifetime for success/redirect
responses (status < 400) only; error responses keep the negative-caching
TTL ladder (origin explicit freshness > `negative_ttl` > heuristic >
`ttl_default`), so an override never pins errors fresh beyond what the
origin or the negative policy sanctioned (ADR-0059).

`stale_while_revalidate` is a *floor*, not a bound: it applies only when
the origin sends no `stale-while-revalidate` directive, so an origin
tuned for a downstream CDN (e.g. `swr=90000`) always wins over it. To
bound bouine's own stale window regardless of the origin, set
`swr_override` — the SWR sibling of `ttl_override` (ADR-0072). It
replaces the window stamped onto stored objects for content responses
(status < 400), is re-applied on 304 revalidation, and is not jittered
(it is an operator bound). `downstream_freshness: sync` advertises the
bounded window downstream automatically.

`cache.enabled: false` (ADR-0074) makes a route a pure reverse proxy: every
safe-method request takes the BYPASS path decided once at boot — no store
lookup, no store write, no peer RPC, no in-flight sharing — with
`X-Cache: BYPASS` and the route's policies still applied. Honored by pool
and static routes alike; validation rejects storage-side cache knobs as
dead config on a disabled route.

Route matching (`RouteMatch`) is first-match-wins in **declaration
order** — the same precedence rule the traffic-class classifier uses.
`match.host` is an exact host or a single leading `*.` wildcard
(suffix match anchored on the label boundary; `*.example.com` matches
`foo.example.com` and `a.b.example.com`, never `example.com` itself).
`match.path` is an anchored RE2 pattern; `match.path_prefix` stays the
raw prefix form and the two are mutually exclusive. Order exact-host
routes before wildcard-host routes and specific paths before
catch-alls: a later route fully covered by an earlier one is dead
config, reported (not rejected) at boot like shadowed traffic classes.
Regexes are compiled once at startup, so route resolution never pays
compile cost per request.

---

## 10. Observability (L7)

- **Metrics** — Prometheus, RED + USE: requests, hits, misses, stale hits,
  revalidations, evictions, upstream latency p50/p95/p99, queue depth,
  goroutine count, mmap segment usage.
- **Traces** — OpenTelemetry, one span per layer (`listener`, `pipeline`,
  `cache.lookup`, `origin.fetch`, `cluster.peerfetch`).
- **Logs** — `slog` JSON, sampled access log with cache result + key hash;
  structured error log unsampled.
- **Profiling** — `pprof` mounted on admin port, auth-exempt, opt-in via
  `admin.pprof_enabled` config flag (default false). The admin port is network-isolated
  via K8s NetworkPolicy in production.
- **Self-test** — `/debug/cachecheck?url=...` shows the decision tree the
  engine would take for a given request.

---

## 11. CLI

```
bouine serve [--config /etc/bouine/config.yaml]
bouine status [--node] [--watch]  # cluster aggregate by default (#971)
bouine purge <url>
bouine ban <predicate>            # e.g. host=example.com path~^/foo
bouine refresh <url>
bouine cluster peers
bouine explain <url>              # structured cache-decision tree (#814); cluster-targeted by default, [--node] for one pod (#971)
bouine config get [key]           # live hot-config knobs, with source
bouine config set <key> <value>   # [--dry-run] runtime change
bouine config diff [<a.yaml> <b.yaml>]
bouine config reload [--file <path>]   # experimental (config_reload)
bouine config validate <file>
bouine config schema
bouine keys find <url>            # [--peer] key + local state, no storage scan
bouine keys top [--limit N]        # [--class miss|stale|revalidated|bypass]; cluster merge by default, [--node] for one pod (#971)
bouine keys recent [--limit N]     # latest-active URL prefixes; same default (#971)
bouine remote                     # list named remotes (issue #953)
bouine remote use <name>          # set current-remote
bouine remote delete <name>
bouine init                       # onboard the remotes file (issue #967): interactive discovery from kubeconfig contexts, or flags/env for agents; atomic writes, verification before write
bouine version
```

Global flags beyond `--server`/`--token`/`--format` (issue #953, ADR-0076):
`--remotes-file`, `--remote NAME`, `-l/--selector k=v,...`, `--dry-run`.
Invalidations (`purge`/`ban`/`refresh`) fan out over matching remotes,
sequentially in file order, printing one `name<TAB>result` line per remote
(bare JSON array with `--format json`) and exiting 1 if any remote failed.
The commands that work on one server (`status`, `config`, `keys`, `explain`,
`cluster peers`) use the remote named with `--remote`, or the single remote a
`--selector` matches; a selector that matches several is an error that lists
them.
A remote's `server` may be `kube://<namespace>/<admin-svc>:<port>` (optionally
pinned to a kubeconfig context via `context: <name>` on the entry), reached
through the Kubernetes API-server `services/proxy` subresource (ADR-0077);
the admin server strips one leading `/proxy` path segment so proxied
requests route identically to direct ones.

`bouine status` fetches `GET /v1/status`: node, cache (hit ratio,
tier fill), origins (per-target health with last-change), cluster
(peers + peer-fetch telemetry; the default cluster view adds per-peer
request counters via one peer-metrics fan-out, `--node` skips it),
and the evaluated insight rules. On a terminal, `--watch` renders a
fullscreen alternate-screen TUI (ADR-0065, charmbracelet/bubbletea)
with live keys; piped output and `--format json` never take the TUI
path.

`bouine config get/set/diff` is the hot-config knob surface behind
`GET|POST /v1/config/hot` (#815): a small registry of genuinely
hot-appliable fields that can change on a running daemon without a
restart. Global knobs (`cluster.ban_ttl`, `url_ring_sample_rate`) sit
beside per-pool scoped keys — `pool:<name>.health.passive.
consecutive_5xx` and `pool:<name>.health.passive.eject_for` — grown
additively. Per-route keys are cold-only and rejected with the
explanation. Applied sets fan out to every live peer over the
strong-mode HTTP fan-out (`POST /v1/peer/config/hot`; the peer route
applies locally and never re-broadcasts, so it cannot loop) and
report the acknowledged count; eventual-mode clusters do not fan out.
`bouine config reload` (behind `experimental.config_reload`, default
off, issue #817) applies a whole config file the same way: re-parse
and validate (failure changes nothing), apply the hot subset, report
applied / unchanged / `needs_restart` loudly. Rollback is
operational — reload the previous file. The route table and pool
target swap are phase 2 and land under the same flag, with cluster
fan-out: one atomic snapshot swap (routes + pool registry behind a
single `atomic.Pointer`; one atomic load per request on the hit path),
synchronous per-peer acks over `POST /v1/peer/config/reload` keyed on
a generation counter plus the SHA-256 of the resolved config, a
key-form gate that refuses cache-key changes unless every live peer
acks (`applied_all` vs `applied_local_only`), rejoin catch-up via
`NotifyJoin`, and a `config_gen` status field with a generation-skew
alert (ADR-0084). `get` shows each knob's live value and source (`file`,
`default`, or `runtime`); `set` applies a validated point mutation
and prints the not-persisted warning — runtime overrides are
deliberately ephemeral (pods are cattle), so `diff` shows what is
lost at the next restart, and `--dry-run` validates without
applying. `diff <a.yaml> <b.yaml>` previews a deploy by diffing two
effective configs. Unknown and cold-only keys are rejected with
precise errors; every attempt is audited (slog +
`bouine_config_hot_sets_total`) and rate-limited like every admin
write.

`bouine keys` is the cache-key query surface behind
`GET /v1/keys/find` and `GET /v1/keys/top|recent` (#816):
query-oriented verbs, never enumeration. `find` computes the
primary key for a URL exactly the way the data plane does — the
matched route's key policy via the same first-match-wins router,
falling back to the default host-ful policy — then reports the
object's local state through a side-effect-free storage probe
(`Store.Probe`): tier, size, TTL, hit counters, variant fan-out
(`Handler.VariantCount`), protection flags, and lazy-ban status,
with no hit accounting, no SIEVE visit, and no warm promotion. A URL
alone cannot select a Vary variant (that needs request headers), so
find reports the resolver's state plus the tracked variant count.
`--peer` in cluster mode asks the ring owner over a point-to-point
peer channel (`GET /v1/peer/keys/find`, token-exempt like every peer
route); the answer is advisory — a peer failure surfaces as
`owner_error` beside the local state, never masking it. `top` and
`recent` serve the URL ring's sampled non-HIT traffic
(`url_ring_sample_rate`) with a per-cache-result breakdown
(`?class=miss|stale|revalidated|bypass`): a request-traffic view of
what the node is missing on, not a storage inventory — the ring
keeps first-three-segment prefixes, caps at 512, and records no HITs
by design, so `hit` is not a filterable class. The direction is the
contract: URL→key is deterministic because the key policy is config;
key→URL is impossible because the XXH128 key is an irreversible
hash — which is why bouine, like Varnish, has no object listing, and
why v1 ships without the deferred `--scan`.

Behind a load-balanced admin Service (`kube://` remotes route through the
Kubernetes `services/proxy` subresource to the ClusterIP), the answering
pod is arbitrary, so read-only subcommands target the cluster by default
and `--node` opts out to the answering pod only (#971): `explain` (default)
forwards to the ring owner in strong mode over `GET /v1/peer/explain`, a
new token-exempt peer route whose non-200 on older peers (401 when
token-protected) falls back to local with `partial: true` (server-side
`GET /v1/explain?url=...`, `node=1` for the local document; in eventual
mode there is no storage-affine owner, so the default is the local
document, complete and node-attributed, never partial);
`keys top|recent` (default) merge the per-peer URL rings from one
`/v1/peer/metrics` round-trip; `status` (default) aggregates peer stats
the same way and adds a `cache_cluster` section summing the cumulative
store stats. Aggregates always report which peers answered (`peers`) and
mark the section `partial` when any peer was stale or unreachable, and
every read subcommand names the node that produced the answer
(`cluster.node` on explain, `node` on keys, `node` on `/version`).

All admin-plane subcommands honor the global `--server`, `--token`, and
`--format text|json` flags. Values resolve flag > environment
(`BOUINE_SERVER`, `BOUINE_TOKEN`, `BOUINE_FORMAT`) > default; the
environment is preferred for the token so it never lands in shell
history. On Kubernetes, target a named pod via
`kubectl port-forward` (admin binds all interfaces; the ClusterIP
admin Service routes each connection to a random pod — fine for the
cluster-targeted read subcommands and for broadcast operations, use
`--node` when a specific pod's local view is needed) — see README
for the recipe.

---

## 12. Testing Strategy

| Layer | Approach |
|-------|----------|
| Unit | Per package, table-driven, `-race` always on. Coverage gate ≥ 85%; ≥ 95% for `cache` and `storage`. |
| Conformance | [`http-tests/cache-tests`](https://github.com/http-tests/cache-tests) harness in CI; score published as JSON badge; regressions block merge. Current: **95.6% (349/365)**. |
| Integration | In-process 3-node cluster + chaos scenarios (peer kill, origin flap, slow origin, rolling restart, concurrent purge, rejoin). |
| Benchmarks | `bench/` nightly + on every PR via `benchstat`. Gates: ≤ 2% p99 regression, ≤ 5% memory regression, zero hit-path allocation increase. |
| Fuzz | `go test -fuzz` against header parsing, `Vary` canonicalisation, `Cache-Control` tokenizer. |
| Static analysis | `staticcheck`, `govulncheck`, `golangci-lint`, `gosec`. |

---

## 13. Performance Engineering

- xxhash64 for cache keys.
- Pre-sized maps; never grow on hot path.
- `sync.Pool` for header maps and 4 KiB IO buffers.
- Goroutine budget per request: 1 reader + 1 writer max, no per-stage spawn.
- TLS session tickets for reduced handshake latency.
- Body streaming — bodies never fully buffered in memory unless < 64 KiB.
- Background compaction on a separate goroutine pool with rate-limit.
- Hit-path budget: < 5 µs CPU per request at p50, allocs/op = 0, bytes/op = 0
  after warm-up.

---

## 14. Kubernetes

- Warm tier on `emptyDir` or PVC; otherwise stateless w.r.t. external services.
- StatefulSet + headless Service for stable peer DNS.
- Liveness: `/healthz`. Readiness: `/readyz` (store loaded + listeners bound).
- HPA-friendly: scaling out triggers automatic ring rebalance.
- Helm chart: PodDisruptionBudget, anti-affinity, topology spread,
  NetworkPolicy template, ServiceMonitor optional.

### 14.1 Graceful shutdown sequence

On `SIGTERM` (or pod `preStop` hook), in order — each step bounded by a
fraction of `terminationGracePeriodSeconds` (default 30s):

1. **t+0s** — `/readyz` returns 503; service stops sending new connections.
2. **t+0s** — stop accepting new data-plane connections. HTTP/1.1: close
   listener + `Connection: close`.
3. **t+~1s** — gossip `Leaving` membership update; peers stop routing to us.
4. **t+~1s** — drain in-flight requests (bounded by per-request deadline).
5. **t+~Ns** — flush hinted-handoff queue (best-effort).
6. **t+~Ns** — checkpoint warm tier (fsync WAL, close mmap segments cleanly).
7. **t+~Ns** — close admin & cluster listeners.
8. **Process exits.** Timely exit preferred over clean exit on budget overrun.

A `preStop` httpGet hook in the Helm chart calls the `/drain` endpoint,
which marks the pod not-ready and blocks for `admin.drain_duration`
(default 10 s) before `SIGTERM` to let kube-proxy propagate endpoint removal.
The distroless container image has no shell, so an exec-based sleep cannot
be used.

---

## 15. Risks & Mitigations

| Risk | Mitigation |
|------|------------|
| mmap on macOS behaves differently from Linux prod | CI matrix: linux/amd64, linux/arm64, darwin/arm64. |
| RFC 9111 edge cases drift | `cache-tests` in CI; blocks merge on regression. |
| Cluster split-brain on purges | Monotonic purge tokens. |
| Benchmark noise | `benchstat`, pinned self-hosted runner, N ≥ 10 samples. |
| AI features creep into the hot path | Hard boundary: L8 only reads sampled telemetry, never writes to L2/L3. |
| VCL shim becomes a maintenance sink | Hard-cap supported subset; fail loudly on unsupported constructs; deferred to post-v1.0. |
| SDK and HTTP API drift apart | Single source of truth in `pkg/api`; contract tests run both surfaces against the same fixtures. |
| Cache poisoning via unkeyed input | Default policy forbids implicit header keying; Vary cap; T06/T07/T09 wired to CI fuzz corpus. |
| HTTP request smuggling | Strict RFC 9112 parser, ambiguous-framing rejection, fuzz corpus seeded with PortSwigger inputs. |
| TLS cert rotation race causing 5xx | TLS certs are file-backed and rotated by updating the mounted Secret/ConfigMap and rolling the pod; no in-process reload. |
| Mixed-version cluster deadlocks | Wire-protocol versioning with N/N-1 compatibility window. |
| Operator destructive purge with no audit trail | Admin write audit log with token-ID hash, IP, predicate, count, seq. |

---

## 16. Key Design Decisions

These decisions are locked in for v1.0. See also
[`docs/decisions/`](decisions/) for individual ADRs.

1. **Go SDK shipped** — `pkg/client` exposes a typed client for every admin
   endpoint. Cobra subcommands are thin wrappers over the SDK.
2. **No encryption-at-rest in bouine** — warm tier writes plaintext segments.
   Operators back `warm_dir` with an encrypted cloud volume.
3. **HTTP/2 and HTTP/3 dropped** — fasthttp does not support either
   protocol (ADR-0034). HTTP/2 was used for data-plane ALPN and peer fetch;
   both migrated to HTTP/1.1 with pipelining. HTTP/3 was never implemented.
4. **VCL-compatible shim deferred** — `/internal/vcl` reserved; design
   documented in [`docs/migration/varnish.md`](migration/varnish.md).
   Supported surface: `sub vcl_recv/hash/backend_response/deliver/hit/miss/
   pass/purge`, `set req.*`/`bereq.*`/`beresp.*`/`resp.*`, `return(...)`,
   `backend`/`director` → upstream pools, `acl` → L1 ACL stage.
5. **Compression: passthrough by default** — store as origin produced; bucket
   `Accept-Encoding` into `br|zstd|gzip|identity`.
6. **Cookie policy: ignore by default, opt-in per route** — `Cookie` not in
   cache key; `Set-Cookie` responses not stored unless explicitly opted in.
   `Authorization` follows RFC 9111 §3.5 strictly.
7. **TLS cert lifecycle: file-backed** — certs read from mounted files
   at startup; multiple certs via SNI rules; OCSP staples forwarded when
   present. Rotation by updating the mounted Secret/ConfigMap and rolling
   the pod.
8. **Upstream TLS is backlog, not config** — `https://` targets verify
   with Go defaults today; per-pool mTLS, custom CA, SPKI pinning, and
   `insecure_skip_verify` do not exist in the schema (see §6.1).
9. **Cluster wire protocol is versioned** — magic bytes + `uint16` version;
   N/N-1 compatibility window for rolling upgrades.
10. **Graceful shutdown is a fixed sequence** — fail readiness → stop
    accepting → leave cluster → drain → flush HH → checkpoint warm tier →
    close admin/cluster listeners.

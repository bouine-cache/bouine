# 67 — Experimental peer near-cache (ADR-0088)

Operating the `experimental.near_cache` flag: the node-local store of
peer-fetched objects on non-owner nodes.

---

## What it does

In strong cluster mode, a request landing on a node that does not own
its key pays a peer-fetch RPC to the owner on every miss. With the
flag on, a non-owner keeps a small local copy of peer answers for
keys that prove popular (a second peer fetch within the 30 s
admission window) and serves it fresh-only, at local-hit latency,
until the copy's TTL lapses or an invalidation deletes it.

- Served responses carry `X-Cache: HIT`. Nothing in the response says
  that it came from the near cache; the `source="near"` metric label
  does (see Metrics).
- Near entries never serve stale and never trigger revalidation —
  revalidation stays the owner's job.
- Purges, refreshes by URL, refreshes by surrogate key and bans remove
  near copies on every node. A copy of an answer that was already on its
  way from the owner when a purge or a refresh arrived can outlive that
  purge or refresh, until the copy's TTL lapses. A ban still applies to
  such a copy.
- Variant (Vary-bearing) objects are never admitted (v1).

## Configuration

```yaml
experimental:
  near_cache:
    enabled: true
    routes: ["/api", "/ssr"]        # allowlist; empty = nowhere (fail-closed)
    max_bytes: 64MiB   # per node, default 32MiB, validation cap 256MiB
    max_ttl: 10s       # staleness bound, default 10s, validation cap 5m
    max_object_size: 2MiB  # largest body that is copied, default 2MiB
```

`routes` is the allowlist of route names the feature may act on
(explicit `name:` or the derived host:path / path label — the same
names as the `route` metric label). Only listed routes get the near
branch; every other route keeps paying peer RPCs exactly as before.
An empty list is valid and selects **nowhere** — the engine logs a
warning — and a name that matches no route fails config validation, so
a typo cannot silently de-scope a selected route. Keep routes whose
cache key omits request-identity headers out of the allowlist: a near
copy pins one peer answer locally for `max_ttl`.

`max_ttl` is the bound that holds **even if invalidation propagation
fails entirely**: a near copy can never outlive it. The default is
10 s — on a measured production fleet's key distribution a 5–10 s bound keeps
~2/3 of the absorption a 30 s bound buys, at a third of the staleness
exposure. Size it to the staleness the rest of the fleet may accept
from this feature.

`max_bytes` must hold the hot set that this node receives from other
nodes. A store that is too small copies and evicts objects without
end. Measured on three nodes at 12,000 requests per second, with a hot
set of 21 MiB of body bytes:

| Budget | CPU per request | Copies stored per second and node |
|---|---|---|
| Near cache off | 487 us | 0 |
| 16 MiB | 418 us | 522 |
| 32 MiB (the default) | 341 us | 43 |
| 64 MiB | 328 us | 26 |

`max_object_size` bounds the body of a near copy (default 2 MiB). A
larger body is fetched from the owner on every request, so it never
displaces many small copies. The body of a copy is never larger than
half of `max_bytes`. The store spreads its budget over a number of
shards. That number is kept low enough for each shard's budget to
hold the largest copy twice, counting an allowance of 8 KiB for what
the store adds to each entry. The allowance covers an ordinary
response. A response whose headers are so large that the store would
charge more than the largest size plus the allowance for the copy is
not copied at all, because such a copy would push every other entry
out of its shard.

The feature only acts in strong cluster mode: an enabled-but-inert
config (no cluster) logs a warning at startup.

## Metrics

| Metric | Meaning |
|---|---|
| `bouine_near_cache_hits_total` | near serves (fresh entries only) |
| `bouine_near_cache_admissions_total` | objects stored after the guards |
| `bouine_near_cache_invalidations_total` | refresh/ban-driven removals (purges delete silently, like every other surface) |

Near hits also appear in `bouine_requests_total` /
`bouine_response_bytes_total` with `source="near"`.

## Operator actions

- **Sustained non-zero `invalidations` rate**: invalidation traffic
  is fighting near-cache reuse (each refresh/ban deletes the copies it
  touches). Expected during invalidation storms; investigate only if
  it stays elevated at steady state.
- **Suspected stale content from a near copy**: check
  `source="near"` requests in the window, then `max_ttl` — every near
  copy dies by itself at the latest at its TTL bound, so a restart of
  the pod also clears all near state (it is memory-only).
- **Memory pressure**: near bytes are bounded by `max_bytes`; the
  store is SIEVE-evicted, so it self-shrinks under pressure. Check
  RSS against `max_bytes` — it should be a rounding error next to the
  hot tier.
- **Disabling the flag**: remove the `experimental.near_cache` block
  and restart; existing near entries are memory-only and vanish.

## Known limitations (v1)

- Variant (Vary) routes keep paying peer RPCs; near admission
  refuses them by design (ADR-0088).
- Near entries are keyed by the route's policy key: a purge built
  under a different route's key space (URL purge on a
  header-policied route) misses them; they expire at `max_ttl`
  instead. Surrogate-key, host and path bans do reach them (bans
  evaluate on Get against the object's own metadata).
- A route NOT in the `routes` allowlist has no near branch at all —
  including its fast path.

**Cluster (experimental): a bounded near-cache of peer-fetched objects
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

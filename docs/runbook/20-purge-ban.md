# 20 — Purge and ban operations

Cache invalidation via purge (exact URL), ban (predicate), and refresh
(soft-purge / mark-stale).

---

## Concepts

| Method    | Scope            | Effect                                    | Latency     |
|-----------|------------------|-------------------------------------------|-------------|
| **Purge** | Single URL       | Immediate removal from cache.             | Synchronous |
| **Ban**   | Predicate match  | Lazy: entries checked on next lookup.     | Synchronous |
| **Refresh** | Single URL    | Marks stale; revalidates on next request. | Synchronous |

---

## Purge (exact key)

Removes a single cached response by URL.

### CLI

```bash
bouine purge https://example.com/products/123 \
  --server 127.0.0.1:9000 \
  --token "${BOUINE_ADMIN_TOKEN}"
```

### Admin API

```bash
curl -X POST http://127.0.0.1:9000/v1/purge \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${BOUINE_ADMIN_TOKEN}" \
  -d '{"url":"https://example.com/products/123"}'
```

### Response

```json
{"status":"purged"}
```

### How it works

1. The URL is hashed (XXH128, producing a 128-bit `[16]byte` key) to produce the cache key.
2. The key is deleted from the hot tier (in-RAM sharded map).
3. In a clustered setup, the purge is forwarded to the key's owner
   node via the consistent-hash ring.

A key starts with the scheme the request arrived on, so one page has
two keys, one for `http` and one for `https`. A purge removes both,
whatever the scheme of the URL you give: behind a proxy that
terminates TLS, bouine receives `http` for a page clients reach over
`https`, and purging the public URL still finds it. A refresh marks
both stale the same way.

### Caveats

- Purge operates on the **exact URL**: host, path and query matter,
  the scheme does not. Query parameter order matters (keys are sorted
  during normalization, so `?a=1&b=2` and `?b=2&a=1` produce the same
  key).
- `Vary`-based variants: all variants sharing the base key are purged.
- Purge does **not** propagate to warm (disk) tier in the current
  implementation — warm entries expire naturally via TTL.

### Variant keys and `cache.key.include_headers`

A variant key (secondary key) is selected by the request headers named
in the response's `Vary` **plus** the route's `cache.key.include_headers`
allow-list: the two are unioned at object-build time, so an
include-listed header behaves exactly like an origin-declared `Vary`
field (issue #632). A request missing a listed header hashes its
absence as an empty value (one distinct variant).

Operational rules:

- Purging the URL purges **all** variants (Vary- and include-keyed) of
  that URL.
- The include list must be identical on **every** cluster node serving
  the route. A node with a different include list stores and resolves
  variants under different keys — a peer answering a variant fetch
  computes a different VaryKey and the variant gates reject it (miss),
  so the damage is failed hits, not wrong bodies. This is the same
  pre-existing hazard class as `exclude_headers`; rolling the config
  out uniformly (then restarting pods) avoids it.
- Changing (or removing) the include list does not invalidate
  already-stored variants: entries stored under the old union stay
  cached until their TTL expires or the URL is purged.

---

## Ban (predicate-based)

Bans invalidate entries lazily: a ban predicate is stored, and entries
are checked against active bans on each cache lookup. Matched entries
are treated as misses.

### CLI

```bash
bouine ban host_regex=example.com path_regex=^/api/ \
  --server 127.0.0.1:9000 \
  --token "${BOUINE_ADMIN_TOKEN}"
```

Multiple predicates are ANDed: the entry must match **all** predicates.

### Admin API

```bash
curl -X POST http://127.0.0.1:9000/v1/ban \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${BOUINE_ADMIN_TOKEN}" \
  -d '{"host_regex":"example.com","path_regex":"^/api/"}'
```

### Response

```json
{"status":"banned","count":42}
```

`count` is the number of entries invalidated at the time of the ban.
Additional entries matching the predicate will be invalidated lazily on
lookup.

### Available predicates

| Predicate     | Type  | Description                          |
|---------------|-------|--------------------------------------|
| `host_regex`  | regex | Match against the `Host` header.     |
| `path_regex`  | regex | Match against the URL path.          |
| `method`      | exact | HTTP method (GET, HEAD, etc.).        |

> **Note**: Predicate-based bans with surrogate keys are planned for
> phase 5. The current implementation supports host/path/method.

### Operational notes

- Bans accumulate in memory. They are garbage-collected when all cached
  entries older than the ban's timestamp have expired.
- Monitor `bouine_ban_list_size` to track active ban count.
- Excessive bans (>10 k) can impact lookup latency — prefer purge for
  single-URL invalidation.

### Ban TTL (hot config)

The ban lifetime is the `cluster.ban_ttl` hot-config knob
(`GET|POST /v1/config/hot`, `bouine config get/set`). Default 24h
(`0` in config = default). When an over-broad ban is poisoning the
hit ratio, shorten the window live instead of waiting it out:

```bash
bouine config get cluster.ban_ttl          # current value + source
bouine config set cluster.ban_ttl 30m --dry-run   # validate first
bouine config set cluster.ban_ttl 30m      # apply live; not persisted
```

Runtime changes are **ephemeral** — a restart restores the boot
config value (`bouine config diff` shows the drift). Persist the
recovery value in your YAML only if you want to keep it. Every
attempt is audited in the ops log and counted in
`bouine_config_hot_sets_total{result}`; the admin write rate limit
applies.

---

## Refresh (soft-purge)

Marks an entry as stale without removing it. The next request triggers
an origin revalidation (`If-None-Match` / `If-Modified-Since`). If the
origin returns `304 Not Modified`, the existing cached body is reused.

### CLI

```bash
bouine refresh https://example.com/products/123 \
  --server 127.0.0.1:9000 \
  --token "${BOUINE_ADMIN_TOKEN}"
```

### Admin API

```bash
curl -X POST http://127.0.0.1:9000/v1/refresh \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${BOUINE_ADMIN_TOKEN}" \
  -d '{"url":"https://example.com/products/123"}'
```

### Refresh by surrogate key

Soft-purge every cached object carrying a tag (Surrogate-Key / Cache-Tag
/ X-Cache-Tags). The key is an exact opaque token (max 256 bytes, no
whitespace or commas), never a pattern. The response reports how many
local keys were refreshed; in a cluster each peer refreshes its own
copy (one fan-out event per peer, tag resolved locally).

```bash
bouine refresh --surrogate-key product-42 \
  --server 127.0.0.1:9000 \
  --token "${BOUINE_ADMIN_TOKEN}"

curl -X POST http://127.0.0.1:9000/v1/refresh \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${BOUINE_ADMIN_TOKEN}" \
  -d '{"surrogate_key":"product-42"}'
# => {"status":"refreshed","count":3}
```

### When to use refresh vs purge

| Scenario                          | Use        |
|-----------------------------------|------------|
| Content is wrong / security issue | **Purge**  |
| Content updated, old is acceptable temporarily | **Refresh** |
| Bulk invalidation by pattern      | **Ban**    |

Refresh is gentler: if the origin is slow or down, the stale response
is still served (stale-on-error fallback is always active for responses
without `must-revalidate`; explicit `stale-if-error` windows extend it
further). Purge forces a full miss.

> **Note**: When bouine serves a stale response it adds
> `Warning: 110 - "Response is Stale"` to the reply (RFC 7234 §5.5.3).
> Downstream clients and load balancers may log or act on this header.

---

## Several deployments (named remotes and selectors)

Operators running more than one bouine deployment (per region, per tenant,
blue/green, edge in front of a shield) name them once in a user-scoped file
and address them by name or label (issue #953, ADR-0076):

```yaml
# ~/.config/bouine/config.yaml
current-remote: edge
remotes:
  - name: edge
    server: kube://cache/bouine-admin:9000   # via API-server services/proxy
    context: prod-eu                        # optional: pin to this kubeconfig context
    token-env: BOUINE_TOKEN_EDGE
    labels: {tier: edge, region: eu}
  - name: shield
    server: 10.0.0.8:9000                     # direct, or https://
    token-file: ~/.config/bouine/shield.token  # must be 0600
    labels: {tier: shield, region: eu}
```

```bash
bouine remote                       # list
bouine remote use edge              # set current-remote
bouine ban path_regex=^/api -l tier=edge        # fan out, one line per remote
bouine ban path_regex=^/api -l tier=edge --dry-run   # plan only, exit 0
bouine ban path_regex=^/api --remote shield      # single named remote
```

Rules that matter operationally:

- `--selector` matches ANDed `k=v` pairs; zero matches is an error; there is
  no `--all`. Fan-out is sequential in file order and a failed remote does
  not abort the run: every remote prints a line, errors also go to stderr,
  and the exit code is 1 if any remote failed.
- An ambient `--token`/`$BOUINE_TOKEN` is never used for named remotes; each
  remote uses its own `token-env`/`token-file`. Sharing one token value
  across remotes prints a warning.
- A named remote whose `token-env` variable is not set, or whose token file
  cannot be read, stops the command before any remote is contacted. The
  error names the variable or the file.
- `--remote` and `--selector` also choose the server of the commands that
  work on one server: `status`, `config`, `keys`, `explain` and
  `cluster peers`. There `--selector` must match exactly one remote. When it
  matches several, the command refuses and lists them.
- Every command that changes a server (`purge`, `ban`, `refresh`, `config set`
  and `config reload`) refuses a plaintext write to a remote outside the
  loopback interface unless the remote sets `allow-insecure: true` (loopback =
  literal `127.0.0.0/8`, `::1`). A server named with `--server` or
  `BOUINE_SERVER` has no such setting: reach it over `https://` or `kube://`.
- A `kube://` remote may set `context: <name>` to pin the API-server hop to
  that kubeconfig context; without it the kubeconfig's current-context is
  used at request time (i.e. `kubectl config use-context` still steers
  context-less remotes). `context` on a non-`kube://` server is rejected.
- `kube://<ns>/<svc>:<port>` remotes go through the API-server
  `services/proxy` subresource: grant `services/proxy` on the admin Service
  via the chart's `adminProxy.rbac` values, and allow the API-server egress
  CIDRs on the admin port via `networkPolicy.adminApiServerCIDRs` when the
  NetworkPolicy is enabled (on clusters with NATed API-server egress, use
  the node CIDR or disable just the admin-port rule). Daemons older than
  the proxy-strip version are rejected with a clear error after a
  `GET /version` probe.
- `status`, `explain`, `keys`, `config`, `cluster` stay single-remote: they
  report one node's local state and multi-target aggregation is a separate
  design.

---

## Monitoring invalidation

| Metric                                | Description                          |
|---------------------------------------|--------------------------------------|
| `bouine_purge_total`                  | Total purge operations.              |
| `bouine_ban_total`                    | Total ban operations.                |
| `bouine_ban_list_size`                | Current active ban predicates.       |
| `bouine_cache_result_total{result="miss_purged"}` | Requests that hit a purged/banned entry. |
| `bouine_cache_result_total{result="stale"}` | Stale serves (SWR, SIE, or error fallback). |

### Alerts

```yaml
# Alert if purge rate spikes (possible invalidation storm)
- alert: HighPurgeRate
  expr: rate(bouine_purge_total[5m]) > 100
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "Elevated purge rate on {{ $labels.instance }}"

# Alert if stale serves climb above baseline (possible origin outage)
- alert: HighStaleServeRate
  expr: |
    rate(bouine_cache_result_total{result="stale"}[5m])
    /
    rate(bouine_cache_result_total[5m]) > 0.10
  for: 10m
  labels:
    severity: warning
  annotations:
    summary: "Stale serve ratio > 10 % on {{ $labels.instance }}"
    description: |
      Bouine is serving stale responses at an elevated rate. Possible causes:
      origin is returning 5xx, SWR window is large, or heuristic freshness
      objects have gone stale. Check X-Cache: STALE responses and upstream health.
```

---

## Cluster propagation

In a clustered deployment, invalidation commands are forwarded to the
appropriate peer(s). The propagation mechanism depends on the cluster mode:

### `strong` mode (default)

- **Purge**: forwarded to the key's owner node (consistent-hash ring),
  then broadcast via gossip as a secondary path.
- **Ban**: broadcast to all peers via HTTP fan-out, then gossiped.
- **Refresh**: forwarded to the key's owner node.
- Convergence: ~1 s. If a peer is temporarily unreachable, gossip
  ensures eventual delivery.

### `eventual` mode

- **Purge/Ban**: broadcast via gossip only. No HTTP fan-out.
- Convergence: ~1–5 s (gossip interval dependent). Stale reads are
  possible during the convergence window.
- Each node caches independently; no key sharding, no peer fetch on miss.


The admin API on any node accepts invalidation requests and handles
routing internally regardless of cluster mode.

---

## Cluster metrics

| Metric | Description | Mode |
|--------|-------------|------|
| `bouine_cluster_mode_info` | Constant gauge with mode label (strong/eventual) | all |
| `bouine_cluster_invalidations_http_total{type="purge\|ban"}` | HTTP fan-out invalidations | strong |
| `bouine_cluster_invalidations_gossip_total{type="purge\|ban"}` | Gossip invalidation events received | all |
| `bouine_cluster_replications_sent_total` | Cached objects broadcast to peers | full |
| `bouine_cluster_replications_received_total` | Replicated objects stored locally | full |
| `bouine_cluster_replication_bytes_total{direction="sent\|received"}` | Approximate byte size of replicated objects | full |

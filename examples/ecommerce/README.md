# E-commerce Example

A 2-node bouine cluster in front of a mock storefront that serves a
typical e-commerce catalog: static assets, product images, product
pages, cart and checkout endpoints, and private account pages.

## What this demonstrates

| Route | TTL | SWR | SIE | Cache |
|---|---|---|---|---|
| `/static/` | 7 days | none | 1h | on |
| `/images/products/` | 24 hours | 2min | 1h | on |
| `/products/` | 1 minute | 30s | 5min | on |
| `/` (homepage and category pages) | 2 minutes | 30s | 5min | on |
| `/cart/`, `/checkout/`, `/account/` | none | none | none | off |

The mock origin sends `Cache-Control: public, max-age=...` with the
cacheable pages and `Cache-Control: private, no-store` with the cart,
checkout and account pages, so bouine's RFC 9111 handling is exercised
end to end. Every product page also carries the surrogate key
`product-catalog`.

## Quick start

```bash
docker compose up -d

# Both nodes are up:
curl http://localhost:19001/healthz
curl http://localhost:19002/healthz

# A node answers MISS the first time it is asked for a page, then HIT:
curl -i http://localhost:18081/products/widget   # MISS
curl -i http://localhost:18081/products/widget   # HIT
curl -i http://localhost:18082/products/widget   # MISS
curl -i http://localhost:18082/products/widget   # HIT

# Cart pages are never cached:
curl -i http://localhost:18081/cart/items         # X-Cache: BYPASS
```

Each node keeps its own copy, so the first request on the second node
is also a `MISS`. Both copies survive an origin outage. To see it, stop
the origin and ask each node again:

```bash
docker compose stop origin
curl -i http://localhost:18081/products/widget   # HIT
curl -i http://localhost:18082/products/widget   # HIT
docker compose start origin
```

## Try invalidation

The admin API of each node listens on its admin port and takes the token
set in `docker-compose.yaml` (`dev-token`).

```bash
export BOUINE_ADMIN_TOKEN=dev-token

# Ban every page that carries the surrogate key. A ban given to one node
# also applies on the other node. The answer counts 0 responses: a ban by
# surrogate key removes nothing at once and is applied the next time a
# stored page is requested.
curl -X POST http://localhost:19001/v1/ban \
  -H "Authorization: Bearer $BOUINE_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"surrogate_key":"product-catalog"}'
curl -i http://localhost:18081/products/widget   # MISS
curl -i http://localhost:18082/products/widget   # MISS

# A ban by path also removes the pages that are already stored, and the
# answer counts them.
curl -X POST http://localhost:19001/v1/ban \
  -H "Authorization: Bearer $BOUINE_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"path_regex":"^/products/"}'
curl -i http://localhost:18081/products/widget   # MISS
curl -i http://localhost:18082/products/widget   # MISS

# Refresh every page that carries a surrogate key: the next request
# fetches a fresh copy.
curl -X POST http://localhost:19001/v1/refresh \
  -H "Authorization: Bearer $BOUINE_ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"surrogate_key":"product-catalog"}'
curl -i http://localhost:18081/products/widget   # MISS
```

## Metrics and statistics

```bash
curl http://localhost:19001/metrics | grep bouine_requests_total
curl -H "Authorization: Bearer $BOUINE_ADMIN_TOKEN" http://localhost:19001/v1/stats
```

## Cleanup

```bash
docker compose down
```

## Trade-offs

**Why a 1-minute product TTL?**

- Short enough to reflect catalog updates within minutes
- Long enough to absorb traffic spikes without hitting origin
- The SWR window (30s) keeps product pages fresh while revalidating in
  the background

**Why is the cache disabled for cart and account pages?**

- These endpoints return user-specific data
- `Cache-Control: private, no-store` from the origin is honored by bouine
- No risk of cross-user data leakage

**Why refresh by surrogate key instead of purging each URL?**

- A catalog change affects many URLs (`/products/widget`,
  `/products/widget/reviews`, `/products/widget?variant=red`)
- A single refresh of `product-catalog` marks every variant stale
- More efficient than enumerating every URL

## Extending this example

- Add a warm tier: set `warm_dir` and `warm_max_bytes` in `config.yaml`.
  The image runs as an unprivileged user, so the directory must be one
  that user can write to. Without such a directory the daemon refuses to
  start.
- Switch to eventual mode: add `mode: eventual` to the `cluster` section.
  Each node then serves from its own copy and invalidations travel by
  gossip only, which is faster but not strictly consistent.
- Tune health checks: the mock origin answers `/healthz`, so the
  thresholds under `upstream_pools[].health` can be adjusted.

## Related

- [Configuration reference](https://bouine.org/docs/reference/config/)
- [Varnish migration guide](https://bouine.org/docs/guides/varnish-migration/)
- [Admin API](https://bouine.org/docs/reference/api/)

# Static Site Example

CDN-like caching with long TTLs for static assets and heuristic
freshness for HTML. Suitable for static sites, documentation, and
marketing pages.

## Quick start

```bash
docker compose up -d

# HTML (5m TTL + SWR): MISS, then HIT
curl -s -D - -o /dev/null http://localhost:8080/ | grep -i x-cache
curl -s -D - -o /dev/null http://localhost:8080/ | grep -i x-cache

# CSS asset (24h TTL): MISS, then HIT
curl -s -D - -o /dev/null http://localhost:8080/assets/style.css | grep -i x-cache
curl -s -D - -o /dev/null http://localhost:8080/assets/style.css | grep -i x-cache
```

The commands fetch the page and print only its headers: a `HEAD` request
does not put the response in the cache, so two `HEAD` requests in a row
both answer `MISS`.

## Cleanup

```bash
docker compose down -v
```

## Config overview

- **`/assets/`**: 24h TTL (static files are immutable)
- **`/` (fallback)**: 5m TTL + 60s SWR (HTML changes occasionally)
- **Storage**: 1 GiB hot tier (RAM only)
- **Health checks**: active `/healthz` every 10s
- **Origin**: the `origin` container of this stack, an nginx that serves
  the page and the stylesheet defined in `docker-compose.yaml`

## Trade-offs

- No warm tier: all cache lives in RAM
- No cluster: single node only
- Origin `Cache-Control` headers are respected and override `ttl_default`

# Example configurations

This directory ships reference configurations for common bouine
deployment shapes. Each example includes a `config.yaml`, a
`docker-compose.yaml` to boot a self-contained stack, and a `README.md`
explaining the trade-offs.

## Available examples

- **[api-gateway/](api-gateway/)**: short-TTL API caching with SWR and
  stale-if-error. Suitable for REST/GraphQL APIs.
- **[ecommerce/](ecommerce/)**: mixed cacheable and per-user private
  routes with a 2-node cluster. Includes a detailed README.
- **[static-site/](static-site/)**: CDN-like long-TTL caching for static
  assets with heuristic freshness for HTML.
- **[static-site-self-served/](static-site-self-served/)**: bouine serves
  files directly from disk, no origin server needed.

## Running

Each stack needs Docker with the Compose plugin and pulls the
`bouinecache/bouine:latest` image. The single-node examples publish the
same local ports (8080 for the cache, 9000 for the admin API), so run
one of them at a time.

```bash
cd examples/api-gateway
docker compose up -d
curl -s -D - -o /dev/null -H "Host: api.example.com" http://localhost:8080/v1/time | grep -i x-cache
docker compose down -v
```

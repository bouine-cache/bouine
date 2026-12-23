Invalidations can be forwarded to Fastly as they already were to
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

# CDN invalidation propagation (`cloudflare`, `fastly`)

How bouine forwards an invalidation to the CDN in front of it, how to
tell that it works, and what to do when the CDN serves stale content.

## What it does

bouine is usually behind a CDN. An invalidation applied to bouine
does not reach the CDN, so the CDN keeps serving its copy until its
own TTL ends. When a CDN is configured, bouine sends its invalidations
there too:

| bouine operation | Cloudflare | Fastly |
|---|---|---|
| Purge a URL (`POST /v1/purge`, a write on the data plane) | purge by URL | one `PURGE` request to the URL, sent to Fastly |
| Refresh a URL (`POST /v1/refresh`) | purge by URL | soft purge: the copy is marked stale and revalidated |
| Ban by surrogate key (`POST /v1/ban`) | purge by tag | purge by surrogate key, up to 256 keys per request |
| Refresh a surrogate key | purge by tag | soft purge of the key |
| Ban by path or by host | purge by prefix or hostname when the pattern is literal | not forwarded: Fastly has no purge by path or by host |
| Ban by both path and host | one prefix purge and one hostname purge, which purges more than the ban matches | not forwarded |

Only the node that receives the invalidation forwards it. A peer that
learns of the invalidation over the cluster does not forward it again.

## Configuration

A CDN is configured with a block named after it. The token is a
secret: give it in the environment or, under Kubernetes, in a Secret.
Writing it into the configuration file as `api_token` also works, but
the file then holds the secret.

```yaml
cloudflare:
  zone_id: "<zone id>"
  propagate: { purge: true, ban: true, refresh: true }

fastly:
  service_id: "<service id>"
  propagate: { purge: true, ban: true, refresh: true }
```

- The token of a block is read from `api_token`, else from
  `CF_API_TOKEN` for Cloudflare and `FASTLY_API_TOKEN` for Fastly.
- A block that has its identifier and no token, or a token and no
  identifier, is reported with one warning at startup, stays off, and
  the status lists it with `enabled` false.
- The Helm chart injects the tokens from Secrets: set
  `cloudflare.apiTokenSecretName` or `fastly.apiTokenSecretName`.
- `propagate.writes` (off by default) also forwards the invalidation
  that follows a write on the data plane. Every write costs a purge
  request at the CDN, more exactly one per URL at Fastly, so turn it
  on with `batch` under write-heavy traffic.
- `async: false` makes an admin invalidation wait for the CDN's
  answer, unless `batch.max_batch_size` is set: a batched item waits
  for its batch, not for the answer. A data-plane write is never held
  by a CDN.
- `batch`, `circuit` and `retry` mean the same for every CDN, and
  `circuit` and `retry` are off unless the block turns them on.
  Batching removes duplicates at Fastly; it does not reduce the number
  of purge requests for distinct URLs. A batch holds at most
  `batch.max_pending` items per kind (10000 by default); past it an
  item is refused and counted `purge_total{status="batch_full"}`.
- With `retry` off, an invalidation the CDN does not take is lost
  after that one attempt, and counted by its error type. With it on,
  the item is queued and retried up to `retry.max_retries` times, and
  dropped after that (`dlq_expired_total`) or when the queue is full
  (`dlq_dropped_total`).

## Check that it works

`GET /v1/cdn/status` lists every configured CDN. The dashboard shows
the same on its invalidation page.

```
{"providers":[{"provider":"fastly","scope_id":"<service id>","enabled":true,
"async":true,"batch_enabled":true,"circuit_state":"closed","dlq_depth":0,
"token_count":1,"last_error":null,"last_success_at":null}]}
```

- `enabled` false: the block is incomplete. It stays off, and the
  startup log says what is missing.
- `last_success_at` stays null while everything is skipped or refused,
  and `last_error` names the last failure of the provider. A call the
  breaker refuses does not replace it, and neither does a refused item.
- `last_lag_ms` is how long the latest successful call took. With
  batching on, the time an item waited for its batch is not part of it.
- `dlq_depth` above zero means invalidations are waiting to be sent
  again: the CDN is behind bouine.
- `circuit_state` `open` means the CDN's purge API kept failing and
  bouine stopped calling it for `circuit.open_timeout`. The retry queue
  keeps its items in the meantime and sends them once the breaker lets
  a call through again.

`GET /v1/cloudflare/status` and `POST /v1/cloudflare/propagate` are
the older Cloudflare-only routes. `POST /v1/cdn/propagate` reaches
every configured CDN:

```
curl -s -X POST -H "Authorization: Bearer $TOKEN" \
  -d '{"kind":"urls","items":["https://www.example.com/a"]}' \
  http://bouine:9000/v1/cdn/propagate
```

`kind` is `urls` or `tags` for every CDN. `prefixes` and `hosts` exist
at Cloudflare only; a request of that kind is skipped and counted at
Fastly. The call fails when no configured CDN takes the request.

The proof that matters is the content: after an invalidation, request
the object through the CDN and check that it is new. A purge API
answers `ok` when it found nothing to purge.

## What can go wrong

| Symptom | Cause | What to do |
|---|---|---|
| `bouine_<cdn>_purge_skipped_total{reason="unsupported_ban"}` grows, Fastly stays stale after a ban by path or by host | Fastly has no purge by path or by host | Purge by URL or by surrogate key. For prefixes, have the origin put a surrogate key for the prefix on every response, then ban by that key. |
| `..._purge_skipped_total{reason="path_regex_metacharacters"}` (Cloudflare) | The path pattern has `.*`, a character class or another construct a prefix purge cannot stand for | Purge by URL or by surrogate key instead, or use a literal prefix. |
| `..._purge_skipped_total{reason="host_regex_metacharacters"}`, `"host_regex_anchors"`, `"path_regex_suffix_anchor"`, `"compound_ban"`, `"empty_input"` (Cloudflare) | The ban has a construct Cloudflare has no purge for, or no URL was given | Purge by URL or by surrogate key instead. The reason is in the skip warning of the log. |
| `..._purge_skipped_total{reason="unsupported_kind"}` | `POST /v1/cdn/propagate` asked for a kind the provider lacks, such as `prefixes` at Fastly | Send the kinds the provider takes, `urls` or `tags` in the general case. |
| `..._purge_total{status="auth_error"}` | The token is wrong, expired or not allowed to purge | Check the token and its scope. The last error is in the status. |
| `..._purge_total{status="client_error"}` | The CDN refused the request itself: a URL it cannot purge, a key it does not accept | Read `last_error` and the skip warning. At Fastly a URL purge must be an `https://` URL: nothing is purged over plain HTTP. |
| `..._purge_total{status="network_error"}` grows | bouine cannot reach the CDN | Check DNS and the egress rules of the pod. The call is retried on the spot, then queued when `retry` is on. |
| `..._purge_total{status="circuit_open"}` grows | The breaker refuses calls after `circuit.failure_threshold` failures | Nothing to do: the calls resume after `circuit.open_timeout`, and the queued items follow. A steady growth means the cause of the failures is still there: read `last_error`. |
| `..._purge_total{status="batch_full"}` grows | A provider answers slower than invalidations arrive, and a batch holds `batch.max_pending` items | Raise `batch.max_pending`, turn on `retry` so refused items are attempted again, or slow the invalidations down. |
| `..._purge_total{status="shut_down"}` grows | Invalidations arrived during the shutdown drain | None: the daemon was stopping. The step takes five seconds at most. |
| `..._purge_total{status="rate_limit"}` grows | The purge quota is used up | Lower the rate: turn off `propagate.writes` or route less traffic through purges. At Fastly the quota is counted over an hour; to wait it out raise `retry.max_retries` and `retry.max_delay`. Purges dropped after their retries are counted as `..._dlq_expired_total` or `..._dlq_dropped_total`: the CDN stays stale until its TTL ends. |
| `..._dlq_depth` stays above zero | The purge API keeps failing | Read `last_error`. A `5xx` that persists is the CDN's outage: the queue retries each item `retry.max_retries` times, then drops it and counts it in `..._dlq_expired_total`, or `..._dlq_dropped_total` when it is refused because the queue is full or the daemon is stopping. The circuit breaker protects the daemon meanwhile, and the items wait for it: a retry the breaker refuses is not an attempt. |
| `..._dlq_expired_total` grows | Items stayed undelivered through every retry | Raise `retry.max_retries` and `retry.max_delay` so that the queue outlasts an outage or a rate limit. The CDN stays stale for whatever was dropped. |
| A purge succeeds and the CDN stays stale | The URL purged is not the URL the CDN cached | See the two cases below. |

### The CDN rewrites `Host`

bouine builds the URL of a data-plane write invalidation from the
request it received. A CDN that sends bouine a different `Host` than
the one the client asked for makes bouine purge an address the CDN
never cached. Fastly does that when the origin's override host is set
to one host for several public hostnames, Cloudflare when a host
header override is configured. An invalidation sent to the admin API
is not affected: it carries the URL it was given. Purging with
`POST /v1/purge` on the public URL is the workaround until a setting
covers it.

### A proxy terminates TLS in front of bouine

The CDN cached `https://` and bouine received `http://`. The cache
key of bouine starts with the scheme it received the request on, so the
copy of a page that bouine holds is not the one the public URL names.

- A purge or a refresh sent to the admin API with the public URL
  reaches the copy bouine holds: an invalidation by URL applies to the
  page under both schemes, whatever scheme bouine received it on. Give
  the public `https://` URL. Do not give an `http://` URL to reach that
  copy: at Fastly a purge over plain HTTP purges nothing, so only
  bouine would be invalidated.
- A data-plane write is invalidated in bouine by its cache key, and
  the URL of the write is built from the request bouine received. Set
  `propagate.url_scheme: https`, so that the purge sent to the CDN
  carries the scheme the CDN cached.
- The debug endpoints (`/v1/explain`, `/v1/debug/cachecheck`) look at
  the page under the scheme of the URL they are given. Behind such a
  proxy, ask them for the `http://` URL to see the copy bouine holds.

## Fastly specifics

- A URL is purged by a `PURGE` request sent to that URL at Fastly, one
  request per URL, up to eight at a time. With `propagate.writes` on, a
  burst of writes is a burst of requests: Fastly allows an average of
  100 000 purges an hour per customer.
- The request goes to the hostname the URL names. It carries no token:
  the API token is a secret for the purge API, and the host of a URL is
  not Fastly's to see. A purge by surrogate key goes to the API and
  carries the token. A URL purge therefore has to be an `https://` URL:
  Fastly purges nothing over plain HTTP on a service that forces HTTPS,
  and can answer such a request with the object itself, so bouine
  refuses it as a `client_error` instead of taking an answer it cannot
  read. Serve the site over `https` and, behind a TLS-terminating proxy,
  set `propagate.url_scheme: https`.
- A refresh is a soft purge. Fastly serves the stale copy while it
  revalidates, so the first request after a refresh can return the old
  content. When the route also serves stale content from bouine, the
  CDN can keep a stale copy until its TTL ends.
- With origin shielding, Fastly documents that a purge can be undone
  by a shield POP that has not been purged yet, and recommends a second
  purge two seconds later. bouine sends one purge; send a second one
  with `POST /v1/cdn/propagate` when a purged object comes back stale.
- The token of the block has to allow surrogate key purges: scope it
  to `purge_select`. bouine does not send it with a URL purge.

## Shutdown

A pipeline stops accepting invalidations when bouine begins to stop,
then sends what it still holds: the calls in flight, the batches, then
the queue, all within the budget. The step is `drain-cdn` in the startup
and shutdown log and has a budget of five seconds; the pipelines drain
at the same time, so one CDN that hangs holds back none of the others,
and the batches and the queue share what the deadline leaves. An
invalidation that is not delivered in time is counted twice, on
purpose: its last attempt appears in `bouine_<cdn>_purge_total` by its
error type, and the item appears in `bouine_<cdn>_dlq_dropped_total`
when `retry` is on. An item whose last attempt never started, because
the deadline passed first, is in `bouine_<cdn>_dlq_dropped_total` when it
was queued, and in `bouine_<cdn>_purge_total{status="shut_down"}` when a
batch still held it.

## Metrics

Every CDN exports the same collectors, named after it:

| Metric | Meaning |
|---|---|
| `bouine_<cdn>_purge_total{operation,status}` | Purge calls by operation and status: `ok`, an error type, `circuit_open` for a call the breaker refused, `batch_full` for an item a full batch refused, `shut_down` for an item refused during the shutdown drain |
| `bouine_<cdn>_purge_duration_seconds` | Latency of the calls |
| `bouine_<cdn>_purge_skipped_total{reason}` | Invalidations, or parts of them, not forwarded |
| `bouine_<cdn>_batch_flushed_total{kind}`, `..._batch_deduped_total{kind}`, `..._batch_flush_error_total{kind,error_type}` | Batching |
| `bouine_<cdn>_circuit_rejected_total`, `bouine_<cdn>_circuit_state` | Circuit breaker |
| `bouine_<cdn>_dlq_enqueued_total{kind}`, `..._dlq_retried_total{kind}`, `..._dlq_expired_total{kind}`, `..._dlq_dropped_total{kind}`, `bouine_<cdn>_dlq_depth` | The queue of items to send again |

The metrics of a CDN exist once its block is configured.

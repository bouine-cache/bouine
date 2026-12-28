# ADR-0089: CDN invalidation propagation is provider-neutral, with Fastly as a second CDN

- **Status**: Accepted
- **Date**: 2026-12-22
- **Deciders**: @thylong
- **Phase**: CDN integration
- **Related**: ADR-0011 and ADR-0063 (what a downstream CDN may cache),
  ADR-0034 (fasthttp as the only HTTP stack)
- **Consulted**: (none)
- **Informed**: (none)

## Context

bouine forwarded its invalidations to one CDN, Cloudflare. The code
lived in a single package that held three kinds of things: the
Cloudflare API client and its mapping, machinery that has nothing to
do with Cloudflare (batching, the circuit breaker, the retry queue, the
shutdown), and five entry points that repeated the same steps. The
engine reached it through one object at fifteen call sites.

Adding Fastly the direct way would have copied the machinery and the
mapping into a second package, and added a second object next to the
first at every one of the fifteen call sites. A third CDN would have
repeated that.

Reading the code before changing it also found defects:

- Shutdown cancelled the context of the pipeline before flushing it,
  so every pod shutdown discarded the invalidations still pending.
- The retry queue abandoned its items at close without counting them.
- With batching on, a retry was handed back to a batch. The item left
  the queue, and came back with its attempts forgotten when the batch
  failed, so an item the CDN kept refusing was retried without end and
  kept the circuit breaker open. A wrong Fastly token showed it on a
  live service. A retry is now sent on its own, so `retry.max_retries`
  holds.
- A rotation callback of the Cloudflare token pool ran with the pool
  lock held. The callback reads the pool, so with several tokens
  configured the first rate limit deadlocked the goroutine.
- The status route and the Grafana dashboard disagreed with the
  metrics: the dashboard read three metric names that were never
  exported, and the skipped-purge count summed label values that never
  occur.

On Fastly's side, the purge API differs from Cloudflare's in ways that
affect the design:

- A URL is purged one URL at a time: no request takes several URLs,
  so batching cannot shorten the number of requests.
- A purge by URL can be sent two ways. The purge API answers "Cannot
  find service" for every hostname of the service used for the
  cluster test, whose hostnames are managed outside the service's
  versions. A `PURGE` request sent to the URL itself at Fastly purges
  exactly that URL, with and without the API token, and as a soft
  purge.
- Up to 256 surrogate keys go in one request.
- A soft purge exists: it marks the content stale instead of removing
  it. That is what a refresh means in bouine.
- There is no purge by path prefix, by host or by pattern.
- The purge quota is counted per customer, over an hour.

## Decision

1. The code that does not depend on a CDN moves to `internal/cdn`. A
   `Pipeline` serves one provider and owns the batching, the circuit
   breaker, the retry queue, the metrics and the shutdown of that
   provider. A `Propagator` forwards every invalidation to every
   configured pipeline and is the only type the engine handles.
2. A provider implements `Target` in its own package below
   `internal/cdn`: it maps a bouine event to its purge requests and
   sends them. Cloudflare keeps its behaviour and becomes
   `internal/cdn/cloudflare`. Fastly is `internal/cdn/fastly`.
3. The Fastly client is written in the repository on fasthttp. The
   purge API has four endpoints and the official SDK would add a
   dependency for them. A URL purge is a `PURGE` request sent to the
   URL itself at Fastly, the way that worked on a live service. A
   surrogate key purge is a request to the purge API. The API token is
   sent to the purge API alone, in the `Fastly-Key` header over TLS: the
   host of a URL purge is whatever the URL names, which is not Fastly's
   to see, and the purge works without a token there, as measured on a
   live service. The request path is sent with path normalisation off:
   fasthttp would otherwise fold `//` into `/` and turn the URL to
   purge into another one.
4. A pipeline refuses events once its shutdown began. Its shutdown
   waits for the calls in flight, sends the pending batches, then gives
   every queued item one last attempt, and counts what is still not
   delivered as dropped. An item is therefore attempted at most twice
   during the drain: once in the last flush of its batch, and once in
   the queue. The batches and the queue share what the deadline leaves,
   so a flush that takes its whole share cannot leave the queue without
   an attempt. The engine no longer cancels the pipeline first.
5. The configuration gains a `fastly:` block with the same settings as
   `cloudflare:`. Its token is read from `FASTLY_API_TOKEN` when the
   file does not hold one. The shared sub-settings keep neutral Go type
   names, which does not change the YAML.
6. The admin API gains `GET /v1/cdn/status`, which lists every
   configured provider, and `POST /v1/cdn/propagate`, which reaches
   every provider. The two Cloudflare routes stay and keep their
   responses. A block that is incomplete is listed as not enabled,
   since an operator has to see what they configured.
7. Every provider has its own metric family, named after it, built by
   one constructor. The Cloudflare metric names and labels stay; the
   status label gains `circuit_open` for a call the breaker refused
   (it was `network_error`), `batch_full` for an item a full batch
   refused, and `shut_down` for an item refused during the drain, and
   the skipped counter gains `unsupported_kind`. A family is registered
   when its provider is configured and not otherwise.

The mapping of bouine operations is:

| bouine operation | Cloudflare | Fastly |
|---|---|---|
| Purge a URL | purge by URLs | one request per URL |
| Refresh a URL | purge by URL | soft purge of the URL |
| Ban by surrogate key | purge by tag | surrogate key purge |
| Refresh a surrogate key | purge by tag | soft purge of the key |
| Ban by path or by host | purge by prefix or hostname, when the pattern is literal | skipped and counted: Fastly has no equivalent |
| Write on the data plane | purge of the URL | purge of the URL |

## Consequences

- A new CDN adds a package under `internal/cdn`, a configuration
  block and one line in the engine. The wiring of the engine, the admin
  API and the dashboard does not change.
- The pipelines are independent: one CDN failing opens its own circuit
  and fills its own queue and does not touch another CDN. They drain at
  the same time, each with the whole budget of the shutdown step, so a
  CDN that hangs holds back none of the others.
- The path of a data-plane write allocates one object less per write
  with batching on, and takes the same time as before. Both were
  measured against the previous code in one benchmark binary.
- `GET /v1/cloudflare/status` remains for the clients that read it. It
  must stay as long as those clients exist.
- A configuration without a `cloudflare:` block no longer exports the
  zero-valued Cloudflare metrics. A dashboard that summed them over a
  long range still shows the range it covered.
- A URL purge at Fastly carries no API token, and must be an
  `https://` URL. The request goes to the host the URL names, which is
  not Fastly's to see; the purge works without the token, as measured
  on a live service. Fastly purges nothing over plain HTTP when it
  forces HTTPS, and can answer such a request with the object itself,
  so the pipeline refuses it and counts a `client_error` rather than
  report a purge it cannot vouch for.
- Fastly does not receive bans by path or by host. An operator who
  bans by path and has Fastly in front of bouine must give the
  origin's responses surrogate keys to purge by. The skip is counted
  and logged once.
- An invalidation by URL that reaches bouine through the admin API or
  the dashboard applies to the page under both schemes bouine serves.
  A cache key starts with the scheme the request arrived on, so behind
  a proxy that terminates TLS the page sits under `http` while the
  public URL says `https`: before, a purge of the public URL reached
  the CDN and missed the copy bouine held, which the CDN then fetched
  again. A write on the data plane is still invalidated by the key of
  the request bouine received, which is why `propagate.url_scheme`
  exists for the URL it sends to the CDN.
- A CDN that rewrites the `Host` header it sends to bouine breaks the
  URL of a write invalidation: bouine derives it from the request it
  received. The same was already true with Cloudflare. A setting that
  pins the host is left for a later change, together with the automatic
  second purge that Fastly documents for services with origin
  shielding.

## Alternatives considered

- **One pipeline shared by every CDN**, fanning each item out inside:
  a queue entry cannot say that one CDN took an item and another
  refused it, and one circuit breaker would make a failing CDN stop
  the others.
- **The Fastly Go SDK**: it would add its dependency list for four
  endpoints, and it would send the requests through `net/http`.
- **A purge of the whole Fastly service when a ban cannot be mapped**:
  it is correct but invalidates every object of the service and takes
  up to two minutes. It is left as a possible opt-in.

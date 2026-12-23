The code that forwards invalidations to a CDN is shared by every CDN
and lives under `internal/cdn`; Cloudflare is one provider of it
(ADR-0087). Three things are visible to operators:

- The metrics of a CDN are exported once its block is configured. An
  installation without a `cloudflare:` block no longer exports the
  zero-valued `bouine_cloudflare_*` series.
- A `cloudflare:` block that has a zone or a token but not both is
  reported with one warning at startup. It was skipped silently.
- A call refused by the circuit breaker is counted as
  `circuit_open` in `bouine_cloudflare_purge_total`. It was counted as
  `network_error`.
- A block that misses a field is listed by `GET /v1/cdn/status` and the
  dashboard as a provider that is not enabled, instead of vanishing.
- A batch holds at most 10000 items per kind (`batch.max_pending`); an
  item past that is refused and counted `batch_full`, so a slow CDN
  bounds what piles up behind it.

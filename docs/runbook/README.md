# Operator runbook

This directory holds short, action-oriented documents that operators
read at 3 AM. Each runbook addresses a specific failure mode or
operator task. Per `AGENTS.md §10`, runbooks are updated alongside the
code change that introduces a new failure mode. User-facing
explanations of the same features live on bouine.org; each runbook
covers the operational procedure only.

## Index

| File | Topic |
|------|-------|
| [`00-lifecycle.md`](00-lifecycle.md) | Start, stop, config updates, and drain. |
| [`10-cluster-modes.md`](10-cluster-modes.md) | Verify, diagnose, and switch between `strong` and `eventual`. |
| [`20-purge-ban.md`](20-purge-ban.md) | Purge (exact), ban (predicate), and refresh (soft-purge). |
| [`30-rolling-restart.md`](30-rolling-restart.md) | Zero-5xx rolling restart in a Kubernetes StatefulSet. |
| [`40-memory-accounting.md`](40-memory-accounting.md) | Interpreting hot_store_bytes vs heap metrics; capturing pprof profiles. |
| [`50-warm-disk-exhaustion.md`](50-warm-disk-exhaustion.md) | Diagnosing and mitigating warm-tier disk pressure and ENOSPC errors. |
| [`52-sse-streaming.md`](52-sse-streaming.md) | SSE streaming: hint contract, idle deadlines, tuning per route. |
| [`53-origin-timeouts.md`](53-origin-timeouts.md) | Origin timeouts: per-route fetch_timeout resolution and pool fallback. |
| [`54-origin-ejection.md`](54-origin-ejection.md) | Origin ejection: circuit-breaker state and recovery. |
| [`55-collapse-identity.md`](55-collapse-identity.md) | Request collapsing: origin load from identity-split flights (ADR-0052, ADR-0054, ADR-0057). |
| [`56-cookie-bypass.md`](56-cookie-bypass.md) | Cookie bypass: cookied requests and personalized SSR routes (ADR-0054). |
| [`57-ua-bypass.md`](57-ua-bypass.md) | User-Agent cache bypass: verified-bot / crawler freshness rules in layered deployments (ADR-0055). |
| [`58-downstream-freshness-sync.md`](58-downstream-freshness-sync.md) | Capping downstream CDN (Cloudflare) freshness via synthesized CDN-Cache-Control (ADR-0063). |
| [`59-cookie-values-keying.md`](59-cookie-values-keying.md) | Cookie-VALUE cache keying (`cache.key.cookie_values`), Cloudflare `cookie.include` parity, cardinality and privacy (ADR-0072). |
| [`60-encoding-bucketing.md`](60-encoding-bucketing.md) | Accept-Encoding bucketing for variant keys (ADR-0061). |
| [`61-pgo-profile-refresh.md`](61-pgo-profile-refresh.md) | PGO profile refresh and custom-profile builds. |
| [`62-config-reload.md`](62-config-reload.md) | Config reload (experimental): apply a whole file's hot-appliable changes to a running daemon. |
| [`63-keys-introspection.md`](63-keys-introspection.md) | Cache-key introspection: keys find/top/recent without storage enumeration (#816). |
| [`64-connection-limit.md`](64-connection-limit.md) | Data-plane connection cap: `bouine_conn_rejections_total`, sizing, refusal path. |
| [`65-edge-compression.md`](65-edge-compression.md) | Edge compression: fill-path only, large bodies (ADR-0075). |
| [`66-request-body-limit.md`](66-request-body-limit.md) | Request body cap and body read deadline: `listen.max_request_body`, 413s, `listen.read_timeout`. |
| [`67-cdn-invalidation-propagation.md`](67-cdn-invalidation-propagation.md) | CDN propagation to Cloudflare and Fastly: `cloudflare`, `fastly`, skips, rate limits, stale CDN after a purge (ADR-0087). |

## Naming convention

`NN-topic.md` where `NN` is a two-digit category:

- `00-` — daily ops (start, stop, config updates, drain)
- `10-` — capacity & scaling
- `20-` — purge & cache invalidation
- `30-` — cluster operations
- `40-` — memory & observability
- `50-` — incident response
- `90-` — postmortems index

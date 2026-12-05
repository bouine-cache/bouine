# Architecture Decision Records

This directory holds the project's [Architecture Decision Records](https://adr.github.io/)
in [MADR](https://adr.github.io/madr/) format.

An ADR is **required** when a change:

- Adds or removes a dependency on the allow-list.
- Changes a protocol or wire format.
- Changes the eviction algorithm or cache state machine in ways
  observable to operators.
- Changes the cluster protocol.
- Touches the VCL shim's supported surface.
- Adds or modifies a prek hook.

ADRs are immutable once accepted. To revisit a decision, write a new
ADR that supersedes the old one and update the old one's `Status`
field to `Superseded by ADR-NNNN`.

## Process

1. Copy `adr-template.md` to `NNNN-short-title.md`, where `NNNN` is the
   next four-digit number.
2. Fill in the sections.
3. Open a PR. The ADR ships in the same PR as the change it documents.
4. On merge, the ADR is permanent.

## Index

| Number | Title                                              | Status   |
|--------|----------------------------------------------------|----------|
| 0001   | Record architecture decisions                      | Accepted |
| 0002   | HTTP/3 via quic-go                                 | Removed  |
| 0003   | Hand-rolled PROXY protocol parser                  | Removed  |
| 0004   | One *http.Server per listener                      | Accepted |
| 0005   | Round-robin upstream selection via atomic counter  | Accepted |
| 0006   | Drop Fiber, unify admin on net/http                | Accepted |
| 0007   | Cluster design — memberlist gossip + consistent hash | Accepted |
| 0008   | Cluster mode: local cache + gossip invalidation      | Superseded |
| 0009   | Cache state-machine hardening (RFC 9111 conformance) | Accepted |
| 0010   | Helm chart lint in prek and pre-push hooks         | Accepted |
| 0011   | Per-route TTL override decoupled from upstream Cache-Control | Accepted |
| 0012   | Block caching of Set-Cookie responses by default     | Accepted |
| 0013   | ttl_default makes no-freshness responses cacheable   | Accepted |
| 0014   | Anti-entropy reconciliation for full cluster mode    | Superseded |
| 0015   | Binary wire format for cluster key replication       | Accepted |
| 0016   | Refresh-Before-Expiry Per Route                      | Accepted |
| 0017   | Static file serving routes                           | Accepted |
| 0018   | Backfill cooldown for anti-entropy reconciler        | Superseded |
| 0019   | Churn detection for anti-entropy backfill            | Superseded |
| 0020   | Hot-to-warm sync                                     | Accepted |
| 0021   | Refresh popularity gate                               | Accepted |
| 0022   | Refresh persist cycles                               | Accepted |
| 0023   | Warm-tier eviction (SIEVE)                            | Accepted |
| 0024   | Async WAL fsync for miss-path throughput              | Proposed |
| 0025   | Remove full cluster mode                             | Accepted |
| 0026   | SIEVE sweep cap                                      | Accepted |
| 0027   | Remove dead Stable wire types from pkg/api           | Accepted |
| 0028   | Use testify for test assertions                      | Accepted |
| 0029   | Dedicated tombstone drain goroutine                  | Accepted |
| 0030   | 128-bit cache key via XXH128                         | Accepted |
| 0031   | Pluggable eviction framework                         | Accepted |
| 0031   | Pluggable eviction framework                         | Accepted |
| 0032   | Decouple hot SIEVE eviction from warm tombstone     | Accepted |
| 0033   | RPS-based HPA autoscaling                           | Proposed |
| 0034   | Reverse ADR-0006, adopt fasthttp as the sole HTTP stack | Accepted |
| 0035   | Peer wire protocol is HTTP/1.1 over mTLS            | Accepted |
| 0036   | Header type migration — local canonicalHeaderKey    | Accepted |
| 0037   | Zero-copy origin response capture via fasthttp pooled response | Accepted |
| 0038   | Streaming origin responses via fasthttp SetBodyStreamWriter | Accepted |
| 0039   | HTTP/1.1 pipelining for peer fetch                  | Accepted |
| 0040   | Re-enable the CI prek cache with a GO_VERSION_STAMP guard | Accepted |
| 0041   | epoll reactor for batch hit-path serving            | Superseded by ADR-0068 |
| 0042   | Server-Sent Events streaming semantics              | Accepted |
| 0043   | Per-route origin timeout                            | Accepted |
| 0044   | Batched cluster invalidation delivery with per-issuer sequence dedup | Accepted |
| 0045   | Bounded peer-fetch shedding and the post-ban re-warm allowance | Accepted |
| 0046   | Fold `cache.key.include_headers` into the stored Vary | Accepted |
| 0047   | traffic_class metric label for host-matched traffic populations | Accepted |
| 0048   | kubeconform validation of rendered Helm templates   | Accepted |
| 0049   | PurgeEvent.VaryKey is metadata; receivers purge the primary key and all variants | Accepted |
| 0050   | internal/config is a shared kernel; eviction enum moves out of pkg/api | Accepted |
| 0051   | Health-gated grace retention for stayin_alive routes | Accepted |
| 0052   | Never collapse authorized or unsafe-method requests | Accepted |
| 0053   | Carry the transient object fields on the wire (codec v6) | Accepted |
| 0054   | Cookie request gating — in-flight refusal, per-route cache bypass | Accepted |
| 0055   | User-Agent-conditioned cache bypass | Accepted |
| 0056   | Regex path and wildcard host route matching (RouteMatch) | Accepted |
| 0057   | Key the collapsing flight on the declared variation dimensions | Accepted |
| 0058   | Purge and signal on Vary-declaration drift at revalidation | Accepted |
| 0059   | ttl_override exempts error responses (status gate) | Accepted |
| 0060   | Profile-guided optimization via committed default.pgo | Accepted |
| 0061   | Bucket Accept-Encoding in the variant key, paired with canonical origin forwarding | Accepted |
| 0062   | Changelog automation | Accepted |
| 0063   | Downstream freshness sync via synthesized CDN-Cache-Control | Accepted |
| 0064   | amd64 release artifacts build at the GOAMD64=v1 baseline | Accepted |
| 0066   | Fill flights — collapse cold include-free misses via the store | Accepted |
| 0067   | Client-state headers (Set-Cookie, Set-Login) never served to a second client | Accepted |
| 0068   | Remove the H1 epoll reactor (supersedes ADR-0041) | Accepted |
| 0069   | The H1 fast path (and its peer branch) is the default path; the experimental flags are retired | Accepted |
| 0072   | Per-route stale-while-revalidate override (`swr_override`) | Accepted |
| 0074   | `cache.enabled: false` honored on pool routes — bypass semantics decided at boot | Accepted |
| 0080   | Changelog fragments, one file per pull request | Accepted |
| 0081   | CI skips the short test hook | Accepted |

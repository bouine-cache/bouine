# Agent work queue

This file is the live coordination log between AI agents working on
`bouine`. Per `AGENTS.md §15`, an agent **must** claim an entry here
before starting non-trivial work, and one agent owns a package at a
time.

Format (newest at the top):

```markdown
- [STATUS] agent-id — packages — task — started: YYYY-MM-DD HH:MM UTC — ETA: …
```

`STATUS` is one of: `WIP`, `BLOCKED`, `DONE`, `ABANDONED`.

When you finish a claim, move it to the **Recently completed** section
at the bottom. Entries older than 30 days may be pruned.

## Active claims

- [WIP] crush — release 0.7.6 patch (chart bump 0.7.5→0.7.6; scripts/changelog-fragments.py assemble folded the three fragments on main before the cut — background refresh/revalidation no longer holds a foreground fetch slot, peer puts above the admin 1 MiB body cap are delivered, Go toolchain 1.27.5 — cut into [0.7.6] in this PR per ADR-0079, with the release-prepare PGO capture refreshing default.pgo; annotated tag v0.7.6 + lightweight bouine-0.7.6 pending the merge) — started: 2026-12-14 — ETA: same day
- [WIP] crush — internal/cache, internal/origin, docs — fill flights: collapse anonymous cold include-free misses via the store (ADR-0066, follower never receives leader bytes, sequential-equivalence proof suite, burst benchmarks) + client-state safety (ADR-0067: Set-Cookie/Set-Login never handed to a second caller in-flight or stored unstripped) + #837/#838/#839: stagger released fill waves (unstorable fills released all followers to synchronized own-fetch bursts; ADR-0066 amendment + synctest regression pin) and success-window the passive 5xx ejection streak (a 5xx response counts only once the target's successful fetches stopped for 5s; ADR-0051 amendment, runbook 54, regression pins) — started: 2026-10-23 — ETA: same day
- [DONE] crush — internal/storage, internal/cache, internal/admin, pkg/bouineapi, cmd/bouine/cmd — implement issue #814: `bouine explain <url>` + `GET /v1/explain` (extends the Probe surface with freshness windows and Cache-Control, lazy-ban descriptors, variant-index enumeration, freshness lifecycle bar + TTY ease-in, SDK + CLI; bench-gate/conformance/integration gates) — started: 2026-10-25 — ETA: same day
- [WIP] opencode — internal/storage — rebase + slim #745 onto main: unset-`created_at` bans permanently poison later fills (exemptAfter normalization + opaque-walk `subjectTo` gate; cluster callback-race half already landed in c671699c and is dropped) — started: 2026-10-15 06:43 UTC — ETA: same day
- [WIP] crush — internal/cache, internal/config, pkg/header, cmd/bouine/cmd, docs — implement `cache.bypass_on_cookie` per-route cookie bypass (#762: slow path + fast path + builder wiring, tests, ADR-0054, runbook 56, changelog) — started: 2026-10-04 — ETA: same day
- [WIP] opencode — internal/cluster — table-driven invalidation wire path (encode/decode frame helpers, generic broadcast fan-out, peer-handler factory; CCC-18/#591) — started: 2026-09-24 — ETA: same day

## fasthttp migration — phase claims

Reference: [Issue #521](https://github.com/bouine-cache/bouine/issues/521) — full migration plan.

| Phase | Description | Agent | Status | Target packages |
|---|---|---|---|---|
| 0 | Foundation (deps, interfaces, transport pkg, OTel carrier) | unassigned | not started | `pkg/api`, `internal/transport`, `internal/observability/tracing` |
| 1 | Data-plane server + h1parser rewrite + TCP_NODELAY | unassigned | not started | `internal/server`, `internal/server/h1parser` |
| 2 | Cache handler rewrite | unassigned | not started | `internal/cache` |
| 3 | Zero-copy origin response capture | unassigned | not started | `internal/cache` (response capture path) |
| 4 | Streaming origin responses | unassigned | not started | `internal/cache` (streaming, headerGuard elimination) |
| 5 | Origin / upstream | unassigned | not started | `internal/origin` |
| 6 | Cluster + peer pipelining | unassigned | not started | `internal/cluster` |
| 7 | Admin / observability / dashboard | unassigned | not started | `internal/admin`, `internal/observability`, `internal/dashboard`, `internal/staticfile`, `internal/cloudflare` |
| 8 | SDK / header / config | unassigned | not started | `pkg/bouineapi`, `pkg/header`, `web/dashboard`, `internal/config` |
| 9 | Engine wiring | unassigned | not started | `cmd/bouine/cmd` |
| 10 | Tests / CI | unassigned | not started | all `_test.go` files, `.golangci.yaml`, `bench/`, `test/` |
| 11 | Docs / cleanup / GC tuning | unassigned | not started | `docs/`, `AGENTS.md`, runbook |

**Parallelization:** Phases 5-8 can run in parallel after Phase 2 lands the `fasthttp.RequestHandler` interface. Phases 3-4 depend on Phase 5 but can overlap with 6-8. One agent per package at a time. PR size limit: 400 changed lines (AGENTS.md §15.4).

## Recently completed

- [DONE] crush — release 0.7.5 (chart bump 0.7.4→0.7.5; [Unreleased] written by hand by the landing PRs, which predate ADR-0080: partial Cloudflare ban propagation #983, data-plane write propagation to the CDN edge #986, POST-response storage gate and crash fix #987, request body cap and read deadline #988, a stored 206 served only to a matching Range #989 — scripts/changelog-fragments.py assemble folded the two fragments on main (cluster boot push-pull crash #994, admin deadline-timer race #996) before the cut; cut into [0.7.5] in prepare PR #991 per ADR-0079; annotated tag v0.7.5 + lightweight bouine-0.7.5, Release workflow published binaries + SBOM + cosign checksums, multi-arch image, GitHub Release v0.7.5) — 2026-12-05
- [DONE] crush — .github/workflows, .pre-commit-config.yaml, Makefile, bench/pgo, bench/loadtest/scenarios, AGENTS.md, CONTRIBUTING.md, docs/decisions — PR CI latency: the CI prek job stops re-running the short Go tests (ADR-0081); the release-prepare PGO capture drops its host build, its Actions cache save and 210 s of the mixed leg (ADR-0060 amendment, which also records that the §3.6 script now honors `DURATION`, so the load legs of §5.6.a and §5.6.b run 90 s and 120 s instead of 300 s); the test job prints the fill level of the shared Go build cache volume — 2026-12-05
- [DONE] crush — release 0.7.4 (chart bump 0.7.3→0.7.4; [Unreleased] changelog self-curated by the landing PR — the stored Content-Type preservation across 304 revalidation fix 821a0189 — cut into [0.7.4] in prepare PR #982 per ADR-0079; annotated tag v0.7.4 + lightweight bouine-0.7.4, Release workflow run succeeded, GitHub Release v0.7.4 published) — 2026-12-03
- [DONE] crush — scripts, .github/workflows, .pre-commit-config.yaml, AGENTS.md, CONTRIBUTING.md, docs/decisions — changelog fragments: one release-note file per PR under `changelog.d/`, checked by CI and the pre-push hook, assembled by the release-prepare PR before the cut (ADR-0080) — 2026-12-05
- [DONE] crush — internal/cache, internal/server, internal/server/h1parser, internal/config, pkg/header, cmd/bouine/cmd — cache hardening from the cross-client response leakage audit, three PRs: a stored 206 is never served to a request that did not ask for it (#849, PR #989), POST-response storage gated on RFC 7231 §9.3.3 (PR #987, which also fixes a process crash on an unparseable request target), request body cap and read deadline on the H1 fast path (T30, PR #988) — 2026-12-04
- [DONE] crush — release 0.7.3 (chart bump 0.7.2→0.7.3; [Unreleased] curated by the landing PRs — the #967 follow-ups: kube:// discovery-kubeconfig resolution d3f83502, unusable current-remote errors 541c6af1, styled fatal errors 91901abe, init verification/write-confirm diagnosability ee0157b6/6af05a23 — cut into [0.7.3] in prepare PR #979 per ADR-0079 alongside the changelog-promote pipeline repair #980; annotated tag v0.7.3 + lightweight bouine-0.7.3 on main 821a0189's tree via #979, Release workflow published binaries + SBOM + cosign checksums, Docker Hub multi-arch image, GitHub Release) — 2026-12-02
- [DONE] crush — release 0.7.2 (chart bump 0.7.1→0.7.2; [Unreleased] curated by the landing PRs — #971 cluster-by-default admin reads rework d210a42d/40063683 et al., #972 init credential-step hardening eff6f780/22ea1709 et al.; annotated tag v0.7.2 + lightweight bouine-0.7.2 on main ff2507b7, Release workflow published 4-platform binaries + SBOM + cosign checksums, Docker Hub multi-arch image, GitHub Release; changelog-promote FAILED post-release — GITHUB_TOKEN is not permitted to create PRs ("GitHub Actions is not permitted to create or approve pull requests"), so [Unreleased] still carries 0.6.5–0.7.2 entries and the promote commits sit on the unmerged docs/changelog-* branches — repo settings must allow Actions-created PRs before a promote can land) — 2026-12-01
- [DONE] opencode — release 0.6.5 (chart bump 0.6.4→0.6.5, [Unreleased] curated by the landing PRs; annotated tag v0.6.5 + lightweight bouine-0.6.5 on main a3181129, pushed with main — Release workflow on v0.6.5 publishes 4-platform binaries + SBOM + cosign checksums, Docker Hub multi-arch image, GitHub Release, then changelog-promote cuts [Unreleased] into [0.6.5]; carried `cache.enabled: false` pool-route bypass 059a5b5d/ADR-0074, probe Connection: close 0f3d38ff #912, probe success-window gate 68f29e38 #914, ejected-target round-robin fallback 146c8b3a #914) — 2026-11-03
- [DONE] opencode — release 0.6.4 (changelog curation per the #858 precedent — #870 cookie_values entry moved out of the already-tagged [0.6.3], missing entries added for #884/#886/#894/#896, duplicated Changed heading merged — chart bump, release-prep PR #908 admin-merged, PGO capture legs run twice on the PR, annotated tag v0.6.4 on main 594e05a2; Release workflow published 4-platform binaries + SBOM + cosign checksums, Docker Hub multi-arch image Trivy-clean + cosign-signed, chart 0.6.4 on gh-pages; carried the fill-path perf bundle #907, connTracker lock-free + drain race fix #884, h1parser pipelined fast path + leftover fixes #886, sampling-first observability #894, fetch-slot timer pooling #896, caps raise #891, X-Cache-Source drop #889, absolute-URI precompute #883, variantMu snapshot fix #881, peer log drop #879, `swr_override` #878, `cookie_values` #870, templ 0.3.1100 #904, golang base bump #905, plus the in-release hedged-fetch template race fix (loser goroutine reading the caller's pool-recycled request; caught by the ubuntu CI race detector on the prep commit, present since the hedged fetch landed in September, regression-pinned by TestDoHedgedFetch_WinnerReturnsBeforeLoser)) — 2026-11-02
- [DONE] crush — release 0.6.3 (changelog curation + promotion, chart bump; carried the connection-limit observability + default cap raise #860/#876, the surrogate-ban classification fix #873/#871, the O(1) ban registration + 4096 cap #875/#874, the origin request-target/key parity fix #876/#847 (audit AUD-04), the passive origin-ejection 30s restore #859/#876, the cross-client leakage audit doc, and the quarantined poisoning regression tests) — 2026-10-29
- [DONE] crush — internal/cache, internal/storage, bench, docs — store-fill heap pressure cooker from the rc1 5krps pprof run (draft PR #900, ADR-0073): transfer exact-size fill-body ownership into the store via PutOwned instead of CloneForStorage re-copying it (480MB/84.7% inuse, 5.1GB churn/30m removed; slab mode still copies into slab memory, header maps stay deep-cloned, revalidation/peer/soft-purge keep the defensive clone), release the fetch-semaphore slot at origin-body-complete before the settle/store tail, pool the per-fill 32KiB tee/stream chunk; follow-ups #901 (GOGC experiment, declined for scope) and #902 (fetch-queue burst admission control); gates: race suite green, bench-gate exit 0 with Handler_CacheMiss_Cacheable 18→17 allocs (−24% B/op, −9.4% ns/op vs main), conformance 349/365 identical to main, integration green, linus-review pass clean (2 nits + 1 taste fixed) — 2026-11-02
- [DONE] crush — internal/cache, internal/config, cmd/bouine/cmd, bench, test/integration, docs — implement issue #870: `cache.key.cookie_values` cookie-VALUE variant keying (Cloudflare `cookie.include` parity; second synthetic Vary field x-bouine-cookie-values over the #768 machinery — effectiveVary/peer gates/flight identity/refresh replay — 4-name cap + presence/bypass/include_headers conflict validation, route_defaults merge, 3-node e2e, FuzzCookieValuesValue + parity-fuzzer extension, max_variants + privacy defensive pins, BenchmarkGate budgets 1/2/4 + zero-cost proof, ADR-0072, runbook 59, threat-model T53, changelog; gates: bench-gate exit 0 with every pre-existing budget held, conformance 349/365 identical to main, integration green except the pre-existing TestStrong_PeerServedStaleIsRevalidated flake which also fails on main, coverage 90.2% vs main 89.9%) — 2026-10-29
- [DONE] crush — release 0.6.2 (changelog curation + promotion, chart bump; carries the peer-served stale refresh fix #857/#866, the h1parser read-buffer alias fix, the miss-shedding fix #858, and the ADR-0071 config-derived Vary cold-path perf #869) — 2026-10-28
- [DONE] crush — release 0.6.1 (changelog curation + promotion, chart bump; urgent patch for the v0.6.0 SWR refresh-trigger regression observed in production 2026-10-28) — 2026-10-28
- [DONE] crush — release 0.6.0 (changelog curation + promotion, chart bump, direct minor bump per maintainer request) — 2026-10-26
- [DONE] crush — internal/cache, internal/observability, cmd/bouine/cmd, docs — fix the #838 long-tail regression on unstorable routes: unstorable-fill memo (ADR-0066 amendment #2 — a fill settling unstorable by explicit origin directive (no-store/private) memoizes the key for a bounded 5s window; subsequent anonymous cold include-free misses skip the fill flight and fetch their own immediately, removing the fill wait + release stagger on hot no-store/private routes while the stagger keeps guarding first-cold waves and transient errors; zero content-sharing change — every memoized request is a sequential request; metric bouine_fill_bypass_total; gates: lint clean on touched files, go test -race -short ./... green, bench-gate exit 0, conformance 349/365 unchanged, integration green) — 2026-10-26
- [DONE] crush — release 0.5.30 (changelog curation + promotion, chart bump) — 2026-10-21
- [DONE] crush — internal/cache, internal/config, pkg/header, cmd/bouine/cmd, docs — implement `cache.bypass_on_user_agent` per-route UA-conditioned cache bypass (issue #771: config field + validation, zero-alloc glob matcher, slow-path + fast-path gates, builder wiring, tests, ADR-0055, runbook 57, threat-model T52, changelog) — 2026-10-07
- [DONE] crush — release 0.5.26 (changelog curation + promotion, chart bump) — 2026-10-05
- [DONE] crush — release 0.5.25 (changelog curation + promotion, chart bump) — 2026-09-30
- [DONE] crush — release 0.5.24 (changelog curation + promotion, chart bump) — 2026-09-29
- [DONE] crush — release 0.5.23 (changelog curation + promotion, chart bump) — 2026-09-29
- [DONE] crush — internal/config, internal/cache, cmd/bouine/cmd, docs — implement `cache.key.include_headers` (issue #632: config field + validation, KeyPolicy include list folded into stored Vary via effectiveVary, tests, ADR-0046, docs) — 2026-09-17

- [DONE] crush — release 0.5.17 (changelog curation + promotion, chart bump) — 2026-09-11
- [DONE] crush — internal/cluster — peer retire hardening: race-safe retired-address semantics (retire until the Cluster un-retires on ring re-add; a stale-owner fetch can no longer mint a client for a dead address) + peer_fetch_queue_wait_seconds metric (production postmortem follow-up) (fix/peer-retire-race) — 2026-09-12
- [DONE] crush — internal/cluster — bound peer-fetch/put RPCs by PeerFetchTimeout + 200ms peer dial timeout (fix/peer-fetch-rpc-budget) — 2026-09-12
- [DONE] crush — internal/cluster — self-heal stale peer ring entries + peer-address failure breaker (fix/cluster-stale-peer-selfhealing) — 2026-09-11
- [DONE] crush — internal/storage — batch the ban snapshot rebuild (deferred compile on read, in-place list mutation) (perf/ban-snapshot-batch-rebuild) — 2026-09-11
- [DONE] crush — release 0.5.16 (changelog curation + promotion, chart bump) — 2026-09-10
- [DONE] crush — internal/storage — Option B: surrogate-key bans skip the eager scan (lazy-only, reaper reclaims) (follow-up to #660, PR #664) — 2026-09-10
- [DONE] crush — release 0.5.15 (changelog curation + promotion, chart bump) — 2026-09-10
- [DONE] crush — internal/storage, internal/cluster, internal/admin, cmd/bouine/cmd — invalidation CPU mitigation series: ban scan coalescing + literal fast-path (perf/ban-storm), batched invalidation delivery + seq dedup with ADR-0044 (perf/invalidation-batching), end-to-end /v1/purge/batch (perf/purge-batch, stacked) — 2026-09-09
- [DONE] crush — release 0.5.12 (changelog curation + promotion, chart bump) — 2026-09-08

- [DONE] crush — release 0.5.11 (changelog curation + promotion, chart bump) — 2026-09-08

- [DONE] crush — internal/origin, internal/config, cmd/bouine/cmd, deploy/helm — per-route origin timeout: route fetch_timeout authoritative (client ReadTimeout cap removed, pool response_header_timeout inherited as default, validation + tests + ADR-0043) — 2026-09-07

- [DONE] crush — internal/cache, internal/server/h1parser, internal/origin, pkg/header — SSE support: hinted dispatch, live unbuffered streaming, idle read/write deadlines, per-event flush, tests (ADR-0042) — 2026-09-03

- [DONE] crush — internal/observability, internal/cache, pkg/header — MISS-path batch 2: middleware byte classification, ToMap skip, non-interning SetEntryRaw, sharded singleflight, cacheKey logging gate (PR pending) — 2026-08-29

- [DONE] crush — internal/cache (miss-path fetch), internal/origin (PoolFastClient) — MISS-path alloc reduction: SwapBody body ownership + deadline-based fetch timeout (PR #556) — 2026-08-29

- [DONE] crush — pre-flight — phase 1 prep (config, supervised, tlsutil, metrics, pkg/api, integration skeleton, ADRs 0002-0005) — 2026-05-19
- [DONE] crush — repo-bootstrap — phase 0 scaffolding (toolchain, hooks, Cobra entry, Fiber `/healthz`) — 2026-05-19

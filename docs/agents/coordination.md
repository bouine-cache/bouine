# Agent coordination notes

Per `AGENTS.md §15`, cross-package changes require posting a
coordination note here and waiting for acknowledgement (or 24 hours,
whichever comes first).

Format (newest at the top):

```markdown
## YYYY-MM-DD — short title — agent-id

**Scope**: which packages / files are affected.
**Reason**: why this is cross-package (interface change, shared type,
config schema, etc.).
**Acknowledged by**: list of agent-ids that have seen this.
**Resolved**: YYYY-MM-DD (when conflict closed).
```

---

_(empty — phase 0)_

## Work queue

Claims live here (per AGENTS.md §15, newest at the top):

```markdown
- [STATUS] agent-id — packages — task — started: YYYY-MM-DD HH:MM UTC — ETA: …
```

`STATUS` is one of: `WIP`, `BLOCKED`, `DONE`, `ABANDONED`. When you
finish a claim, move it to **Recently completed** below; entries older
than 30 days may be pruned.

### Active claims


- [WIP] crush — release 0.7.6 patch (chart bump 0.7.5→0.7.6; scripts/changelog-fragments.py assemble folded the three fragments on main before the cut — background refresh/revalidation no longer holds a foreground fetch slot, peer puts above the admin 1 MiB body cap are delivered, Go toolchain 1.27.5 — cut into [0.7.6] in this PR per ADR-0079, with the release-prepare PGO capture refreshing default.pgo; annotated tag v0.7.6 + lightweight bouine-0.7.6 pending the merge) — started: 2026-12-14 — ETA: same day
- [WIP] crush — internal/cache, internal/origin, docs — fill flights: collapse anonymous cold include-free misses via the store (ADR-0066, follower never receives leader bytes, sequential-equivalence proof suite, burst benchmarks) + client-state safety (ADR-0067: Set-Cookie/Set-Login never handed to a second caller in-flight or stored unstripped) + #837/#838/#839: stagger released fill waves (unstorable fills released all followers to synchronized own-fetch bursts; ADR-0066 amendment + synctest regression pin) and success-window the passive 5xx ejection streak (a 5xx response counts only once the target's successful fetches stopped for 5s; ADR-0051 amendment, runbook 54, regression pins) — started: 2026-10-23 — ETA: same day
- [DONE] crush — internal/storage, internal/cache, internal/admin, pkg/bouineapi, cmd/bouine/cmd — implement issue #814: `bouine explain <url>` + `GET /v1/explain` (extends the Probe surface with freshness windows and Cache-Control, lazy-ban descriptors, variant-index enumeration, freshness lifecycle bar + TTY ease-in, SDK + CLI; bench-gate/conformance/integration gates) — started: 2026-10-25 — ETA: same day
- [WIP] opencode — internal/storage — rebase + slim #745 onto main: unset-`created_at` bans permanently poison later fills (exemptAfter normalization + opaque-walk `subjectTo` gate; cluster callback-race half already landed in c671699c and is dropped) — started: 2026-10-15 06:43 UTC — ETA: same day
- [WIP] crush — internal/cache, internal/config, pkg/header, cmd/bouine/cmd, docs — implement `cache.bypass_on_cookie` per-route cookie bypass (#762: slow path + fast path + builder wiring, tests, ADR-0054, runbook 56, changelog) — started: 2026-10-04 — ETA: same day
- [WIP] opencode — internal/cluster — table-driven invalidation wire path (encode/decode frame helpers, generic broadcast fan-out, peer-handler factory; CCC-18/#591) — started: 2026-09-24 — ETA: same day

### Recently completed

- [DONE] crush — release 0.7.5 (chart bump 0.7.4→0.7.5; [Unreleased] written by hand by the landing PRs, which predate ADR-0080: partial Cloudflare ban propagation #983, data-plane write propagation to the CDN edge #986, POST-response storage gate and crash fix #987, request body cap and read deadline #988, a stored 206 served only to a matching Range #989 — scripts/changelog-fragments.py assemble folded the two fragments on main (cluster boot push-pull crash #994, admin deadline-timer race #996) before the cut; cut into [0.7.5] in prepare PR #991 per ADR-0079; annotated tag v0.7.5 + lightweight bouine-0.7.5, Release workflow published binaries + SBOM + cosign checksums, multi-arch image, GitHub Release v0.7.5) — 2026-12-05

- [DONE] crush — .github/workflows, .pre-commit-config.yaml, Makefile, bench/pgo, bench/loadtest/scenarios, AGENTS.md, CONTRIBUTING.md, docs/decisions — PR CI latency: the CI prek job stops re-running the short Go tests (ADR-0081); the release-prepare PGO capture drops its host build, its Actions cache save and 210 s of the mixed leg (ADR-0060 amendment, which also records that the §3.6 script now honors `DURATION`, so the load legs of §5.6.a and §5.6.b run 90 s and 120 s instead of 300 s); the test job prints the fill level of the shared Go build cache volume — 2026-12-05

- [DONE] crush — release 0.7.4 (chart bump 0.7.3→0.7.4; [Unreleased] changelog self-curated by the landing PR — the stored Content-Type preservation across 304 revalidation fix 821a0189 — cut into [0.7.4] in prepare PR #982 per ADR-0079; annotated tag v0.7.4 + lightweight bouine-0.7.4, Release workflow run succeeded, GitHub Release v0.7.4 published) — 2026-12-03

- [DONE] crush — scripts, .github/workflows, .pre-commit-config.yaml, AGENTS.md, CONTRIBUTING.md, docs/decisions — changelog fragments: one release-note file per PR under `changelog.d/`, checked by CI and the pre-push hook, assembled by the release-prepare PR before the cut (ADR-0080) — 2026-12-05

- [DONE] crush — internal/cache, internal/server, internal/server/h1parser, internal/config, pkg/header, cmd/bouine/cmd — cache hardening from the cross-client response leakage audit, three PRs: a stored 206 is never served to a request that did not ask for it (#849, PR #989), POST-response storage gated on RFC 7231 §9.3.3 (PR #987, which also fixes a process crash on an unparseable request target), request body cap and read deadline on the H1 fast path (T30, PR #988) — 2026-12-04

- [DONE] crush — release 0.7.3 (chart bump 0.7.2→0.7.3; [Unreleased] curated by the landing PRs — the #967 follow-ups: kube:// discovery-kubeconfig resolution d3f83502, unusable current-remote errors 541c6af1, styled fatal errors 91901abe, init verification/write-confirm diagnosability ee0157b6/6af05a23 — cut into [0.7.3] in prepare PR #979 per ADR-0079 alongside the changelog-promote pipeline repair #980; annotated tag v0.7.3 + lightweight bouine-0.7.3 on main 821a0189's tree via #979, Release workflow published binaries + SBOM + cosign checksums, Docker Hub multi-arch image, GitHub Release) — 2026-12-02

- [DONE] crush — release 0.7.2 (chart bump 0.7.1→0.7.2; [Unreleased] curated by the landing PRs — #971 cluster-by-default admin reads rework d210a42d/40063683 et al., #972 init credential-step hardening eff6f780/22ea1709 et al.; annotated tag v0.7.2 + lightweight bouine-0.7.2 on main ff2507b7, Release workflow published 4-platform binaries + SBOM + cosign checksums, Docker Hub multi-arch image, GitHub Release; changelog-promote FAILED post-release — GITHUB_TOKEN is not permitted to create PRs ("GitHub Actions is not permitted to create or approve pull requests"), so [Unreleased] still carries 0.6.5–0.7.2 entries and the promote commits sit on the unmerged docs/changelog-* branches — repo settings must allow Actions-created PRs before a promote can land) — 2026-12-01

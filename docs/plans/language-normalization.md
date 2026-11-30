# Plan: Vary value normalization for `Accept-Language` (language normalization)

Status: Draft (revision 2 — rewritten after verification of the origin's
actual resolution semantics and the real `backmarket.markets` data; the
hand-written market table from revision 1 was wrong and is withdrawn)
Date: 2026-09-26
Scope: a **generic**, per-route Vary-value normalizer for bouine. bouine is
an open-source cache for all users; the feature ships no BackMarket-specific
fields — BackMarket's market/language mapping lives in a config example,
generated from the origin's own library data, and is validated by the
differential test before enabling.
Depends on: ADR-0046 (`include_headers` union into Vary), ADR-0030 (128-bit
key), ADR-0049 (purge event VaryKey metadata), ADR-0021/0022 (refresh gates)
Related: `docs/plans/refresh-before-expiry.md`, `docs/plans/refresh-prioritization.md`

---

## 1. Problem statement

product-page (the BFF behind bouine's `/product-page/` route in prod-eu)
puts `Vary: Accept-Language, BM-Market` on **every** response
(`product_page/app.py:18-30`, registered `:52`). bouine unions the
response's `Vary` into the variant key and hashes the **raw request header
value** (`internal/cache/vary.go:96-168`). One URL therefore gets one
stored variant per distinct raw `Accept-Language` string.

The origin does not work that way. product-page resolves the header into a
tiny finite locale set through a **two-step** pipeline:

- Step 1 (chassis): `get_language_from_accept_language_header`
  (`backmarket/chassis/language/accept_language.py`) parses the header
  q-descending and returns the first tag that fuzzy-matches the **global**
  supported-locale list (19 locales, `chassis/language/settings.py`),
  via `langcodes.closest_supported_match`: `fr-CA → fr-BE`, `en → en-US`,
  `de → de-DE`, `pt → pt-PT`. If nothing matches: the global default
  (`en-US`). No header at all: the global default.
- Step 2 (product-page, flag `rollout.product_page.enable_localized_markets`):
  the step-1 locale is checked against the **market's** languages
  (`_language_is_valid_for_market`, `dependencies.py:129-130`); if not a
  member, the **market default** is used (`:92-96`).

Consequences, verified empirically (scripts in §6.2):

```
FR + 'de-DE'                    -> fr-FR     (step-2 fallback: de-DE not in FR)
FR + 'fr-CA'                    -> fr-FR     (step-1 fr-BE, not in FR, → default)
US + 'es;q=0.9, es-US;q=0.8'    -> en-US     (step-1 es→es-ES, not in US, → default)
BE + 'nl'                       -> fr-BE     (step-1 nl→nl-NL, not in BE, → default)
AT + 'de-DE'                    -> de-AT     (step-1 de-DE, not in AT, → default)
GB + 'en'                       -> en-GB     (step-1 en→en-US, not in GB, → default)
```

So `fr-FR`, `fr-fr`, `fr`, `fr-CA`, `fr-FR,en-US;q=0.8` and a dozen
browser-produced oddities all render the **same bytes** for a given market,
yet occupy **separate cache entries**. Each variant is populated
independently, so a URL whose per-locale traffic is split across N raw
header values has each fragment populated N times less often than the
merged stream would be.

### Measured impact (prod, 2026-09-26)

| | served from cache | hot store | pod mem peak (7d) |
|---|---|---|---|
| product-page **eu** | **29.0%** | 100% of 18GiB, 2.75M entries/pod | 26.5GiB |
| product-page us | 49.9% | 14% of 18GiB | 3.3GiB |
| product-page ap | 46.4% | 4% of 18GiB | 1.1GiB |

prod-eu runs its hot store pinned at its budget; the other two prods sit
almost empty. us/ap reaching ~50% while holding ~14%/4% of their budget
shows the eu gap is not a TTL or config problem.

## 2. Why this is not just "strip the q-value"

`internal/cache/key.go:443-455` (`normaliseListHeader`) already sorts
comma-separated tokens for `accept-language`/`accept-encoding`/`accept`/
`accept-charset`. That collapses `"fr-FR, en-US"` vs `"en-US, fr-FR"` and
nothing else. It does **not** collapse case, subtags, quality factors, or
invalid values — which is where the cardinality actually lives.

### 2.1 Pre-existing bug: the two hash constructions disagree

The variant key is computed in **six** places kept in lockstep by parity
tests (ADR-0046 §Context). Two are reachable on the product-page path:

- `variantKeyCore` / `normalizeHeaderValue` (`vary.go:96-168`, `:208-222`)
  — the hot-store lookup and **store** key, `VariantKey*` (store path:
  `handler.go:2243`, lookup path: `handler.go:1452`).
- `BuildVaryKey` / `buildVaryKeyInto` (`key.go:388-455`) — the stored
  `Object.VaryKey` written at object build (`handler.go:3098`) and
  re-derived by the peer variant gate (`servePeerHit`, `handler.go:1329-1331`;
  `fastpath.go:333`).

They differ on **single-token** values: `normalizeHeaderValue` lowercases
unconditionally, `buildVaryKeyInto` only normalises when the value contains
a comma. Verified empirically with a throwaway probe:

```
value="FR-FR"         variantKey=…2ca d724   BuildVaryKey=ac42304cef7f2fca
value="fr-fr"         variantKey=…2cad724    BuildVaryKey=54c4ea3522cad724
value="fr-FR, en-GB"  variantKey=…b0083e59   BuildVaryKey=e66d5b6d71dc4b6a
value="en-GB, fr-FR"  variantKey=…b0083e59   BuildVaryKey=e66d5b6d71dc4b6a   ← agrees
```

Two consequences:

1. **Store-side case variants already collapse.** The store key is
   `VariantKey`, which lowercases single tokens — so `FR-FR` and `fr-fr`
   share one store entry. The raw-header cardinality that remains on the
   store path is only what survives lowercase: q-factors, subtags
   (`fr-CA` vs `fr-FR`), and different-but-equivalent resolved locales.
   This narrows §5's collapse factor: case is free, subtags and fallbacks
   are not.
2. **The peer gate is where the damage is.** `Object.VaryKey` is computed
   by `BuildVaryKey` and compared by `servePeerHit`/`fastpath.go:333`.
   The case divergence makes the peer gate reject legitimate hits whose
   single-token value differs in case from the owner's stored
   `VaryKey`. In strong-mode clustering (prod runs `mode: "strong"`),
   ~2/3 of miss fetches at 3 replicas are peer fetches, and **every peer
   hit passes this gate** — the mismatch metric
   (`bouine_cluster_peer_fetch_variant_mismatch_total`, counter exists at
   `internal/cluster/metrics.go:108-112`) shows **no data in prod-eu**,
   i.e. no observable damage today, but the divergence is a latent
   trap the normalizer must not widen. Note the metric counts gate
   **rejections**, not wrong-body events (the gate fails safe); a
   sustained non-zero rate indicates a mixed-version fleet.

**This must be fixed first.** Any normalization added to one path and not
the other widens the same hole, and the parity test
(`internal/cache/fastpath_test.go:2003`) must be extended to cover
normalization cases.

## 2.5 What bouine must NOT do: ship BackMarket-shaped rules

bouine is an open-source cache. The feature must work for any origin that
fuzzy-resolves `Accept-Language`. Therefore:

- No `market_header` / `markets:` / `default` per-market tables in the core
  config schema. BackMarket's market/language mapping is **data**, not
  schema: it is generated from the origin's own library
  (`backmarket.markets`, see §6.2) and lives in the deployment repo
  (bouine-config), not the chart or the binary.
- No BackMarket header names baked in. `BM-Market` appears only as an
  example value in docs/examples, exactly as `include_headers` treats
  origin-specific headers (ADR-0046).
- The generic mechanism must be expressive enough to express the origin's
  semantics: two-step resolution (global fuzzy match → market membership →
  market default). See §3.2 — the revision-1 design could **not** express
  step 1 and would have produced wrong bodies.

## 3. Design

### 3.1 Where it hooks in

Normalization belongs inside the value read, i.e. exactly where
`normalizeHeaderValue` / `buildVaryKeyInto` currently transform the value.
Both must call one shared normalizer so the six sites stay in lockstep:

```
KeyPolicy.VaryNormalizers map[string]*VaryNormalizer   // keyed by lowercase header
                                                       // nil/absent ⇒ today's behaviour
func (n *VaryNormalizer) Normalize(value string) string
```

`shouldStripParam`-style: allocated once at handler construction, read-only
on the hot path, zero-alloc for the collapsed case (nil map ⇒ passthrough,
preserving the current alloc budget).

The normalizer receives the **raw header value only** — not the whole
request. A rule cannot depend on other headers (no market-context
resolution), because:

1. the shared normalizer is called from six sites with different
   request-representation types (ADR-0046 §Context);
2. a rule that depends on a second header's value reintroduces the
   cross-variant body-swap hazard the peer gates exist to prevent.

### 3.2 Rule shape: two generic rule types

Two generic rule types cover the space. Neither is BackMarket-specific.

**Type 1 — `accept-language` canonicalization (RFC 9110 §12.5.4 compliant).**

```yaml
vary_normalize:
  accept-language:
    mode: canonicalize     # RFC 9110 §12.5.4: parse, q-sort, drop q, keep order
```

Semantics: parse the value as an `Accept-Language` list; sort by q (stable
sort, descending); drop quality factors and whitespace; lowercase tokens;
emit the ordered comma-joined tag list. `*` and malformed tokens pass
through untouched (not hashed into the key) — they are not collapsible
safely.
- `en-US, fr;q=0.8` → `en-us, fr`
- `fr-FR, en-US` ≡ `en-US, fr-FR` (already true today for the list case)
- `FR-FR` ≡ `fr-fr` (already true today on the store path; after §2.1's
  fix, true on the peer gate path too)
- `fr-CA` stays `fr-CA` — canonicalization does **not** fuzzy-match. That is
  the whole safety boundary: it collapses only what RFC 9110 says are
  semantically identical lists.

**Type 2 — operator-declared resolution map (origin-mirroring).**

For origins that fuzzy-resolve (product-page), a value-only rule is not
enough: `fr-CA` must collapse to the market's rendered locale, and the
rendered locale depends on another header (the market). Since the
normalizer cannot depend on other headers (§3.1), the operator declares
the **mapping table** up front:

```yaml
vary_normalize:
  accept-language:
    mode: resolve
    # The header whose value selects which resolution table applies.
    # Generic field name; the value is the operator's own header.
    selector_header: <any single request header>   # e.g. BM-Market at BackMarket
    # What to do when the selector is absent or has no table.
    # "passthrough" is the safe default: no normalization, key stays raw.
    on_unknown_selector: passthrough
    tables:
      FR:
        entries:            # raw-ish patterns → resolved key
          - match: fr-FR     # exact match after canonicalize
            to: fr-FR
          - match: fr        # bare language tag
            to: fr-FR
          - match: fr-CA     # fuzzy-matched subtag family
            to: fr-FR
          - match: "*|fr"    # list patterns: any position counts
            to: fr-FR
        default: fr-FR       # value used when no entry matches
      US:
        entries: ...
        default: en-US
```

The `to` values must be canonicalized in the same way as the header
(`standardize_tag`-equivalent); the `to` value set per table must be closed
(only values that appear in `entries[].to` or `default`).

The **operator** derives the tables from the origin's own resolution
logic. For BackMarket, that is generated from `backmarket.markets` +
the chassis `closest_supported_match` behavior (§6.2); for any other
origin, from its i18n library. bouine never hardcodes them.

**Why two types and not one?** Type 1 is safe by construction (collapses
only RFC-identical lists); Type 2 is safe only if the table mirrors the
origin — hence the validation gates (§3.4) and differential test (§6.2).
Keeping them separate keeps the safe default truly safe.

### 3.3 Two-step resolution is the crux (and what revision 1 got wrong)

The origin resolves in two steps. The rule must mirror both, or it serves
wrong bodies:

- A table that only checks market membership (revision 1's §3.2) would map
  `US + es` to the US default `en-US`. Correct for the origin's step 2 —
  but the origin's step 1 first resolves `es` to `es-ES` (global fuzzy), and
  `es-ES` is not a US language, so the body is indeed `en-US`. It happens
  to be right in this case. But `US + fr-CA`: step 1 gives `fr-BE`, not a US
  language, default `en-US`. A membership-only table that maps `fr` →
  `en-US` would be right, but one that maps `fr` → `fr-FR` would be wrong
  for the US table — because step 1's global fuzzy match can land on a
  locale **outside** the market's set, and step 2 then falls to default.
  The table's job is to encode the composition of both steps.

So the generated table for BackMarket must be: for each market, for each
raw tag pattern observed in traffic (from Phase 0 instrumentation), record
the final resolved locale (from the origin's differential test, §6.2). It
is an **input → output** mapping, not a per-market language list.

**How BackMarket's table is generated (BackMarket side, not bouine):**
- Phase 0 (§6.1) captures raw header values from prod traffic.
- The generation script (in bouine-config or a tool) replays each observed
  header against the origin's two-step logic (chassis `closest_supported_match`
  over the **global** list + market membership + market default) and emits
  the `tables:` YAML.
- The differential test (§6.2) replays the same corpus against the generated
  table and asserts the table produces the origin's output for every case.
- When the origin's language set changes (e.g. `MARKETS_ES_US_ENABLED`
  flips), the table must be regenerated and re-differentially-tested before
  shipping.

### 3.4 Validation (strict YAML must reject)

- The rule header name must be a lowercase token; it must appear in the
  route's effective Vary (its own `include_headers` union) or the config
  is rejected (fail-closed).
- `selector_header` must be a token; reject `*`; reject overlap with
  `exclude_headers`.
- In `mode: resolve`, `default` is required per table; entries' `match`
  patterns must be canonicalized the same way the header will be; `to`
  values must be members of the table's declared output set.
- Rule set must be byte-identical across nodes (same hazard class as
  `exclude_headers`/`include_headers`, ADR-0046 §Risks — the gates fail
  safe, but inconsistent config means every peer hit fails).

### 3.5 Instrumentation (Phase 0)

Ship two route-level signals that cannot affect keys:
`bouine_vary_distinct_values{route,header}` — cardinality of distinct raw
values seen per window — plus, once Phase 1 exists,
`bouine_vary_normalize_collapse_total{route}` counting requests whose
normalized value differs from raw.

Also add a `reason` label to `bouine_hot_store_evictions_total`
(`expired` | `overshoot` | `ban`) so §5.2's capacity arithmetic stops
resting on an aggregate that mixes three different events. This is cheap,
zero-risk, and is the deciding input.

## 4. Correctness traps

Ranked. The first one is the design's sharp edge.

### 4.1 A wrong mapping is a **wrong-body** bug, not a miss

Every other bug in this area fails safe by rejecting the variant gate
(failed hit, correct bytes). A normalization rule fails **unsafe**:
collapsing two values that the origin renders differently serves user A's
locale to user B. A fallback (`default`) applied with the wrong market
context — or applied when the market is unknown — is exactly that bug.

Two hard requirements follow:
- `default` is applied **only** when the selector's table is known and the
  declared output set is an exact mirror of the origin's rendering for
  that selector value.
- Unknown/absent selector ⇒ `passthrough`, never a fallback.

Mitigation: ship the rule **disabled by default**, require an explicit
`on_unknown_selector: passthrough` (or `reject`) at validation, and gate
rollout on the differential test in §6.2.

### 4.2 A rule that depends on two headers needs a composite key

The normalizer only sees the raw value. If the origin renders differently
for different selector values, a single normalization rule cannot be
correct for all selectors. The resolution: **each selector value gets its
own table**, so the variant key effectively becomes selector × normalized
language. The variant key already includes the selector header (it is in
`include_headers`/`Vary`), so the selector's dimension is preserved
exactly; normalization shrinks the language dimension within each
selector slice. This is safe *only if* the selector header stays in the
key. Validation must enforce: **a `resolve` rule's selector header must
also be in the route's effective Vary** (its `include_headers`), otherwise
wrong bodies across selectors. (Note: bouine currently requires
`include_headers` entries to be a single token; the selector must be
listed explicitly.)

### 4.3 Six hash sites + peer gate must agree

`VariantKey`, `VariantKeyFast`, `variantKeyCore`, `VariantKeyFromRaw`,
`variantKeySlow`, `BuildVaryKey`, and the inline fastpath copy
(`fastpath.go:150`, `VariantKeyFromRaw` on the `RawRequest` view). Fix the
§2.1 divergence in the same change (or before it), and extend
`TestPeerVaryGateHeaderParity` + `vary_test.go` parity cases to include
normalized values across all representations (`header.Map`,
`*fasthttp.RequestHeader`, `*api.RawRequest`).

### 4.3b The parity contract is equivalence classes, not byte equality

`BuildVaryKey` hashes `field=value;` pairs into a hex string, while
`VariantKey*` hashes the same conceptual input into a 64-bit
`primary.WithVary(hash)`. These are **intended** to differ — they serve
different comparisons. The parity contract is not "same hash", it is
"**same collapse/equivalence classes**": two requests that the origin
renders identically must produce the same variant key on both paths, and
two the origin renders differently must produce different keys on both
paths. The probe results show both paths respect list-sorting (same
collapse class for multi-token values), and single-token case collapse is
store-side-only today. The parity tests must pin this equivalence-class
contract, not byte equality.

The H1 fast path's derivation (`fastpath.go:150`, reading `RawRequest`
parsed by h1parser) is the seventh site. The
`TestPeerVaryGateHeaderParity` contract — that both parsers agree for
`BuildVaryKey` purposes — is what makes the slow path's gate-rejection
skip sound (`api.RawRequest.OwnerGateReject`). The normalizer must be
applied identically on this path as on the `fastpath.go:333` one, or the
`OwnerGateReject` skip becomes unsound: the fast path would skip a gate
check whose re-computation would have rejected.

### 4.4 Cold start / config change vs stored variants

Changing a rule does not re-key stored objects: entries stored under the old
union keep their key until TTL or purge (same as `include_headers`,
ADR-0046 §Risks). Expect one TTL of dual population after a rollout.
Because it also means old and new keys coexist, the rollout must be
uniform across pods and ideally preceded by a `/v1/ban` on the route's
host to reclaim.

### 4.5 Ban/purge still works

Purging a URL purges all its variants, so normalization does not weaken
`cache-lifecycle` surrogate bans (`isSurrogateOnlyBan`,
`internal/storage/hot.go:856`). `Object.VaryKey` (purge metadata,
ADR-0044) is computed by `BuildVaryKey`, so fixing §2.1 keeps purge
metadata coherent with the stored key.

### 4.6 `q=0` means "not acceptable"

RFC 9110 §12.5.4: `q=0` excludes a language. `fr-FR;q=0, en-GB` must
resolve to `en-GB`, not `fr-FR`. The canonicalize mode must drop q=0 tags
from the key input; the resolve mode's table generation must encode the
same behavior. The generation script must replay the origin's own
parser (chassis `_parse_accept_lang_header`) verbatim — including its
stable q-sort and 500-char cap — rather than re-implementing parsing
from scratch, so the table mirrors exactly that iteration order.

### 4.7 Origin behavior changes ⇒ table invalid

The table mirrors a snapshot of origin behavior. `MARKETS_ES_US_ENABLED`
flip, new market launch, or chassis language-list change all silently
invalidate it. Table staleness is the operational risk of Type 2. It is
detected by the differential test (§6.2), which should be a scheduled CI
job against preprod (where the es-US table differs), plus a prod
corpus-replay when origin behavior is expected to change.

### 4.8 Resolve mode's `default` is the highest-leverage but riskiest collapse

Per §5's estimate, the fallback dimension is the dominant term in the
collapse factor k (most raw values fall to the market default). It is
also the wrong-body vector (§4.1). Recommendation: enable `resolve` mode
**only on preprod first**, run the differential test as a scheduled job,
then prod.

### 4.9 The origin's flag can be OFF (legacy mode)

`rollout.product_page.enable_localized_markets` is a feature flag. With the
flag off, the origin uses the legacy path: market is derived from
**language** alone (`Markets.by_language(accept_language)`, with fuzzy
match, `dependencies.py:68-76`), and there is no BM-Market dimension at
all. A table generated for flag-on behavior applied to flag-off traffic
would be **wrong**. The rollout plan must verify the flag state before
enabling, and the table must ship with the flag on, or must handle the
no-BM-Market case via `on_unknown_selector: passthrough`.

## 5. Estimate — product-page, prod-eu

Two independent mechanisms; keep them and their assumptions separate.

### 5.1 Mechanism A — variant population probability (the real one)

Normalization does **not** reduce the number of distinct resolved
(product, market, locale) pages. It merges the N raw-header fragments of one
resolved page onto a single shared entry, so that page's entry is populated
by the *union* of its traffic instead of single-source fragmentation.

Model: per (URL, market), total rate λ over the TTL window T, split across
N raw header values. Without normalization a request using value i hits with
probability ≈ `1 - e^(-λT/N)`; with normalization ≈ `1 - e^(-λT)`.

Gain is therefore:
- **0** for very popular URLs (`λT ≫ N` — already fully covered),
- **0** for never-requested URLs,
- **maximal in the core-middle tail**, which is where most of a product
  catalogue lives.

This mechanism is independent of memory: it helps even a cache that never
evicts. That matters, because §5.3 shows the memory increase and this
feature both relieve capacity.

### 5.2 Mechanism B — capacity and churn

Merging fragments shrinks the stored working set by roughly the collapse
factor k, which matters on a store pinned at 100% of 18GiB, 2.75M entries/pod.

**Measurement caveat that changes the arithmetic.** The metric in hand,
`bouine_hot_store_evictions_total`, is a single undifferentiated counter:
`stats.evictions` is incremented for SIEVE overshoot (`hot.go:594`, `:727`),
TTL expiry by the reaper (`:690`), and ban reclamation (`:532`, `:893`), but
the Prometheus counter carries no `reason` label
(`internal/observability/dataplane.go:169-172`). The `evictReason` taxonomy
exists internally (`hot.go:253-259`) and is only used to route the
`OnEvict`/`OnEvictDemoted` callbacks — it never reaches metrics.

So the observed ~155/s is **fills + expires + bans**, not a capacity
eviction rate, and it must not be used directly as "entries lost per
second". The `reason` label is worth adding as part of Phase 0 (§3.5); with
it, §5.2's capacity arithmetic stops being inference.

What the current metrics do establish — hot store at 100% of its budget,
~9.5M entries across the fleet and 2.75M entries/pod — is that the store is
capacity-bound and its budget, not its TTL, sets retention. A 30%
reduction in entries (k=1.4) is a 30% increase in retention time; the exact
crossover with the 12h TTL needs the `reason` split to pin down.

### 5.3 Overlap with the config change and the memory rebalance (PR #260)

Two other in-flight changes also relieve capacity:

1. The **prod-eu hot store rebalance** (18→22GiB, PR #260) raises capacity
   ~22%, which relieves the same constraint Mechanism B targets.
2. **Any** origin-side language normalization (sending a canonical
   `Accept-Language` upstream) achieves Mechanism A without any bouine
   change.

The residual value of bouine normalization after those two is Mechanism A's
population effect (memory-independent), plus memory efficiency (the same
working set in fewer entries — the ability to revert part of the 22GiB
increase or hold a longer TTL), plus less churn at the 100% boundary.

### 5.4 The number — with the corrected mechanism

`k` (raw headers per resolved locale per market) is unmeasured today —
see §3.5. One correction to the revision-1 model: single-token case
variants (`FR-FR` vs `fr-fr`) **already collapse on the store path** (§2.1
consequence 1), so the effective k is the number of raw values surviving
lowercase: q-factors, subtags, and distinct resolved locales. This shrinks
the revision-1 estimate. Presenting as a function of the corrected k:

| collapse factor k | est. hit-ratio delta (prod-eu product-page) | origin fetches |
|---|---|---|
| 1.5 (conservative) | **+3 to +5 pts** (29% → 32-34%) | −5 to −8% |
| 2 (central) | **+5 to +8 pts** (29% → 36-37%) | −8 to −12% |
| 3 (optimistic) | **+9 to +14 pts** (29% → 38-43%) | −13 to −20% |

**Central estimate: +5 to +8 points, 29% → ~36%, ≈ −10% origin fetches.**
Range **+3 to +14 points**. Confidence: medium-low on the magnitude,
medium-high on the mechanism. The sign is solid, the magnitude hinges on k,
which is unmeasured — the corrected store-side collapse reduces the upside
of the revision-1 estimate by roughly one notch, and the Phase 0 counter
makes it measurable.

At prod-eu's ~169 product-page MISS/s, the central case is ≈ **17 fewer
origin fetches/s**, and proportionally less load on the origin's own Redis
and its 10-15min TTL repositories (`b2c_offers`, buyback) that otherwise
drag the whole page back to the origin path.

### 5.5 Estimate confidence and falsifiability

- **Falsifiable**: Phase 0's `bouine_vary_distinct_values` turns k into a
  measured number after one hour of traffic. If k < 1.5, the feature is
  not worth building (§5.4's floor case).
- **The ceiling for this route**: us reaches 49.9% while holding 14% of
  its budget, which is at least suggestive that ~50% is a
  population/TTL-bound ceiling for this route rather than a capacity one.
- **Confidence**: medium on the mechanism and sign; low-to-medium on the
  magnitude. The magnitude hinges on the unmeasured k. I did not find
  logged Accept-Language data anywhere (Loki access is denied, no
  per-request logs with headers in Prom, no trace attributes for headers
  in bouine or product-page). **The estimate is a model, not a
  measurement** — and Phase 0 exists precisely to make it measurable
  before committing to build.

## 6. Instrumentation, verification, rollback

### 6.1 Phase 0 — measure k before building

Ship two route-level signals that cannot affect keys:
`bouine_vary_distinct_values{route,header}` — cardinality of distinct raw
values seen per window — plus, once Phase 1 exists,
`bouine_vary_normalize_collapse_total{route}` counting requests whose
normalized value differs from raw. One hour of traffic bounds k directly
and turns §5.4 into a measured number.

Also add a `reason` label to `bouine_hot_store_evictions_total`
(`expired` | `overshoot` | `ban`), as called for in §3.5.

### 6.2 Differential test — the gate for enabling

In-process: run identical requests through a bouine with and without the
rule and assert byte-identical bodies for every value the rule collapses,
over a corpus harvested in Phase 0. This is the control for §4.1.

Corpus sources (BackMarket side):
- Phase 0's `bouine_vary_distinct_values` histograms (raw values).
- The origin's own test suite already encodes equivalence classes:
  `product_page/tests/unit/apis/product/test_get_product_by_id.py:1160`
  pins `("FR-FR", "FR"), ("fr-fr", "FR"), ("fr-FR, en-ES;q=0.66", "FR"),
  ("en-ES;q=0.4, fr-FR;q=0.6", "FR")` → same body. These are the
  equivalence classes the generated table must reproduce.

Prod canary: enable on a subset of pods via a per-pod config, compare
`X-Cache` and body hashes for the origin's own equivalence classes.

### 6.3 Rollback

The rule is pure config: revert and `/v1/ban` the route's host to reclaim
dual-populated entries. No data migration.

## 7. Rollout

1. **Fix §2.1** (two hash constructions diverge) + extend the parity tests.
   Independent bug fix; ship alone, benefits the peer gate immediately.
2. **Phase 0 instrumentation** (§3.5) → measure k. If k < 1.5, stop.
3. **Phase 1**: `vary_normalize` plumbing + validation + `canonicalize`
   mode (Type 1). No behavior change until configured. Zero BackMarket
   data in core.
4. **Phase 2**: `resolve` mode (Type 2) + the BackMarket table, generated
   from the origin's own data, differentially tested (§6.2), then canary,
   then fleet. Ship the table in bouine-config, not bouine.
5. **Phase 3 (optional)**: re-evaluate the prod-eu hot store size once
   Mechanism B lands — the point of normalization is to need less of it.

## 8. Alternatives considered

- **Normalize in product-page instead** (send a canonical
  `Accept-Language` upstream, or drop it from `Vary` in favour of a
  normalized header). Cleanest owner-side fix, and worth raising with the
  product-page squad, but: it only helps bouine once deployed, gives no
  protection against other clients (front-office, mobile) sending raw
  headers, and loses the ability to keep raw/normalized dimensions
  explicit during migration. Complementary, not a substitute. It also
  achieves Mechanism A directly — see §5.3.
- **Key on the response's `Content-Language`.** Rejected: chassis sets it
  from `Accept-Language` alone, ignoring `BM-Market`
  (`accept_language.py`), so it disagrees with the body for exactly the
  fallback case that produces most of the duplication.
- **Fix it with more memory / longer TTL instead.** Does not address
  Mechanism A (§5.1), which is a population-probability effect, and the
  12h TTL is already near capacity at prod-eu.
- **Learned normalization** (observe `Accept-Language → Content-Language`
  on fills, apply empirically). Rejected for v1: `Content-Language` is not
  a sound key (it ignores the market), and a poisoned/unbounded mapping is
  a wrong-body vector. Revisit only if a reliable origin signal is added.
- **Key on the origin's flag state.** Not a bouine concern: the origin
  must send stable headers, and the table must be generated for the
  behavior it wants cached. §4.9's `on_unknown_selector: passthrough`
  handles the flag-off case without any bouine flag knowledge.

## 9. What was wrong in revision 1

For reviewers comparing drafts — the verification pass surfaced real
errors that changed the design and the numbers:

1. **The hand-written market table was wrong.** Revision 1 wrote
   `FR: {languages: [fr-FR, fr-BE], default: fr-FR}`. The real
   `backmarket.markets` data: FR has **one** language, `fr-FR`; fr-BE is
   BE's. Same for most markets — the table was largely fiction. The new
   design has no table in the core and a generated one in config (§3.2).
2. **The two-step origin resolution was missing.** Revision 1's rule
   checked market membership directly against the raw tag. The origin
   first fuzzy-matches globally (fr-CA → fr-BE, en → en-US), then checks
   market membership, then falls to the market default (§3.3). A
   membership-only table maps `US + fr-CA` wrong: step 1 resolves to
   fr-BE, which is not a US language, so the body is the US default —
   not `fr-FR`.
3. **The store-side case-collapse fact was missed.** Revision 1 assumed
   case variants (`FR-FR` vs `fr-fr`) were separate entries. The store
   path already lowercases single tokens (`vary.go:208-222`), so they
   share one entry; only the peer-gate `VaryKey` diverges. This shrinks
   the effective k and the estimate by ~one notch (§5.4) and re-scopes
   §2.1 from "cardinality bug" to "peer-gate latent trap".
4. **The estimate was revised down.** Revision 1's central case was
   k=3 → +9-14 pts. Corrected for the case-collapse, the central case is
   k=2 → **+5 to +8 pts**, range +3 to +14 (§5.4). Mechanism A's shape is
   unchanged; only the magnitude moved.
5. **The estimate's confidence was overstated.** §5.5 now states
   explicitly that the estimate is a model, not a measurement, and names
   the Phase 0 counter as the deciding input.
6. **BackMarket-shaped config was removed from the core.** Revision 1's
   §3.2 put `market_header`/`markets:` with a hand-written BackMarket
   table into bouine's config schema. The generic mechanism (§3.2) now
   ships two rule types with no origin-specific fields; BackMarket's
   mapping is generated data living in bouine-config.

#!/usr/bin/env bash
# bench/run.sh — Run the bouine benchmark suite.
#
# Usage:
#   bench/run.sh gate            # full gate: all BenchmarkGate_* benchmarks,
#                                # all rules + benchstat diff (make bench-gate)
#   bench/run.sh gate <shard>    # one shard of the gate (cache|platform) —
#                                # CI runs both concurrently on separate
#                                # runner pods
#   bench/run.sh check           # merge the shard outputs and enforce every
#                                # gate rule + the benchstat diff
#   bench/run.sh all             # run every benchmark in cache/storage/h1parser
#                                # (no gate checks)
#
# Tests are skipped via `-run='^$'` in both modes; unit tests run in their
# own CI gate (`make test`, `prek run --all-files`).
#
# Benchmark naming convention:
#   BenchmarkGate_*    Hot-path, alloc-budgeted, time-driven. Enforced in gate mode.
#   BenchmarkSingle_*  Single-shot, skips under time-driven benchtime. Never gated.
#   Benchmark*          Regular time-driven benchmarks. Run in `all` mode only.
#
# The `gate` mode is the CI/PR gate: it runs all BenchmarkGate_* benchmarks
# with count=5 and fails if any allocs/op budget is breached. It also fails
# if a BenchmarkGate_* benchmark ran but has no budget defined (drift), or
# if a budget is defined but the benchmark didn't run (stale budget).
#
# Sharding: CI runs `gate cache` and `gate platform` as parallel jobs
# (~200 s each instead of ~400 s in one job). Shard runs enforce rules 1
# and 3 for their own benchmarks; rule 2 (no stale budgets) only holds
# over the union of both shards, so shard runs skip it and `check` — run
# after both shards — merges current-<shard>.txt into current.txt and
# enforces all three rules plus the benchstat diff. `gate` without a
# shard stays the full unsharded suite.
#
# The `all` mode is for deep analysis: it runs the full -bench=. set with
# count=3 and performs no gate checks. BenchmarkSingle_* self-skip under
# time-driven benchtime so -bench=. is safe.
#
# All benchmarking modes write to bench/results/current.txt (shard runs
# to current-<shard>.txt; `check` merges them).
#
# Gate budgets (allocs/op, keyed by the suffix after BenchmarkGate_):
#   Evaluate_Hit:                     0
#   HotStore_Get_Hit:                 0
#   HotStore_Get_SlabHit:             2  (slab body: eviction recycles slab memory under
#                                      readers, so Get hands out a heap copy in a clone)
#   HotStore_Get_SlabFallbackHit:     0  (body the slab could not place is Go heap memory,
#                                      served as it is)
#   Handler_CacheHit_ReusableWriter:  0  (zero-alloc hit path achieved)
#   Handler_SlabHit:                  0  (store that copies bodies out on Get, the slab:
#                                      the copy comes from a pool and is taken into the
#                                      response before it goes back)
#   Handler_CacheMiss_Cacheable:      18  (batch2: raw-header precheck, no
#                                      unique-key interning, sharded singleflight;
#                                      main was at 24 after pkg/unique interning
#                                      added an entry-node alloc per miss on
#                                      Go 1.24+ — verified by alloc profile.
#                                      13→14 drift pre-dates the storage
#                                      ownership fix (measured 14 on Go 1.27
#                                      darwin before it); +4 was the deliberate
#                                      CloneForStorage cost — Object clone,
#                                      body copy, header entries+values — so
#                                      stored bodies are cache-owned and hit
#                                      writevs cannot alias caller buffers.
#                                      The store-fill ownership handoff
#                                      (fill body transferred via PutOwned,
#                                      no second heap copy) removed the body
#                                      copy: 18→17, B/op -24%; rebased to
#                                      18 on darwin/arm64, which measures
#                                      18 on both fasthttp v1.81 and v1.83.)
#   Handler_WriteInvalidation:        2  (successful unsafe-method request: purges the
#                                      GET-equivalent key, RFC 9111 §4.4; no CDN
#                                      callback attached)
#   Handler_WriteInvalidation_CDN:   3  (the CDN propagation callback attached: one
#                                      more, the absolute URL handed to the callback)
#   SIEVE_Access:                     0
#   Cachaner_Access:                   0
#   Cachaner_AccessSlowPath:           0
#   Cachaner_EvictBounded:             0
#   FastPath_Hit:                     0
#   FastPath_HitWithWrite:            0  (includes WriteTo consumption)
#   FastPath_SlabHit:                 0  (store that copies bodies out on Get, the slab: it
#                                      hands the fast path the stored object with a copy
#                                      of the body from a pool, which goes back with the
#                                      response; the head is composed once per object
#                                      and second and cached on it, as without the slab)
#   RoutedFastPath_Hit:               0  (issue #696 routed wrapper: route
#                                      resolution before every fast-path hit;
#                                      index-loop walk, no maps, no state)
#   RoutedFastPath_Hit_WildcardHost:  0  (issue #772 "*.suffix" host routes:
#                                      length-bounded EqualFold, no ToLower)
#   FastPath_PeerHit:                 0  (owner-first peer branch, plain key;
#                                      peer decode excluded — production decodes
#                                      before the branch; object rotation defeats
#                                      per-object head caches)
#   FastPath_PeerHitVary:             7  (variant gate: reqHeaderMapFromRaw +
#                                      BuildVaryKey; branch amortizes a network
#                                      round-trip)
#   H1Parse_Get:                      0

set -euo pipefail

# The gate's alloc budgets live in an associative array (declare -A).
# bash 3.2 (the macOS default /bin/bash) has no associative arrays and
# dies inside the declare with an unbound-variable error whose EXIT trap
# can report success — the gate silently stops enforcing budgets. Fail
# loudly instead.
if ((BASH_VERSINFO[0] < 4)); then
    echo "bench/run.sh: bash >= 4 required for the gate (associative-array budgets); found ${BASH_VERSION}" >&2
    exit 2
fi

MODE="${1:-gate}"
SHARD="${2:-}"
LABEL="$MODE"
if [ -n "$SHARD" ]; then
    LABEL="$MODE $SHARD"
fi

# Print the exit status as the final output line so a piped/tail-ed run
# still shows the verdict — benchmarks are too expensive to re-run just
# to recover an exit code that a pipe swallowed.
trap 'echo ">>> bench/run.sh (${LABEL}) exit: $?"' EXIT

RESULTS_DIR="bench/results"
mkdir -p "$RESULTS_DIR"
OUTFILE="$RESULTS_DIR/current.txt"

PACKAGES=(
    ./internal/cache/...
    ./internal/storage/...
    ./internal/server/...
    ./internal/server/h1parser/...
    ./internal/observability/...
)

# Gate shards: named subsets of PACKAGES, kept time-balanced — the point
# of sharding is two runner pods finishing together (~24 gate benchmarks
# each as of 2026-12-05).
declare -A SHARDS=(
    [cache]="./internal/cache/..."
    [platform]="./internal/storage/... ./internal/server/... ./internal/server/h1parser/... ./internal/observability/..."
)
SHARD_ORDER=(cache platform)

if [ -n "$SHARD" ]; then
    if [ "$MODE" != "gate" ]; then
        echo "bench/run.sh: a shard argument is only valid with 'gate' mode" >&2
        exit 2
    fi
    if [ -z "${SHARDS[$SHARD]+x}" ]; then
        echo "bench/run.sh: unknown shard '${SHARD}' (expected one of: ${SHARD_ORDER[*]})" >&2
        exit 2
    fi
    read -r -a PACKAGES <<< "${SHARDS[$SHARD]}"
    OUTFILE="$RESULTS_DIR/current-${SHARD}.txt"
fi

# Gate benchmarks are selected by prefix — no explicit list to maintain.
GATE_BENCH='^BenchmarkGate_'

# Allocs/op budgets keyed by the suffix after BenchmarkGate_.
declare -A BUDGETS=(
    [Evaluate_Hit]=0
    [HotStore_Get_Hit]=0
    # Slab hit path (storage.hot_mmap_slab). Eviction recycles slab memory
    # under readers, so a hit on a slab body has to serve a heap copy.
    # Get hands the copy out in a clone: two allocations by design, and
    # TestHotStore_SlabConcurrentGetEviction pins why the copy exists.
    # The hit paths ask for the copy apart from the stored object
    # (HotStore.GetWithBody): it comes from a pool of size classes and
    # goes back once written, so they allocate nothing. Before the pool,
    # each hit allocated its copy. Before GetWithBody, every hit got a
    # clone of its own and re-serialized the response head on it: six
    # allocations. A body the slab could not place is heap memory and is
    # served as it is. The storage slab bench and the two hit path
    # benches are built through NewHotStoreSimulatedSlab so they run on
    # every platform; the fallback bench is the plain store where the slab
    # is not installed. Measured on linux/arm64 and darwin/arm64 with
    # Go 1.27.5.
    [HotStore_Get_SlabHit]=2
    [HotStore_Get_SlabFallbackHit]=0
    [HotStore_KeysBySurrogate_Indexed]=1
    [HotStore_KeysBySurrogate_Scan]=40
    [HotStore_Put_SurrogateIndexed]=11
    [HotStore_Get_Hit_Bans]=0
    [HotStore_Get_Hit_BanSnapshotRead]=0
    [Handler_CacheHit_ReusableWriter]=0
    [Handler_SlabHit]=0
    [Handler_CacheMiss_Cacheable]=18
    # Handler_WriteInvalidation*: a successful unsafe-method request, which
    # invalidates the GET-equivalent key (RFC 9111 §4.4). _CDN has the CDN
    # propagation callback attached: one allocation more, the absolute URL
    # handed to the callback.
    [Handler_WriteInvalidation]=2
    [Handler_WriteInvalidation_CDN]=3
    [SIEVE_Access]=0
    [Cachaner_Access]=0
    [Cachaner_AccessSlowPath]=0
    [Cachaner_EvictBounded]=0
    [FastPath_Hit]=0
    [FastPath_SlabHit]=0
    [FastPath_Hit_SyncCDC]=0
    [FastPath_HitWithWrite]=0
    [RoutedFastPath_Hit]=0
    [RoutedFastPath_Hit_WildcardHost]=0
    [FastPath_PeerHit]=0
    [FastPath_PeerHitVary]=0
    # KeyBuild_Query*: the query path of the primary-key build
    # (buildKeyFromRaw, string-native H1 hit path). Gated because the
    # per-name rule composition regressed ns/op unnoticed while only
    # the query-less hit gates existed. Zero-alloc with or without a
    # policy, query present or not.
    [KeyBuild_QueryNoPolicy]=0
    [KeyBuild_QueryPolicy]=0
    [VaryKey_AcceptEncodingBucket]=2
    [VaryKey_AcceptEncodingBucketVerbatim]=4
    [VaryKey_AcceptLanguageBucket]=3
    [VaryKey_CookiePresence]=1
    [VaryKey_CookiePresenceFast]=2
    [VaryKey_CookiePresenceRaw]=4
    [VaryKey_NoPresenceZeroCost]=2
    # Cookie VALUES (issue #870): the presence tiers are the ceiling —
    # measured 1/2/4 (map/fasthttp/RawRequest) for two listed names
    # with short values; the reduction string is the one allocation.
    [VaryKey_CookieValues]=1
    [VaryKey_CookieValuesFast]=2
    [VaryKey_CookieValuesRaw]=4
    [VaryKey_NoCookieKeyingZeroCost]=2
    [H1Parse_Get]=0
    # Middleware_Miss: 12 — the traffic_class access-log attribute
    # grows the attrs slice past the small-array threshold: +1 alloc,
    # time-neutral. The metrics record path itself stays at 0.
    [Middleware_Miss]=12
    [Middleware_Miss_NoLog]=0
    [Middleware_Miss_TrafficClass]=12
    [Middleware_Miss_TrafficClass_MixedCaseHost]=12
    [RecordHit_TrafficClass]=0
    [RoutedFastPath_Hit_TrafficClass]=0
    [RoutedFastPath_Hit_TrafficClass_MixedCase]=0
    [HistogramObserve_Native]=0
    [HistogramObserve_Native_Distinct]=0
    # TracingPipeline_Disabled: 0 — the disabled middleware short-circuit
    # allocates nothing.
    [TracingPipeline_Disabled]=0
    # Fill-path edge compression (docs/plans/edge-compression.md). The
    # compress benches include the body compression pass, so their budgets
    # cover the compressed body copy + encoder internals, not just the miss
    # path. The skip benches must stay at the passthrough miss budget plus
    # one bucket evaluation: zero compression work. Hit-path gate benches
    # (Handler_CacheHit_*, FastPath_Hit*, RoutedFastPath_Hit*) are unchanged
    # and must keep their 0-alloc budgets.
    # Every cacheable fill of a compression-enabled route also stamps
    # Vary: Accept-Encoding before the variant key is computed (ADR-0075),
    # so these budgets include that stamp and the variant it creates.
    # Measured on linux/amd64 (the CI runner) with Go 1.27.4. The skip and
    # brotli budgets are the measured minimum plus 1; gzip and zstd
    # allocate a varying number of objects per fill (gzip: 51 to 75 over
    # 30 runs), so their budgets carry a margin above the highest minimum
    # seen in a five-run gate:
    [FillCompress_Gzip1MiB]=64
    [FillCompress_Zstd1MiB]=58
    [FillCompress_Br64KiB]=46
    # Skip paths: identity bucket / already-encoded origin.
    [FillSkip_Disabled]=40
    [FillSkip_Encoded]=42
)

run_bench() {
    local bench_pattern="$1"
    local count="$2"
    local timeout="$3"
    echo ">>> Running benchmarks (count=${count}, pattern=${bench_pattern}, timeout=${timeout})..."
    go test -run='^$' -bench="${bench_pattern}" -benchmem -count="${count}" -timeout="${timeout}" \
        "${PACKAGES[@]}" \
        | tee "$OUTFILE"
    echo ""
    echo ">>> Results saved to $OUTFILE"
    echo ""
}

# parse_allocs <bench_name> -> prints min allocs/op across runs
parse_allocs() {
    grep "$1" "$OUTFILE" | awk '{for(i=1;i<=NF;i++) if($(i+1)=="allocs/op") print $i}' | sort -n | head -1
}

# check_allocs <bench_name> <max_allocs>
check_allocs() {
    local bench="$1"
    local max_allocs="$2"
    local allocs
    allocs=$(parse_allocs "$bench")
    if [ -z "$allocs" ]; then
        echo "FAIL: $bench not found in results"
        return 1
    fi
    if [ "$allocs" -gt "$max_allocs" ]; then
        echo "FAIL: $bench has $allocs allocs/op (max: $max_allocs)"
        return 1
    fi
    echo "PASS: $bench = $allocs allocs/op (max: $max_allocs)"
    return 0
}

# run_gates [partial] — enforce the gate rules against $OUTFILE.
# `partial` (shard runs) skips rule 2: the stale-budget check only holds
# over the union of all shards; `bench/run.sh check` enforces it after
# the merge.
run_gates() {
    local partial="${1:-}"
    echo ">>> Gate checks..."
    local failed=0

    # Extract all BenchmarkGate_* names that actually ran.
    local found
    found=$(grep -oE 'BenchmarkGate_[A-Za-z0-9_]+' "$OUTFILE" | sort -u)

    local bench suffix

    # 1. Every benchmark that ran must have a budget.
    for bench in $found; do
        suffix="${bench#BenchmarkGate_}"
        if [ -z "${BUDGETS[$suffix]+x}" ]; then
            echo "FAIL: $bench ran but has no alloc budget defined (add to BUDGETS)"
            failed=1
        fi
    done

    # 2. Every budget must have a matching benchmark that ran. Skipped
    # for shard runs — the other shard owns the rest of the budgets.
    if [ -z "$partial" ]; then
        for suffix in "${!BUDGETS[@]}"; do
            if ! echo "$found" | grep -q "BenchmarkGate_${suffix}"; then
                echo "FAIL: budget defined for BenchmarkGate_${suffix} but it didn't run"
                failed=1
            fi
        done
    fi

    # 3. Check allocs/op against budgets, for the benchmarks that ran.
    # Iterating over $found rather than BUDGETS keeps shard runs correct:
    # budgets owned by the other shard have no results in this file.
    for bench in $found; do
        suffix="${bench#BenchmarkGate_}"
        if [ -z "${BUDGETS[$suffix]+x}" ]; then
            continue # rule 1 already flagged it
        fi
        check_allocs "$bench" "${BUDGETS[$suffix]}" || failed=1
    done

    if [ "$failed" -ne 0 ]; then
        echo ""
        echo ">>> BENCHMARK GATES BREACHED — see above."
        exit 1
    fi
    echo ""
    echo ">>> All gates passed."
}

run_diff() {
    if ! command -v benchstat >/dev/null 2>&1; then
        echo ">>> benchstat not found; installing..."
        go install golang.org/x/perf/cmd/benchstat@latest
        # go install puts it in $GOPATH/bin, which job shells on the
        # self-hosted runners do not always carry (the same PATH
        # sanitization .github/actions/setup-go works around); make it
        # callable for the rest of this script.
        PATH="$(go env GOPATH)/bin:$PATH"
        export PATH
    fi
    if [ ! -f "$RESULTS_DIR/baseline.txt" ]; then
        echo ">>> no baseline — copy $OUTFILE to $RESULTS_DIR/baseline.txt first"
        return 0
    fi
    echo ">>> benchstat diff vs baseline..."
    benchstat "$RESULTS_DIR/baseline.txt" "$OUTFILE"
}

# Merge every shard output into current.txt, in a fixed order so the
# merged file is reproducible. Fails loudly when no shard results exist.
merge_shard_results() {
    local found=0 shard f
    : > "$OUTFILE"
    for shard in "${SHARD_ORDER[@]}"; do
        f="$RESULTS_DIR/current-${shard}.txt"
        if [ -f "$f" ]; then
            cat "$f" >> "$OUTFILE"
            found=1
        fi
    done
    if [ "$found" -ne 1 ]; then
        echo "bench/run.sh: no shard results under $RESULTS_DIR (run 'gate <shard>' first)" >&2
        exit 2
    fi
    echo ">>> Merged shard results into $OUTFILE"
}

case "$MODE" in
    gate)
        run_bench "$GATE_BENCH" 5 120s
        if [ -n "$SHARD" ]; then
            run_gates partial
        else
            run_gates
            run_diff
        fi
        ;;
    check)
        merge_shard_results
        run_gates
        run_diff
        ;;
    all)
        run_bench "." 3 600s
        run_diff
        ;;
    *)
        echo "usage: $0 {gate [cache|platform]|check|all}" >&2
        exit 2
        ;;
esac

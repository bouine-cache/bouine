# ADR-0087: GC headroom stays an operator choice; the mmap slab stays opt-in

- **Status**: Accepted
- **Date**: 2026-12-21
- **Deciders**: @thylong
- **Phase**: performance
- **Related**: records the outcome of the "GOGC/GOMEMLIMIT tuning" follow-up
  that ADR-0073 lists as an alternative, and answers its "enable the slab
  by default" alternative. Keeps `storage.hot_mmap_slab` opt-in as
  introduced in commit `9cfcf343`, and keeps the derived hot store budget
  of issue #161 unchanged.
- **Consulted**: (none)
- **Informed**: (none)

## Context

When `storage.hot_max_bytes` is unset, bouine derives the hot store budget
from `GOMEMLIMIT` so that the budget follows the memory limit (issue
#161). The ratio is 75%. The warm-tier index takes 15% and the streaming
buffer 7%, so the heap then runs against the soft limit and the garbage
collector is paced by the little room left above the live cache.

A load test on a three-node cluster in strong mode measured the cost. The
setup was a hot tier only, 12,000 requests per second and runs of 8 to 30
minutes. The last two rows use `GOGC=100`, the default of the Helm chart.
The hot tier was 512 MiB in every run.

| `GOMEMLIMIT` | Hot tier share | `GOGC` | `hot_mmap_slab` | CPU per request | p99 | GC cycles per second and pod | RSS at the end |
|--------------|----------------|--------|-----------------|-----------------|-------|------------------------------|----------------|
| 768 MiB      | 67 %           | 200    | off             | 488-500 us      | 11.3 ms | 2.9                        | 0.81 GB        |
| 768 MiB      | 67 %           | 200    | on              | 449 us          | 6.9 ms  | 0.84                       | 1.26 GB        |
| 1 GiB        | 50 %           | 200    | off             | 434 us          | 7.2 ms  | 0.75                       | 1.06 GB        |
| 1.5 GiB      | 33 %           | 200    | off             | 439 us          | 6.3 ms  | 0.31                       | 1.57 GB        |
| 1.5 GiB      | 33 %           | 200    | on              | 432 us          | 6.5 ms  | 0.45                       | 1.51 GB        |
| 2 GiB        | 25 %           | 200    | on              | 440 us          | 6.7 ms  | 0.48                       | 1.57 GB        |
| 1.5 GiB      | 33 %           | 100    | off             | 436 us          | 6.5 ms  | 0.49                       | 1.35 GB        |
| 1.5 GiB      | 33 %           | 100    | on              | 449 us          | 7.6 ms  | 0.99                       | 1.22 GB        |

The share of 75 % itself was not run; 67 % is the closest point. In the CPU
profiles of the runs with the slab off and `GOGC=200`, garbage collection
with allocation took 17.7 % of CPU at 67 %, 10.3 % at 50 % and 7.6 % at
33 %.

The slab moves bodies out of the Go heap, but its memory sits outside
`GOMEMLIMIT`. Its slot sizes are 256 B, 1 KiB, 4 KiB and up, and a 1 KiB
body needs 1,032 bytes, so it occupies a 4 KiB slot. A pod whose memory
limit leaves room for `GOMEMLIMIT` alone can therefore be killed for lack
of memory once the slab is on.

## Decision

1. When `hot_max_bytes` is unset, keep deriving it from 75 % of
   `GOMEMLIMIT`. How much room the garbage collector gets is a sizing
   choice the operator makes. The memory runbook gives the measured rule,
   keep the hot tier at or below half of `GOMEMLIMIT`, and its cost.
2. Keep `storage.hot_mmap_slab` off by default. The Helm chart schema
   describes the option, and the memory runbook states when it helps and
   what it costs.
3. The Helm presets keep their explicit `hot_max_bytes` values.

## Consequences

### Positive
- The derived hot tier keeps its size, so a config that relies on the
  derived budget caches as much as before.
- An operator who can spend memory for CPU has measured numbers: CPU per
  request 11 % to 13 % lower once `GOMEMLIMIT` is twice the hot tier, with
  no further gain beyond that.
- Enabling the slab by default cannot take a pod past its memory limit.

### Negative / trade-offs
- A config that relies on the derived budget keeps the garbage collector
  cost. At the closest measured point, 67 %, garbage collection with
  allocation took 17.7 % of CPU.
- Getting the gain costs memory: RSS grew from 0.81 GB to 1.06 GB.

### Risks
- None new. Nothing changes for a config that does not set the new values.

## Alternatives considered

- **Derive the hot store budget from half of `GOMEMLIMIT`.** Rejected: the
  derived tier would be a third smaller at the same `GOMEMLIMIT`, and the
  hit ratio of a working set that needed the larger tier was not measured.
- **Enable the slab by default.** Rejected: with the hot tier at half of the
  limit, the slab changed CPU per request by less than the run-to-run
  spread, and its memory sits outside `GOMEMLIMIT`.
- **Derive from a third of `GOMEMLIMIT`.** Rejected: no further CPU gain
  against half, and a smaller derived tier.

## References

- `docs/runbook/40-memory-accounting.md`, section "Sizing the hot tier for
  the GC".
- ADR-0073, alternatives considered.
- Issue #161.

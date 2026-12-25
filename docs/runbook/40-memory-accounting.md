# 40 — Memory accounting

How to interpret the three memory-related numbers bouine exposes, and when to
trust each.

---

## The three numbers

| Metric | Source | What it measures | What it does NOT measure |
|--------|--------|------------------|--------------------------|
| `bouine_hot_store_bytes` | `objSize` estimate (`internal/storage/hot.go`) | Body bytes + struct sizes + header map overhead per cached object | Go allocator size-class rounding, non-cache heap, GC fragmentation |
| `go_memstats_heap_alloc_bytes` | Go runtime (via `prometheus/client_golang` default gatherer) | All live Go heap objects (cache + everything else) | Free slots in in-use spans; recently-dead objects not yet swept |
| `go_memstats_heap_inuse_bytes` | Go runtime | Bytes in in-use heap spans (includes fragmentation + unswept dead) | Objects in idle spans (already returned to OS) |

`bouine_hot_store_bytes` is an **eviction budgeting estimate**, not a runtime
memory metric. It will always be lower than `go_memstats_heap_alloc_bytes`
because the heap contains the cache plus HTTP server buffers, goroutine
metadata, memberlist state, warm-tier index, request-path transients, and GC
overhead. A significant gap (observed at 3-4× in production under traffic
pressure) between `hot_store_bytes` and `heap_inuse_bytes` is expected.

---

## When to trust which

| Task | Use | Why |
|------|-----|-----|
| Eviction / cache sizing | `bouine_hot_store_bytes` | It tracks what the cache actually holds; eviction uses it for `OverBudget` |
| OOM investigation | `go_memstats_heap_alloc_bytes` + pprof | The heap alloc metric is the GC's view of live memory; pprof attributes it |
| Capacity planning / RSS | `go_memstats_heap_inuse_bytes` | In-use spans approximate RSS contribution from the Go heap |

---

## Sizing the hot tier for the GC

`GOMEMLIMIT` bounds the Go heap, and the hot tier lives in that heap. What
is left above the live cache is the room the GC has for garbage. When the
hot tier takes most of the limit, the GC runs several times a second and
GC with allocation takes a large share of CPU.

To get this gain, keep `storage.hot_max_bytes` at or below half of
`GOMEMLIMIT` and give the pod the memory for it. When `hot_max_bytes` is
unset, bouine derives it from 75 % of `GOMEMLIMIT`, which leaves the
garbage collector less room (ADR-0087).

Measured on a three-node cluster in strong mode with a hot tier only,
512 MiB hot tier, 12,000 requests per second and `GOGC=200`. The last two
rows use `GOGC=100`, the default of the Helm chart.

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

A larger `GOMEMLIMIT` than twice the hot tier brought no further gain. The
cost is memory: RSS grew from 0.81 GB to 1.06 GB.

`storage.hot_mmap_slab` moves bodies out of the Go heap, so it helps when
the hot tier takes most of `GOMEMLIMIT` and the limit cannot be raised:
compare the first two rows. Once the hot tier is at half of the limit or
below, it changed CPU per request by less than the run-to-run spread. Its
memory sits outside the Go heap, so the memory limit must cover
`GOMEMLIMIT` and the slab. In the first two rows RSS was 56 % higher at
the same `hot_max_bytes`: slot sizes are 256 B, 1 KiB, 2 KiB, 4 KiB and up,
and body bytes are rounded up to the next slot size plus an 8 B header.

The slab size classes are 256 B, 1 KiB, 2 KiB, 4 KiB, 16 KiB, 64 KiB,
128 KiB, 256 KiB and 1 MiB. The 2 KiB and 128 KiB classes are intermediate
steps that reduce rounding waste on the measured production body-size
distribution (CF-observed traffic: 70 % of bodies are 1 KiB, 20 % are
10 KiB, 9 % are 100 KiB, 1 % are 1 MiB). Without them a 1 KiB body
occupies a 4 KiB slot and a 100 KiB body occupies a 256 KiB slot; with
them the same bodies occupy 2 KiB and 128 KiB slots, reducing weighted
slab memory by 44.5 % on that distribution. Bodies above 1 MiB minus the
8 B header fall back to the Go heap.

These figures come from a hot-tier-only setup. A warm-tier index and the
streaming buffer also draw on `GOMEMLIMIT`.

---

## Capturing a heap profile

Enable pprof on the admin port (opt-in, default off):

```yaml
admin:
  pprof_enabled: true
```

Then capture a heap profile:

```bash
go tool pprof http://<admin-addr>/debug/pprof/heap
```

The pprof endpoints are auth-exempt; the admin port should be network-isolated
via K8s NetworkPolicy in production.

For a goroutine snapshot:

```bash
curl http://<admin-addr>/debug/pprof/goroutine?debug=1
```

---

## Known `objSize` accuracy

`objSize` has two known blind spots (addressed in Step 4 of the #180 plan):

1. **Orphaned `header.Map.values` slots from `Del`** — `Set-Cookie` is always
   deleted from cached objects, orphaning one value string per affected object.
   `objSize` counts active entries (`Len()`) not total slots (`len(values)`).
2. **`mapPerEntryOverhead` was recalibrated for 128-bit keys** (32 B/entry
   for 8-slot buckets with 16 B keys at load factor 6.5, up from 22 B
   with 8 B keys) — partially offsetting the underestimate above.

Back-of-envelope net effect at 1.07M entries: ~43 MB underestimate from
orphaned values (16 B string header + ~24 B average value per Set-Cookie
deletion) minus ~30 MB overestimate from the map constant = ~73 MB net
underestimate. Not worth closing further; the gap is dominated by non-cache
heap consumers and GC behavior, not per-entry accounting error.

Hot-tier statistics counters (hits, misses, evictions, graceHolds,
graceSkips) moved from global atomics on `HotStore` into the per-shard
`shard` struct. Previously every core contended on the same cache line
on every cache Get, causing a measured 3.3–4.4× parallel slowdown as
GOMAXPROCS scaled from 1 to 8. With per-shard counters (and the shard
struct padded to 128 bytes / two cache lines to prevent false sharing
between adjacent shards), the parallel slowdown drops to 1.9–2.4×.
At 4 CPUs the parallel Get latency improves from ~161 ns/op to ~66
ns/op (2.4× faster). Single-threaded latency is unchanged. `Stats()`
aggregates across shards with lock-free atomic loads. The
`evictPreferBacked`/`evictPreferNonGraced` signatures lose their
`*hotStats` parameter since grace-skip counting now lives on the shard
receiver.

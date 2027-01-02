Three queue/semaphore limits were sized against the pre-1.0 latency and
allocation profile; the cf-3n 6k rps profiles (3-node strong mode, hot-only)
showed them far from their queueing knees while the shallow ones now bound
transient absorption. `cluster.peer_fetch_concurrency` defaults to 128
(was 64) and its validation ceiling lifts to 512 (was 128 — operators
raising `peer_max_conns_per_host` were capped below the pipelined client
capacity; worst-case decode memory at the ceiling is 512 × maxPeerFetchBytes,
~33 MiB at the 64 KiB body threshold typical of real workloads). The batcher
queue cap rises to 32768 events (was 4096): on overflow events bypass
batching and each takes one gossip frame slot instead of ~20 events sharing
one, which collapses the gossip queue's transient absorption envelope for
fast purge waves; the deeper queue keeps waves up to ~50k events per 10 ms
flush window batched (~2 MB worst case). The gossip surrogate-apply queue
rises to 512 slots (was 64, ~50 KB): its apply loop scans the store for
surrogate tags, so a refresh storm on top of a large store could lag the
memberlist packet handler and drop applies at 64. No behavior change at
measured load: broadcast_overflows_total, gossip_drops_total and the peer
fetch semaphore all sat at zero pressure on the profiled shapes.

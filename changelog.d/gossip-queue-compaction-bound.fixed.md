Under sustained invalidation load the pending gossip queue could grow without
bound: the enqueue rate can exceed what memberlist's gossip rounds drain, and
every round rebuilt the leftover queue from scratch, so a deep backlog made
the drain O(depth) per round with an allocation storm behind it (measured on
a v0.9.1 3-node profile with a data-plane-invalidating workload: the drain
was 2.4% of CPU and ~30% of all allocation volume). The drain now compacts
the queue in place (kept frames slide to the front of the same backing array;
at a saturated backlog the drain micro-benchmark runs more than twice as
fast with ~99.6% fewer bytes allocated per round), and the backlog is bounded
to 16384 frames (~21 MB worst case, sized to absorb a large transient
invalidation wave of ~340k batched purge events): when gossip cannot keep up,
the oldest redundant frame is evicted and counted in the new
bouine_cluster_gossip_bounded_drops_total counter. In strong mode the HTTP
fan-out is the primary invalidation delivery path, so an evicted frame was
already delivered; a sustained non-zero counter means the gossip channel is
saturated and shedding redundant coverage, not that invalidations were lost.

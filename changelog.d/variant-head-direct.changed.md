Variant misses and HEAD exchanges on direct-capable routes now run
on the H1 fast path's parser goroutine, closing the last two
fall-through classes of the direct-miss arc.

A variant miss (a Vary route's resolver present, the requested
variant absent) fetches through the raw pooled client on the direct
miss's own core: the flight parks under the variant's lookup key
exactly like fetchAndStore's byte-handoff flight, the fill re-derives
the variant store key from the primary key, reserves the variant slot,
stores the variant, and re-stores the resolver — the same
store/variant-resolver sequence streamMissBuffered runs. Concurrent
arrivals for the same variant decline to the slow path, which parks as
the follower and receives the leader's bytes under the proven-key
rule. A validator-bearing ADR-0068 resolver first runs the RFC 9111
§4.3.1 validator-reuse attempt, revalidateResolverMiss's ctx-free
twin: the fill fetch carries the resolver's entity-tag (a client
conditional never reaches the fast path, so the union is the stored
tag alone, exactly the slow path's no-client-conditional shape), and
a 304 naming the resolver's representation serves the mirror
variant's body as REVALIDATED without re-storing (RFC 9111 §4.3.4);
a full response fills through the write-through's own gates with no
second fetch, and an ambiguous 304 or an error takes the unconditional
fill leading the flight when free — never a decline, which would
re-run the spent attempt. Legacy resolvers (pre-ADR-0068 blobs, no
PairedKey) and every other request shape keep the slow path
unchanged.

A HEAD miss fetches as HEAD over the raw client (bodyless by method)
and serves through the pooled writev with the origin's Content-Length
forwarded verbatim — the line describes the GET representation
(RFC 9110 §9.3.2), exactly as the slow path serves it. A HEAD
exchange never stores (#752) and never arms the unstorable memo; the
flight is fetchAndStore's own — the fill flight on include-free routes
(fill followers re-enter the pipeline and never receive the leader's
bytes), the HEAD-split byte-handoff space on declared-dimensions
routes.

A HEAD revalidation revalidates inline on the direct reval's own
machinery, in the HEAD-split flight space (headRevalKeySuffix): a 304
refreshes the stored entry in place and serves it bodyless as
REVALIDATED; a bodyless 200/410 with matching validators freshens the
stored headers and freshness per RFC 9111 §4.3.5 (freshenFromHead's
ctx-free twin — the stored body and status stay, the client gets the
HEAD's own status); any other full response is the bodyless
write-through, never stored. GET revalidations, only-if-cached, and
routes with rewrites, header policies, forwarded, tracing,
compression, sync CDC, or cluster machinery keep today's paths
byte-for-byte.

Also fixes two latent raw-direct-fetch defects the conformance
parity run surfaced. Exotic origin statuses (600-999, e.g.
cache-tests' 999 "304 Not Generated" sentinel) were treated as a
malformed response and surfaced a bogus 502: a well-formed head
outside the non-Own range now declines by a distinct
ErrDirectFetchExotic — the direct miss and bypass decline to the slow
path's own fetch, which serves the origin's status line and reason
phrase verbatim; the synchronous revalidation keeps it as the fetch
error, where the slow path's >= 500 stale gates own it (exactly the
pre-direct behavior); an Own fetch (the invalidating POST path, which
cannot re-issue) parses and serves the exotic status directly. And the
direct revalidation's declined-shape re-fetch built its request by
mutating the fasthttp URI object without setting the request line —
the origin received a blank target and answered its default page,
which the revalidation then served as a MISS: the re-fetch now carries
the raw path and query, pinned by regression tests.

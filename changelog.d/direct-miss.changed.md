Plain single-node GET misses on direct-capable routes are now fetched
and served on the H1 fast path's parser goroutine, the same single-parse
treatment request-side bypasses got: the raw pooled fetch replaces the
fall-through's request rebuild, fasthttp re-parse, and RequestCtx, and the
response is composed into the fast path's pooled writev with the corrected
Age header and X-Cache: MISS. A cacheable response is stored through the
ordinary fill sequence (same buildObject/storeObject/variant-resolver path,
same TTL/Age/Date computation), directive-refused responses arm the
unstorable memo, and concurrent misses collapse on the existing inflight
flight — the fast path only ever leads a flight, never parks as a follower,
so concurrent arrivals behind a leader fall through to the slow path
unchanged. Every decline keeps today's path byte-for-byte: routes with
rewrites, strip_prefix, path rewrite, forwarded, tracing, compression, sync
CDC, or cluster machinery; hedge pools; HEAD and only-if-cached requests;
and unservable response shapes (chunked, over-cap, event-stream), which the
slow path re-fetches.

Synchronous revalidations on direct-capable routes now run on the H1
fast path's parser goroutine, the direct miss's fetch twin for stale
objects: the conditional head is serialized from the raw request plus
the stored object's validators, the raw pooled fetch replaces the slow
path's request rebuild and response re-parse, and the response serves
through the fast path's pooled writev — skipping the fall-through's
RequestCtx construction, request re-parse, and second store lookup.
Every revalidation remains one origin fetch, exactly the slow path's
count. A 304 refreshes the stored object through the slow path's own
merge, drift check, and store — in place when the entry is still the
object the request read (the anchor identity is the proof the 304's
confirmation applies to the stored bytes; the body is neither copied
nor re-allocated), the ordinary Put otherwise, storing safe bytes on
the fallback — then serves the stored body as REVALIDATED; a full fresh response (a 200, or a 5xx past the
stale-fallback gate) runs the write-through ctx-free — the same store
gate with the drift check inside it, the same fill sequence and
variant resolver, and the direct miss's compose — as a MISS; fetch
errors and 5xx serve stale exactly where the slow path serves stale
(the stayin-alive override and the stale-fallback gate), else keep the
ordinary 502/504 MISS surface. An unservable fetch shape re-fetches
through the ordinary client inside the revalidation flight, so joined
followers see a real result; concurrent revalidations collapse on the
slow path's own flight key, so the fast and slow paths share
in-flight revalidations of the same key. HEAD, only-if-cached, and
routes with rewrites, header policies, forwarded, tracing,
compression, sync CDC, or cluster machinery keep today's revalidate()
byte-for-byte.

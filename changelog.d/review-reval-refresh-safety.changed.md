Review hardening of the direct reval arc: a metadata refresh on a
store without the in-place capability (the two-tier store) fell back
to the ordinary Put reading the refreshed object's Body — which on
the fast path aliases the stored entry's body, slab memory a
concurrent eviction may have recycled during the revalidation fetch.
The fallback now stores the safe copy the caller owns (the slow
path's owned object, the fast path's handed-apart copy); the nil
safeBody contract — the slow path's owned copy stored as is — is
pinned by test. The HEAD revalidation's §4.3.5 freshen took the same
aliased-body Put on every store (storeObject); it now refreshes
through the same anchor-checked path as the 304, keeping the stored
body in place on the hot store and storing the safe copy otherwise.
Both are pinned by end-to-end regressions that evict and overwrite
the entry's region mid-flight: the fallback stores the bytes the
lookup read, never the recycled region's current contents — the
shape that served another object's bytes under this key.

Also bounds the direct chunked reader's line buffer: a chunk-size or
trailer line that never terminates now errors as malformed past the
head cap instead of growing the buffer without bound.

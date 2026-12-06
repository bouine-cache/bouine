Write-to-owner now delivers objects larger than 1 MiB to the key's
owner. The peer-put RPC rides the admin server, whose request-body cap
for admin endpoints (`admin.max_body_bytes`, default 1 MiB) silently
413'd every peer put above that — a non-owner that fetched a large
object from origin never delivered it, the owner re-fetched from origin
on every request, and nothing fired to reveal it. The peer-put path is
now exempt from the admin body cap and bounded instead by the cluster
wire limit (64 MiB, the same ceiling the fetch side decodes under), and
a node asked to put an object too large for the wire skips the RPC
before sending, counts `bouine_peer_put_oversize_total`, and warns in
the logs with the object's size and the ceiling — the skip is
deterministic, unlike transient put errors, which stay at debug level.
Other admin endpoints keep the 1 MiB cap, and the single-event
invalidation handlers keep their own limits.

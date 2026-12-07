Fill-path edge compression no longer silently reverts on the
background fill paths. Background refresh, SWR revalidation, and
shed-refill now compress the origin's 200 body with the same gates
the foreground fill applies before storing, and stamp
`Vary: Accept-Encoding` on the refreshed object exactly as a
foreground fill of a compression-enabled route does. Previously only
streaming fills compressed: a 200 revalidation replaced a compressed
variant with identity bytes under the same Accept-Encoding-bucketed
variant key — the key kept claiming the bucket while the bytes
stopped matching it — and the refreshed object lost the stamped Vary,
which also made every same-route refresh read as Vary drift and purge
the resolver.

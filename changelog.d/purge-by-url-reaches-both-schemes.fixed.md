A purge or a refresh of a URL sent to the admin API, or made from the
dashboard, reached the page under one scheme only. A cache key starts
with the scheme the request arrived on, so behind a proxy that
terminates TLS the page sits under `http` while the URL purged says
`https`: the purge reported success and the page stayed in the cache.
An invalidation by URL now reaches the page under both schemes, and a
batch purge counts a URL as purged once both are.

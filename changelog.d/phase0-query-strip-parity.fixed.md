The cache key's query-parameter strip rules (`dedup` and
`strip_empty`) are now decided per parameter name on every key
builder, and the two rules now compose as strip-empty-then-dedup on
both branches. Previously the raw zero-allocation branch decided per
occurrence, so with both rules set the same logical request keyed
differently depending on unrelated bytes elsewhere in the query:
`?a=&a=1` kept `a=1` when the raw branch ran and dropped the name
entirely on the decoded branch. Both branches now compose the
per-name rules in one order — strip-empty drops empty values first,
dedup keeps the first surviving value — so `?a=&a=1` keys as `a=1` everywhere: a cache key can no longer
conflate a request that carries a non-empty parameter value with one
that does not. The raw branch stays the zero-allocation fast form: it
still declines to the decoded branch on percent-encoded or oversized
queries. Operators with both `dedup` and `strip_empty` set on the
same route will see cache keys change for the affected spellings
(first occurrence of a name carries an empty value): those keys were
unstable by branch before, and the decoded spelling now keeps the
non-empty value — one-time churn that removes both the fragmentation
and the cross-query key collision.

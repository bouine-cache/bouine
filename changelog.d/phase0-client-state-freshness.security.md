Responses carrying session-state headers (`Set-Cookie`,
`Set-Login`) are now refused by the streaming fill's cacheability
check unless they have explicit freshness (`max-age` or `s-maxage`),
the same rule the buffered fill already enforced. Previously, with
`allow_set_cookie` opted in, such a response with only heuristic
(`Last-Modified`), `Expires`-only, or negative-caching freshness was
stored on a streaming fill but refused on a buffered fill — a
session-state-bearing object could land in the shared cache riding an
inferred lifetime, exactly the class ADR-0067 and ADR-0012 exist to
close. The two cacheability evaluators now enforce the identical
composed rule: the operator opt-in AND explicit freshness.

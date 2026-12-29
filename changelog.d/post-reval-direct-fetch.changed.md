Invalidating requests (POST, PUT, DELETE) and background
revalidations on direct-capable routes now fetch through the raw pooled
client, removing the ordinary client's request rebuild and response
re-parse from both paths. A qualifying invalidating request (declared
length, body under 64 KiB, origin-form target, no rewrites, forwarded,
or tracing) writes head and body in one Write on the parser-side
goroutine and materializes the fetched head and body into the response
the downstream code already serves — the streaming gate, over-cap 502
surface, invalidation fan-out, and reusable POST store are unchanged. A
background revalidation (GET or HEAD) serializes the revalidation
request the slow path already built, so the conditional fetch is
faithful by construction, and every unservable shape declines to the
ordinary re-fetch, which stays safe for an idempotent method. Routes
with request or response header policies, path rewrites, strip_prefix,
forwarded, or tracing keep the ordinary client, as do chunked uploads,
absolute-form targets, hedge pools, and TLS upstreams.

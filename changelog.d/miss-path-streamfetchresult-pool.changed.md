Miss-path allocations reduced by pooling the transient `streamFetchResult`
struct across origin fetches. The struct is request-scoped and never stored
in the cache; all reference fields are nil'd on release before the struct
returns to the pool, so a reused struct never aliases a released fasthttp
response, an ended tracing span, or a stored body. `releaseStreamFetch` is
now idempotent (fields nil'd after release). Also replaces the
`fmt.Errorf("no fast client configured")` allocation with the `ErrNoFastClient`
sentinel, and rewrites `headerLookup.GetAll` to use a single `strings.Builder`
instead of a `[]string` parts slice plus `strings.Join` for multi-value
headers. Cacheable-miss allocations drop from 16 to 15 allocs/op (~3,210 to
~3,046 B/op); the zero-alloc hit path is unchanged.

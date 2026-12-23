// Package fastly forwards bouine invalidations to Fastly.
//
// A Target maps a bouine invalidation onto Fastly's purge requests and sends them through a
// Client: a URL purge is a PURGE request sent to the URL itself at Fastly, a surrogate-key
// purge is a request to the purge API that takes up to 256 keys, and a refresh is a soft
// purge, which marks the content stale instead of removing it. Fastly has no purge by path
// or by host, so a ban without a surrogate key is skipped and counted.
//
// Invariants:
//   - A URL purge carries the URL as the client requested it: host, path and query, since
//     that is what Fastly keys its cache on.
//   - The API token travels in the Fastly-Key header over TLS only, and is never logged.
//   - No dependency beyond fasthttp: the client speaks to Fastly itself.
package fastly

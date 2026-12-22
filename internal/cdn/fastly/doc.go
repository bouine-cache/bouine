// Package fastly forwards bouine invalidations to the Fastly Purge API.
//
// A Target maps a bouine invalidation onto the purge API and sends it through a Client:
// a URL purge is one request per URL, a surrogate-key purge takes up to 256 keys per
// request, and a refresh is a soft purge, which marks the content stale instead of removing
// it. Fastly has no purge by path or by host, so a ban without a surrogate key is skipped and
// counted.
//
// Invariants:
//   - The purge request carries the URL as the client requested it: scheme, host, path and
//     query, since that is what Fastly keys its cache on.
//   - The API token is sent in the Fastly-Key header and never logged.
//   - No dependency beyond fasthttp: the client speaks the four purge endpoints itself.
package fastly

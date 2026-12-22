// Package cdn forwards bouine invalidations to CDN providers.
//
// A Pipeline serves one provider and owns everything that does not depend on it: the
// coalescing of items into batched calls, the circuit breaker, the retry queue, the metrics
// and the shutdown drain. A provider supplies a Target, which maps bouine invalidations onto
// its purge API and sends them. The pipelines are independent: a provider that fails opens
// its own circuit and fills its own queue, and another provider is not affected.
//
// A Propagator fans invalidations out to every configured pipeline and is the only type the
// engine handles. Providers live in their own packages below this one.
//
// Invariants:
//   - An operation that is switched off, and a write forwarded with batching on, allocate
//     nothing.
//   - A write invalidation never waits for a provider.
//   - Close drains what is pending: an item is attempted at most once during a drain, and
//     an item that is still not delivered is counted as dropped.
package cdn

Shutdown cancelled the CDN propagation before flushing it, so every
pod stop discarded the invalidations that were still waiting: the
current batch, the calls in flight and the queue of failed purges.
The propagation now stops accepting invalidations first and then sends
what it holds within its five-second budget, the batches before the
queue. What is still not delivered is counted by its error type in
`bouine_<cdn>_purge_total` and, when `retry` is on, in
`bouine_<cdn>_dlq_dropped_total`.

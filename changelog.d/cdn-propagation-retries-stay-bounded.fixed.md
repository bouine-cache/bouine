With batching on, a purge the CDN kept refusing was retried without end:
each retry handed it back to a batch, and a batch that failed put it in
the queue again as a new item. The item is now retried on its own, and
the retries a full or open circuit breaker refuses no longer count as
attempts: the items of an outage wait for the breaker and are sent once
it lets a call through, then dropped once `retry.max_retries` is
reached. This also changes the Cloudflare propagation.

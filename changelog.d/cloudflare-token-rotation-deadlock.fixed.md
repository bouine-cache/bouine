With several Cloudflare API tokens configured, the first rate limit
that set a token aside deadlocked the goroutine that was purging: the
rotation callback ran with the token pool locked while it read the
pool. Every later Cloudflare purge then waited forever.

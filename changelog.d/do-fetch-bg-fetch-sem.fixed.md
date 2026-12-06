A background refresh, a background revalidation, or a synchronous
revalidation no longer takes a foreground origin-fetch slot when one
happens to be free. The old acquisition bypassed the fetch semaphore
when it was full, so it bounded nothing — but when a slot was free it
could be the last one, making a concurrent cache miss park for
fetch_wait_timeout and then shed with 503 while the taking fetch never
needed the slot. Background fetches remain bounded by their own pools
(the revalidation, refresh, and rewarm semaphores), and the fetch
budget's documentation now states which fetch classes hold slots.

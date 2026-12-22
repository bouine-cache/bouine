A Cloudflare `batch.max_batch_size` above the number of operations the
API accepts in one request sent requests the API refused. Batches are
now split at 100 items, the limit the Cloudflare purge API documents.

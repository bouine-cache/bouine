// Package storage is the L2 layer: the multi-tier embedded store consumed by the L4 cache
// engine. The hot tier is sharded RAM with SIEVE eviction, a lock-free ban check on Get, and a
// background sweeper; the optional warm tier (internal/storage/warm, /wal) persists to mmap
// segments with a write-ahead index log and background tombstone compaction — omit it for
// ephemeral mode.
package storage

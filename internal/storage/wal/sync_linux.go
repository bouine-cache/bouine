//go:build linux

package wal

import "syscall"

// syncFlag is O_DSYNC on Linux: every Write() flushes data without forcing a metadata flush,
// letting the kernel coalesce adjacent writes — typically 2-3x faster than write()+fsync().
const syncFlag = syscall.O_DSYNC

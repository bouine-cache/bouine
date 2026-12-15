//go:build !linux

package wal

import "os"

// syncFlag is O_SYNC off Linux (macOS, BSD): flushes data + metadata per Write(); O_DSYNC is
// unavailable on macOS, so the metadata overhead is accepted for portability.
const syncFlag = os.O_SYNC

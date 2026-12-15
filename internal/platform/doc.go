// Package platform provides Linux-specific optimizations with portable
// fallbacks for non-Linux platforms (macOS, BSD). All functions are
// no-ops or use portable alternatives on non-Linux systems.
package platform

import "errors"

// This file contains the shared interface — platform-specific
// implementations live in platform_linux.go and platform_other.go.

// ErrPwritevUnsupported is returned by Pwritev on platforms without a
// kernel scatter-gather write syscall (macOS, BSD, Windows); callers detect
// the sentinel and fall back to sequential WriteAt calls. A typed error
// (not (0, nil)) makes the contract explicit: a zero-length success would
// mask the fallback.
var ErrPwritevUnsupported = errors.New("pwritev not supported on this platform")

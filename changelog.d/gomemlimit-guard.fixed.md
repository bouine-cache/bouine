A malformed `GOMEMLIMIT` no longer reaches the container. The Helm chart
schema rejects any value the Go runtime would refuse at process start,
such as the fractional `1.8GiB`, and accepts only an integer byte count
with an optional `KiB`/`MiB`/`GiB`/`TiB` (or decimal `KB`/…/`TB`) suffix,
`off`, or empty. Such a value used to abort the process inside the Go
runtime before `main`, so bouine could neither validate nor log it: the
pod crash-looped with the runtime's raw stderr trace, which collectors
tag as `info`. The chart's `PrometheusRule` now also ships a
`BouineCrashLooping` alert so a restart loop is caught as a critical
condition instead of depending on log severity.

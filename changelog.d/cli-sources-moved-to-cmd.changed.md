The sources of the `bouine` binary moved from `cmd/bouine` to `cmd`.
`go install` names a binary after its package, so
`go install github.com/bouine-cache/bouine/cmd@latest` now installs
the binary as `cmd` instead of `bouine`. Rename it, or build it with
an explicit name from a clone: `go build -o bouine ./cmd`. The
committed PGO profile moved with the main package, to
`cmd/default.pgo`.

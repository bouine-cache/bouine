The Go SDK for the admin API moved from `pkg/bouineapi` to
`pkg/client`. A program that imports it changes the import line to
`github.com/bouine-cache/bouine/pkg/client` and writes `client.Client`
where it wrote `bouineapi.Client`. The names of the types and methods
are the same. Errors returned by the SDK now start with `client:`
instead of `bouineapi:`.

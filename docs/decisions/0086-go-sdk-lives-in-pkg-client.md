# ADR-0086: The Go SDK lives in pkg/client

- **Status**: Accepted
- **Date**: 2026-12-20
- **Deciders**: @thylong
- **Phase**: tooling
- **Related**: renames the package that ADR-0027, ADR-0050, ADR-0076,
  ADR-0077 and ADR-0085 call `pkg/bouineapi`; the decisions in those
  records do not change
- **Consulted**: (none)
- **Informed**: (none)

## Context

The Go client for the admin API was the package `bouineapi`, in
`pkg/bouineapi`. The types it shares with the admin server and the
dashboard are in `pkg/api`. The two names differed only by the project
prefix, and the prefix sat on the package that is used less: `pkg/api`
is imported by 228 files, the SDK by 30. The module path already starts
with `github.com/bouine-cache/bouine`, so the prefix repeated it.

## Decision

The Go SDK for the admin API is the package `client`, in `pkg/client`.
Its import path is `github.com/bouine-cache/bouine/pkg/client`.

The names of its types and methods do not change. `pkg/api` keeps its
name.

The package stays a leaf: it imports nothing from `internal/`, as
before (rule `public-api-leaf` in `.golangci.yaml`, `public-api` in
`lint/depguard.yaml`).

## Consequences

### Positive
- The two public packages name the two sides of the admin API: `pkg/api`
  is what the server offers, `pkg/client` is what a Go program calls.
- `client` says what the package is for. The architecture document
  already described it as a typed client for every admin endpoint.

### Negative / trade-offs
- A program outside this module that imports the SDK changes its import
  line and writes `client.Client` where it wrote `bouineapi.Client`.
- Errors returned by the SDK start with `client:` instead of
  `bouineapi:`.
- The code already used the word `client` for other things. Many
  variables, parameters and fields in the code that uses the package are
  called `client`, and the word also names HTTP clients used elsewhere.
  A search for the word finds all of them. Where one of those values is
  in scope, the word `client` refers to that value, so code there cannot
  name a type of the package.

### Risks
- `client` alone does not say which product it belongs to. The import
  path does.

## Alternatives considered

- **`pkg/sdk`**: pairs with `pkg/api` as clearly. Rejected because it
  names the kind of library (a development kit) and not what the code
  does, which is calling the admin API.
- **`pkg/adminclient`**: says exactly what the package is, the client of
  the admin API only. Rejected because it is longer at every use.
- **Renaming `pkg/api` as well**, for example to `pkg/core`, because the
  cache, storage, cluster and server packages use it for more than wire
  types. Rejected for this change: it changes the import line in 228
  files and does not make the pair of names clearer.

## References

- `AGENTS.md` §3.1 and §13; `docs/architecture.md` §2.2 and §16.
- ADR-0027, ADR-0050, ADR-0076, ADR-0077 and ADR-0085 name the old path.
  They are left as written, because a record is immutable once accepted
  (`docs/decisions/README.md`).

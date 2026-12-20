# ADR-0085: The CLI support code lives in internal/cli

- **Status**: Accepted
- **Date**: 2026-12-20
- **Deciders**: @thylong
- **Phase**: tooling
- **Related**: narrows the CLI-only dependency scope of ADR-0077 and
  ADR-0078 from "`cmd/bouine` only" to "`cmd/bouine` and `internal/cli`"
- **Consulted**: (none)
- **Informed**: (none)

## Context

The client-side machinery shared by the `bouine` commands was split
over three packages in an `internal` tree of its own, below the CLI's
directory:

- `cli`: global flags, admin client construction, the remotes file
  model, fan-out, exit codes and fatal handling.
- `view`: the palette, terminal probe and byte formatting shared by
  `status` and `explain`.
- `configdiff`: the config diff engine, used by `bouine config diff`
  and by the daemon's hot reload.

Go lets only code below a directory import what sits under that
directory's `internal` tree. That kept the CLI helpers private to the
binary, but the placement had costs:

- Two `internal/` trees. A helper had to be looked for under `cmd/`
  or at the repository root, and the three packages were small: 1,696
  lines including tests.
- The packages sat outside the coverage report. `codecov.yml` ignores
  `cmd/**`, so nothing measured them. Their package-local statement
  coverage was 46.8% for `cli` and 0% for `view` and `configdiff`.
- A CLI helper named like a daemon layer would have inherited that
  layer's dependency allow-list without anyone choosing it. The depguard
  file patterns (`**/internal/cluster/**` and the like) match at any
  depth, so a `cluster` package in that tree would have been linted as
  the L5 cluster package.

## Decision

1. The three packages merge into one package, `internal/cli`. Its
   surface is the union of the three: the commands reach it through one
   import instead of three.
2. `internal/cli` is not a daemon layer and is not a shared kernel
   (`AGENTS.md` §3.1). It gets its own strict dependency allow-list
   (`cli-support` in `.golangci.yaml` and `lint/depguard.yaml`): the
   standard library, `internal/config`, `pkg/client`, cobra, pflag,
   lipgloss, `golang.org/x/term`, yaml.v3 and the `k8s.io` client
   libraries.
3. No daemon package under `internal/` imports `internal/cli`. The
   depguard rule `no-cli-in-internal` enforces it, so cobra, lipgloss
   and the Kubernetes client libraries cannot reach a daemon layer
   through this package. Two kinds of code import it: the `bouine`
   binary under `cmd/bouine`, and the test support under
   `internal/testutil`, whose `clitest` package builds a bouine-style
   root for the tests of the command packages.
4. `docs/deps.md` restates the scope of the client-go dependency: it
   is never imported by any `internal/*` package other than
   `internal/cli`, and never by `pkg/*`.

## Consequences

### Positive

- One import path covers flags, remotes, fan-out, rendering and the
  config diff. The commands no longer combine three qualifiers.
- The package is part of the coverage report. Its tests are written
  to 100% statement coverage, which removes the gap that the old
  placement hid.
- The boundary between CLI support and daemon layers is now written as
  a lint rule and documented, instead of following from the location
  of a directory.
- A new CLI helper cannot pick up a layer's allow-list by accident.

### Negative / trade-offs

- The compiler no longer stops a daemon package from importing
  `internal/cli`. Any package in the module can import it; the lint
  rule is what keeps `internal/` out. A package outside `internal/`
  and `cmd/` would not be stopped by that rule either.
- The daemon (`cmd/bouine/serve`) imports `internal/cli` for the config
  diff, so the package's dependencies are linked into every build that
  includes the daemon. This is not new: `bouine` is one binary and
  already linked both the CLI and the daemon.
- Every consumer changes its import path: 31 import lines in 28
  files when the package moved.

### Risks

- Someone adds an import of `internal/cli` to a daemon package and
  widens its allow-list to make lint pass. The rule's description names
  ADR-0085, and the change shows in the review of the allow-list.
- The names of the three former packages collide once merged. None
  did: the top-level identifiers of `cli`, `view` and `configdiff`
  were all distinct, and the consumers kept qualifying with `cli.`.

## Alternatives considered

- **Keep the CLI's own `internal` tree.** The compiler enforces the boundary
  and no import changes. Rejected: the helper packages stay split, stay
  outside the coverage report and keep the risk of a name matching a
  layer's allow-list pattern.
- **Move only `configdiff`.** It is a leaf (the standard library and
  `internal/config`) and the daemon uses it, so it has the clearest
  claim to the repository root. Rejected: it leaves two `internal/`
  trees and two of the three packages unmeasured.
- **Sub-packages under `internal/cli/`** (`internal/cli/view` and
  the like). Rejected: one package is enough for this amount of code
  and it still gives the commands a single import.

## References

- `docs/architecture.md` §2.2 (module layout)
- `docs/deps.md` (allow-list rows for cobra, client-go, lipgloss,
  `golang.org/x/term`)
- `.golangci.yaml`, `lint/depguard.yaml` (rules `cli-support`,
  `no-cli-in-internal`)
- ADR-0077 (client-go for the `kube://` transport), ADR-0078
  (`charmbracelet/huh` for `bouine init`)

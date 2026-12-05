# ADR-0081: CI skips the short test hook

- **Status**: Accepted
- **Date**: 2026-12-05
- **Deciders**: @thylong
- **Phase**: tooling
- **Related**: amends the operational rules of `AGENTS.md` §14.4
- **Consulted**: (none)
- **Informed**: (none)

## Context

The `prek` job of `ci.yml` runs `prek run --all-files` so that a hook
bypassed locally still fails the build (`AGENTS.md` §14.4). That set
includes `go-test-short`, which runs `go test -race -count=1 -short ./...`.

On the same commit, as a required check, `test (ubuntu-latest)` already
runs `go test -race -count=1 -coverprofile=coverage.out ./...`. `-short`
only makes tests skip themselves: every use of `testing.Short()` in the
repository is a skip under that flag, and no test runs only in short
mode. The short run is therefore a subset of the full run and can never
fail where the full run passes.

The hook was not free:

- In run 47522178297 (2026-12-05) the hooks of the `prek` job took
  201 s and this one took 136 s of them. The job as a whole took about
  230 s.
- It compiled the same test binaries that `test (ubuntu-latest)` was
  compiling at that moment, in another pod on the same self-hosted host.
  The two jobs start together, so the build cache they share cannot give
  one what the other is still compiling.

## Decision

1. The `prek` job of `ci.yml` runs
   `prek run --all-files --skip go-test-short`.
2. Nothing else changes. The hook stays in the pre-commit stage and
   still runs on every local commit that stages a Go file. In CI,
   `test (ubuntu-latest)` is the gate for Go tests.
3. This is the only sanctioned skip of a hook. `AGENTS.md` §2.11 and
   §14.4 forbid bypassing hooks everywhere else.

## Consequences

### Positive

- The `prek` job spends its time on lint, formatting, module hygiene and
  the file and secret checks instead of a second copy of the test suite.
- One `-race` compile of each change set on the self-hosted host instead
  of two, which also leaves more CPU for the jobs that run next to it.

### Negative / trade-offs

- A test that fails now fails one CI check (`test (ubuntu-latest)` or
  `test (ubuntu-24.04-arm)`) instead of also failing `prek`.
- Readers of `.pre-commit-config.yaml` see a hook that CI does not run.
  A comment on the hook and this ADR carry the reason.

### Risks

- A `prek` binary without `--skip` rejects the option and fails the job.
  It cannot run the wrong set of hooks silently.
- A renamed hook id leaves `go-test-short` matching nothing. prek 0.6.0
  then prints a warning and runs the hook: the suite runs twice again,
  and no check is lost.
- The rule against bypassing hooks depends on this exception staying
  narrow. `AGENTS.md` §14.4 names the one hook, so adding a second skip
  is a visible change to that rule.

## Alternatives considered

- **`SKIP=go-test-short` in the job's environment.** The same result, in
  the form `AGENTS.md` §2.11 forbids for commits. It would read as a
  bypass at the call site.
- **Lint and tests in one job, sharing one compile.** The hooks and the
  test suite would run one after the other in that job, which takes
  longer than two jobs in parallel.
- **Keep the hook and warm the build cache.** A warmer cache does not
  help: the two jobs start at the same time and build the same binaries.
- **Move the hook to a stage that CI does not run.** Local hooks and CI
  read the same file, so a stage that CI skips is a stage that
  `git commit` skips as well.

## References

- `AGENTS.md` §2.11, §8, §14.4
- `.github/workflows/ci.yml`, `.pre-commit-config.yaml`
- CI run 47522178297:
  https://github.com/bouine-cache/bouine/actions/runs/47522178297

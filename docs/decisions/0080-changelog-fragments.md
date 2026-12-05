# ADR-0080: Changelog fragments, one file per pull request

- **Status**: Accepted
- **Date**: 2026-12-05
- **Deciders**: @thylong
- **Phase**: tooling
- **Related**: supersedes the reminder hook of ADR-0062, amends ADR-0079
  (changelog promotion in the release-prepare PR)
- **Consulted**: (none)
- **Informed**: (none)

## Context

Every pull request wrote its release note into `CHANGELOG.md` at the same
place, right under `## [Unreleased]`. Once one pull request merged, each
other open pull request conflicted there. `AGENTS.md` §10 described the
file as conflict-free except for the insertion order of entries; that
exception fired on every set of parallel pull requests. On 2026-12-05,
#987, #988 and #989 were merged one after the other: the four rebases
needed on the way conflicted in `CHANGELOG.md` every time, and in three
of them it was the only conflict.

Resolving a conflict takes a rebase and therefore a force-push. The
ruleset of the `main` branch dismisses stale approvals when new commits
are pushed, so each of these rebases also cancelled the review the pull
request had received.

The pre-push reminder hook of ADR-0062 only warned. Nothing required an
entry, and nothing could, because the only place to put one was the
file every other pull request was editing.

## Decision

1. A release note is a **fragment**: one Markdown file per entry under
   `changelog.d/`, named `<id>.<type>.md`. `<id>` is the pull request or
   issue number, or a unique kebab-case slug when no number exists yet.
   `<type>` is one of `added`, `changed`, `deprecated`, `removed`,
   `fixed` and `security`, the sections of Keep a Changelog 1.1.0. The
   file holds the entry text without its list marker.
2. A pull request with `feat` or `fix` commits **adds at least one
   fragment**. `scripts/changelog-fragments.py check` enforces it in the
   `Changelog fragments` job of `ci.yml` and in the pre-push hook, and
   rejects a malformed fragment. Each check judges a whole change set: in
   CI the pull request's range against `main`, on a push to `main` the
   commits being pushed, and in the hook the current branch against
   `origin/main`. Other pull requests add a fragment when the change
   matters to operators.
3. Feature pull requests do not edit `CHANGELOG.md`. The
   release-prepare PR is the only one that writes it:
   `scripts/changelog-fragments.py assemble` folds every fragment into
   `## [Unreleased]`, then `scripts/changelog-promote.py` cuts the
   section as before (ADR-0079). The cutter refuses to run while
   fragments remain, so a release cannot ship without their entries.
4. The tests of both scripts run in the same CI job.

## Consequences

### Positive

- Two pull requests never edit the same file, so parallel pull requests
  no longer conflict on the changelog, need no rebase for it, and keep
  their approvals.
- A release note is enforced, not merely reminded: a `feat` or `fix`
  pull request without a fragment fails CI with the rule to follow.
- `CHANGELOG.md` keeps its format and its readers; ADR-0079's cut is
  unchanged.

### Negative / trade-offs

- A release note is one more file per pull request.
- Entries are written out of the context of their neighbours. The
  release captain sees them together in the assembled section, inside
  the release-prepare PR.
- Within a section, entries follow file-name order, not importance.
- Nothing stops a pull request from editing `CHANGELOG.md` by hand; only
  the documentation forbids it. Such a pull request keeps the old
  conflict risk for itself.
- A pull request number is unknown before the pull request exists, so
  slugs are allowed. Two pull requests that choose the same slug meet
  the same conflict as any two edits of one file.
- `perf` is not in the required set because `release-pgo.yml` pushes a
  `perf(build)` commit into every release-prepare PR, which would then
  fail the check for a change that needs no entry. A performance change
  that operators should know about relies on its author or reviewer.

### Risks

- The pre-push hook now needs `python3` on every push, where only the
  release-prepare PR did. The script stays on the standard library and
  on syntax that Python 3.8 accepts; a test parses both scripts with
  that grammar.

## Alternatives considered

- **Generate the changelog from Conventional Commits.** No file per pull
  request and no conflict, but the long operator-facing entries and
  their upgrade notes would have to live in commit messages, and it needs
  a generator dependency.
- **Write `[Unreleased]` by hand in the release-prepare PR only.** The
  smallest change, but it loses the detail of each change where the pull
  request body is thin and makes release preparation longer.
- **A `merge=union` attribute on `CHANGELOG.md`.** It keeps both sides
  without asking, but it cannot order them and can duplicate a section
  heading.
- **Split `CHANGELOG.md` by section or by version.** The collision is the
  shared insertion point; splitting moves it, it does not remove it.
- **Decide on the pull request title instead of its commits.** The
  pre-push hook cannot see the title, so the hook and CI would apply two
  different rules.

## References

- `AGENTS.md` §10 and §17, `CONTRIBUTING.md`, `SECURITY.md`,
  `.github/PULL_REQUEST_TEMPLATE.md`
- `scripts/changelog-fragments.py` and its test,
  `scripts/changelog-promote.py`
- `.github/workflows/ci.yml`, `.pre-commit-config.yaml`

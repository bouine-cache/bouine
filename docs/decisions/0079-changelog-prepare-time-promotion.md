# ADR-0079: Changelog promotion in the release-prepare PR

- **Status**: Accepted; amended by ADR-0080 (2026-12-05): the
  release-prepare PR assembles the `changelog.d/` fragments before the cut,
  and the pre-push reminder hook named below is replaced by a blocking
  fragment check
- **Date**: 2026-12-02
- **Deciders**: @thylong
- **Phase**: tooling
- **Related**: supersedes ADR-0062 (changelog automation)
- **Consulted**: (none)
- **Informed**: (none)

## Context

ADR-0062 automated CHANGELOG promotion as a post-release workflow:
after the Release workflow completed on a tag, `changelog-promote.yml`
ran `scripts/changelog-promote.py` on the tagged tree, committed the
cut on a `docs/changelog-<version>` branch, and opened a PR against
`main`.

That design never landed a single automated promotion:

- **The PR step was blocked from day one.** The organization policy
  forbids GitHub Actions from creating or approving pull requests
  (`gh pr create` fails with "GitHub Actions is not permitted to
  create or approve pull requests"; overriding it at the repo level
  returns HTTP 409 "The organization does not allow GitHub Actions to
  create or approve pull requests"). The only promotion PR ever
  merged, #910 for v0.6.4, was created by hand.
- **The bot commit violated the DCO policy.** `git commit -m` without
  `-s` produced promote commits (0.6.5–0.7.2, still on the dead
  `docs/changelog-*` branches) with no `Signed-off-by` trailer, which
  fails the CI `dco` job and AGENTS.md §14.4.
- **The promotion branch was born in conflict.** It is cut from the
  tag while `main` keeps moving; every CHANGELOG entry landing after
  the tag conflicts the PR, and resolving that conflict requires
  splitting pre-tag from post-tag entries by hand inside a 50-line
  conflict hunk. Reproduced with the actual v0.7.2 promotion branch:
  a 3-way merge with the `main` of the next day conflicts immediately.

Net result after six releases: `[Unreleased]` accumulated ~320 lines
of entries belonging to 0.6.5–0.7.2, no versioned sections were ever
created by the automation, and nine `docs/changelog-*` branches piled
up unmerged.

## Decision

The `[Unreleased] -> [X.Y.Z]` cut moves **into the release-prepare PR**
(`chore(release): prepare vX.Y.Z`), committed by the release captain
alongside the chart bump and the work-queue roll, before the tag is
cut:

```
python3 scripts/changelog-promote.py X.Y.Z
```

`scripts/changelog-promote.py` is unchanged — the prepare PR runs the
existing, tested cutter. The tagged tree therefore carries its own
curated release notes, and post-release landing PRs start from a fresh
`[Unreleased]`. Entries landing on `main` while the prepare PR is open
conflict it in the usual way; the resolution (new entries stay in
`[Unreleased]`, the cut stands) happens in review, *before* the
release, with a human already in the loop. The section date is the
cut day; releases here ship the same day the prepare PR merges.

`changelog-promote.yml` becomes a **release verifier** (renamed
"Changelog Release Verify"): after the Release workflow completes on
a tag it checks out the tag and fails unless `CHANGELOG.md` contains
both the `## [X.Y.Z] - <date>` section and a fresh `## [Unreleased]`
heading. It creates no PRs, commits nothing, and runs with read-only
permissions — so it needs no exceptions to the organization's
Actions-PR policy and produces no bot commits.

The pre-push `changelog-reminder` hook from ADR-0062 is unchanged.

## Consequences

### Positive

- No GitHub Actions PR creation, no bot commits, no DCO exception —
  the automation operates entirely within the organization policy.
- The conflict window moves before the release, where the prepare PR
  already gets human review, instead of after it on an unreviewable
  bot PR.
- The tagged tree is self-documenting: `git show v0.7.3:CHANGELOG.md`
  contains the section for 0.7.3 itself.
- The release cannot silently ship an uncut changelog: the verifier
  fails the release workflow run visibly if the cut is missing.

### Negative / trade-offs

- The release captain gains one mechanical step per release (running
  the script), replacing the review of an automated promotion PR that
  never actually arrived.
- The `[X.Y.Z]` date is the prepare day; if the release slips past
  midnight the date can be off by the slip. Accepted: pass the date
  argument if it ever matters.
- An entry landing between the prepare merge and the tag push lands in
  the next version's section. Accepted: same class of edge the
  post-release design had, with a smaller window.

## References

- Supersedes ADR-0062 (changelog automation)
- `scripts/changelog-promote.py` — the cutter, unchanged
- `.github/workflows/changelog-promote.yml` — now the release verifier
- `docs/agents/work-queue.md` — release-prepare claims record the cut

#!/usr/bin/env python3
"""Tests for changelog-fragments.py.

Run: python3 scripts/changelog-fragments_test.py
"""

from __future__ import annotations

import ast
import importlib.util
import subprocess
import sys
import tempfile
from pathlib import Path


def load(name: str, filename: str):
    # The hyphen in the filename prevents a normal import.
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().parent / filename)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


cf = load("changelog_fragments", "changelog-fragments.py")
cp = load("changelog_promote", "changelog-promote.py")

MINIMAL = """\
# Changelog

## [Unreleased]

### Fixed

- Old fix.

## [0.1.0] - 2026-01-01

[Unreleased]: https://github.com/bouine-cache/bouine/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/bouine-cache/bouine/releases/tag/v0.1.0
"""


def use(tmp: Path) -> None:
    cf.ROOT = tmp
    cf.FRAGMENT_DIR = tmp / "changelog.d"
    cf.CHANGELOG = tmp / "CHANGELOG.md"


def fragment(tmp: Path, name: str, text: str) -> None:
    path = tmp / "changelog.d" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def git(tmp: Path, *args: str) -> str:
    identity = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
    result = subprocess.run(["git", "-C", str(tmp), *identity, *args], check=True, capture_output=True, text=True)
    return result.stdout.strip()


def commit(tmp: Path, message: str) -> str:
    (tmp / "work.txt").open("a").write(message + "\n")
    git(tmp, "add", "-A")
    git(tmp, "commit", "-q", "-m", message)
    return git(tmp, "rev-parse", "HEAD")


def repo(tmp: Path) -> str:
    """Create a repository holding MINIMAL and return the base commit."""
    use(tmp)
    cf.CHANGELOG.write_text(MINIMAL)
    git(tmp, "init", "-q")
    return commit(tmp, "chore: base")


def test_read_fragment(tmp: Path) -> None:
    use(tmp)
    fragment(tmp, "989.fixed.md", "A partial response.\n\nSecond paragraph.\n")
    assert cf.read_fragment(cf.FRAGMENT_DIR / "989.fixed.md") == ("fixed", "A partial response.\n\nSecond paragraph.")


def test_read_fragment_rejects_malformed_files(tmp: Path) -> None:
    use(tmp)
    cases = [
        ("989.md", "text", "expected <id>.<type>.md"),
        ("989.bogus.md", "text", "expected <id>.<type>.md"),
        ("989.Fixed.md", "text", "expected <id>.<type>.md"),
        ("989.fixed.txt", "text", "expected <id>.<type>.md"),
        ("989.fixed.md", "\n \n", "the entry text is missing"),
        ("989.fixed.md", "- already a list item", "no list marker"),
    ]
    for name, text, expected in cases:
        fragment(tmp, name, text)
        try:
            cf.read_fragment(cf.FRAGMENT_DIR / name)
        except ValueError as err:
            assert expected in str(err) and f"changelog.d/{name}" in str(err), err
        else:
            raise AssertionError(f"{name} was accepted")


def test_render_indents_continuation_lines() -> None:
    text = "First line.\ncontinued.\n\nSecond paragraph.\n  - nested"
    expected = "- First line.\n  continued.\n\n  Second paragraph.\n    - nested"
    assert cf.render(text) == expected


def entries(**kinds: list[str]) -> dict[str, list[str]]:
    return {kind: kinds.get(kind, []) for kind in cf.SECTIONS}


def test_merge_appends_and_then_creates_sections() -> None:
    body = "\n\n### Fixed\n\n- Old fix.\n\n### Added\n\n- Old feature.\n"
    merged = cf.merge(body, entries(fixed=["- New fix."], changed=["- New behavior."], added=["- New feature."]))
    expected = (
        "\n\n### Fixed\n\n- Old fix.\n- New fix.\n\n"
        "### Added\n\n- Old feature.\n- New feature.\n\n"
        "### Changed\n\n- New behavior.\n"
    )
    assert merged == expected, merged


def test_merge_keeps_unknown_sections_and_headingless_text() -> None:
    body = "\n\nLoose note.\n\n### Performance\n\n- Fast.\n\n### Fixed\n"
    merged = cf.merge(body, entries(fixed=["- New fix."]))
    expected = "\n\nLoose note.\n\n### Performance\n\n- Fast.\n\n### Fixed\n\n- New fix.\n"
    assert merged == expected, merged


def test_merge_on_empty_unreleased_section() -> None:
    assert cf.merge("\n", entries(fixed=["- New fix."])) == "\n\n### Fixed\n\n- New fix.\n"


def test_check_range_requires_a_fragment_for_feat_and_fix(tmp: Path) -> None:
    cases = [
        (["fix: patch the thing"], "no changelog fragment was added"),
        (["chore: tidy", "feat(cache)!: break the API"], "feat(cache)!: break the API"),
        (["fix(scope): patch", "docs: explain it"], "fix(scope): patch"),
        (["perf: faster", "refactor: tidy", "fix mentioned in a chore title"], None),
    ]
    for number, (messages, expected) in enumerate(cases):
        case = tmp / f"case{number}"
        case.mkdir()
        base = repo(case)
        for message in messages:
            commit(case, message)
        errors = cf.check_range(base)
        if expected is None:
            assert not errors, (messages, errors)
        else:
            assert len(errors) == 1 and expected in errors[0] and "AGENTS.md §10" in errors[0], (messages, errors)


def test_check_range_accepts_a_fragment(tmp: Path) -> None:
    base = repo(tmp)
    fragment(tmp, "42.fixed.md", "A fix.\nIts detail.")
    commit(tmp, "fix: patch the thing")
    assert not cf.check_range(base), cf.check_range(base)


def test_check_range_reports_malformed_fragments(tmp: Path) -> None:
    base = repo(tmp)
    fragment(tmp, "42.bogus.md", "text")
    commit(tmp, "fix: patch the thing")
    fragment(tmp, "sub/1.fixed.md", "text")
    commit(tmp, "chore: tidy")
    errors = cf.check_range(base)
    assert [error.split(":")[1].strip() for error in errors] == [
        "expected <id>.<type>.md, type among added, changed, deprecated, removed, fixed, security",
        "fragments live directly under changelog.d/",
    ], errors


def test_check_judges_the_whole_change_set_of_a_branch(tmp: Path) -> None:
    base = repo(tmp)
    git(tmp, "update-ref", "refs/remotes/origin/main", base)
    commit(tmp, "fix: no fragment yet")
    assert cf.main(["changelog-fragments.py", "check"]) == 1
    fragment(tmp, "42.fixed.md", "A fix.")
    commit(tmp, "fix: adds the fragment")
    commit(tmp, "fix: follows up without a second fragment")
    assert cf.main(["changelog-fragments.py", "check"]) == 0


def test_check_without_origin_main(tmp: Path) -> None:
    repo(tmp)
    commit(tmp, "fix: patch the thing")
    assert cf.main(["changelog-fragments.py", "check"]) == 0


def test_scripts_parse_with_the_python38_grammar() -> None:
    for filename in ("changelog-fragments.py", "changelog-promote.py"):
        ast.parse((Path(__file__).resolve().parent / filename).read_text(), feature_version=(3, 8))


def test_assemble_folds_fragments_and_deletes_them(tmp: Path) -> None:
    use(tmp)
    cf.CHANGELOG.write_text(MINIMAL)
    fragment(tmp, "10.fixed.md", "Second fix.")
    fragment(tmp, "2.changed.md", "New behavior.")
    fragment(tmp, "42.fixed.md", "First fix.")
    assert cf.main(["changelog-fragments.py", "assemble"]) == 0
    expected = MINIMAL.replace(
        "## [Unreleased]\n\n### Fixed\n\n- Old fix.\n",
        "## [Unreleased]\n\n### Fixed\n\n- Old fix.\n- Second fix.\n- First fix.\n\n### Changed\n\n- New behavior.\n",
    )
    assert cf.CHANGELOG.read_text() == expected, cf.CHANGELOG.read_text()
    assert not list(cf.FRAGMENT_DIR.iterdir())
    assert cf.main(["changelog-fragments.py", "assemble"]) == 0
    assert cf.CHANGELOG.read_text() == expected


def test_assemble_leaves_everything_alone_on_a_bad_fragment(tmp: Path) -> None:
    use(tmp)
    cf.CHANGELOG.write_text(MINIMAL)
    fragment(tmp, "42.fixed.md", "A fix.")
    fragment(tmp, "empty.fixed.md", "")
    assert cf.main(["changelog-fragments.py", "assemble"]) == 1
    assert cf.CHANGELOG.read_text() == MINIMAL
    assert sorted(path.name for path in cf.FRAGMENT_DIR.iterdir()) == ["42.fixed.md", "empty.fixed.md"]


def test_release_flow_assembles_then_cuts(tmp: Path) -> None:
    use(tmp)
    cf.CHANGELOG.write_text(MINIMAL)
    cp.CHANGELOG = cf.CHANGELOG
    fragment(tmp, "42.added.md", "New feature.")
    assert cp.main(["changelog-promote.py", "0.2.0", "2026-06-15"]) == 1
    assert cf.main(["changelog-fragments.py", "assemble"]) == 0
    assert cp.main(["changelog-promote.py", "0.2.0", "2026-06-15"]) == 0
    assert (
        "## [0.2.0] - 2026-06-15\n\n### Fixed\n\n- Old fix.\n\n### Added\n\n- New feature.\n"
        in cf.CHANGELOG.read_text()
    ), cf.CHANGELOG.read_text()


def main() -> int:
    tests = [
        test_read_fragment,
        test_read_fragment_rejects_malformed_files,
        test_render_indents_continuation_lines,
        test_merge_appends_and_then_creates_sections,
        test_merge_keeps_unknown_sections_and_headingless_text,
        test_merge_on_empty_unreleased_section,
        test_check_range_requires_a_fragment_for_feat_and_fix,
        test_check_range_accepts_a_fragment,
        test_check_range_reports_malformed_fragments,
        test_check_judges_the_whole_change_set_of_a_branch,
        test_check_without_origin_main,
        test_scripts_parse_with_the_python38_grammar,
        test_assemble_folds_fragments_and_deletes_them,
        test_assemble_leaves_everything_alone_on_a_bad_fragment,
        test_release_flow_assembles_then_cuts,
    ]
    failures = 0
    for test in tests:
        with tempfile.TemporaryDirectory() as tmp:
            try:
                if test.__code__.co_argcount:
                    test(Path(tmp))
                else:
                    test()
                print(f"  PASS  {test.__name__}")
            except AssertionError as e:
                print(f"  FAIL  {test.__name__}: {e}")
                failures += 1
            except Exception as e:
                print(f"  ERROR {test.__name__}: {type(e).__name__}: {e}")
                failures += 1
    print(f"\n{len(tests) - failures}/{len(tests)} passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())

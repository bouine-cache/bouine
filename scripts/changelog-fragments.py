#!/usr/bin/env python3
"""changelog-fragments -- check and assemble the changelog fragments.

A changelog fragment is one release-note entry in a file of its own under
changelog.d/, so that two pull requests never edit the same file
(ADR-0080). A fragment is named <id>.<type>.md:

  id    the pull request or issue number, or a unique kebab-case slug
        when no number exists yet
  type  one of added, changed, deprecated, removed, fixed, security
        (the Keep a Changelog 1.1.0 sections, lowercased)

The file holds the entry text without its list marker.

    python3 scripts/changelog-fragments.py check [--base REF]
    python3 scripts/changelog-fragments.py assemble

check: every fragment the range adds or modifies must be well-formed, and
a range with feat or fix commits must add at least one fragment. The range
is REF..HEAD; without --base it is the change set of the current branch
against origin/main, the range its pull request is judged on. Exits 1 on
a violation.

assemble: run in the release-prepare PR, before changelog-promote.py. It
folds every fragment into the [Unreleased] section of CHANGELOG.md under
its section heading, then deletes the fragments. Existing entries keep
their place; a section that does not exist yet is created after the
existing ones, in the Keep a Changelog order.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FRAGMENT_DIR = ROOT / "changelog.d"
CHANGELOG = ROOT / "CHANGELOG.md"

# Keep a Changelog 1.1.0 sections, in the order new sections are created.
SECTIONS = {
    "added": "Added",
    "changed": "Changed",
    "deprecated": "Deprecated",
    "removed": "Removed",
    "fixed": "Fixed",
    "security": "Security",
}
NAME = re.compile(r"([a-z0-9][a-z0-9-]*)\.([a-z]+)\.md")
# Conventional Commits whose pull request must add a fragment.
NOTEWORTHY = re.compile(r"^(feat|fix)(\([^)]*\))?!?:")


def read_fragment(path: Path) -> tuple[str, str]:
    """Return (type, text) of one fragment, raising ValueError if it is malformed."""
    label = f"{FRAGMENT_DIR.name}/{path.name}"
    match = NAME.fullmatch(path.name)
    if not match or match[2] not in SECTIONS:
        raise ValueError(f"{label}: expected <id>.<type>.md, type among {', '.join(SECTIONS)}")
    try:
        text = path.read_text().strip()
    except (OSError, UnicodeDecodeError) as err:
        raise ValueError(f"{label}: cannot be read ({err})") from err
    if not text:
        raise ValueError(f"{label}: the entry text is missing")
    if text.startswith(("- ", "* ")):
        raise ValueError(f"{label}: no list marker, assemble writes it")
    return match[2], text


def render(text: str) -> str:
    """Turn an entry text into the list item written to CHANGELOG.md."""
    first, *rest = text.splitlines()
    return "\n".join(["- " + first, *("" if not line else "  " + line for line in rest)])


def merge(body: str, entries: dict[str, list[str]]) -> str:
    """Fold rendered entries into the text that follows the [Unreleased] heading.

    An entry joins the section of its type when CHANGELOG.md already has
    one; the sections it creates follow the existing ones.
    """
    lines = body.split("\n")
    starts = [i for i, line in enumerate(lines) if line.startswith("### ")]
    preamble = lines[: starts[0]] if starts else lines
    while preamble and preamble[0] == "":
        preamble.pop(0)
    while preamble and preamble[-1] == "":
        preamble.pop()
    blocks = [preamble] if any(preamble) else []
    for start, stop in zip(starts, [*starts[1:], len(lines)]):
        heading = lines[start]
        content = lines[start + 1 : stop]
        while content and content[0] == "":
            content.pop(0)
        while content and content[-1] == "":
            content.pop()
        for kind, title in SECTIONS.items():
            if heading[4:].strip().lower() == title.lower():
                content += entries[kind]
                entries[kind] = []
        blocks.append([heading, *(["", *content] if content else [])])
    for kind, title in SECTIONS.items():
        if entries[kind]:
            blocks.append(["### " + title, "", *entries[kind]])
    text = "\n\n".join("\n".join(block) for block in blocks)
    return f"\n\n{text}\n" if text else "\n"


def git(*args: str) -> str:
    result = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or f"git {args[0]} failed")
    return result.stdout


def fragment_errors(paths: list[Path]) -> list[str]:
    """Return one message per malformed fragment among paths."""
    errors = []
    for path in paths:
        if path.parent != FRAGMENT_DIR:
            errors.append(f"{path.relative_to(ROOT)}: fragments live directly under {FRAGMENT_DIR.name}/")
            continue
        try:
            read_fragment(path)
        except ValueError as err:
            errors.append(str(err))
    return errors


def check_range(base: str, head: str = "HEAD") -> list[str]:
    """Return one message per violation of the range base..head."""
    def changed(status: str) -> list[str]:
        return git(
            "diff", "--name-only", f"--diff-filter={status}", f"{base}...{head}", "--", FRAGMENT_DIR.name
        ).splitlines()

    errors = fragment_errors([ROOT / name for name in changed("d")])
    if changed("A"):
        return errors
    subjects = [
        subject
        for subject in git("log", "--no-merges", "--format=%s", f"{base}..{head}").splitlines()
        if NOTEWORTHY.match(subject)
    ]
    if subjects:
        errors.append(
            "no changelog fragment was added, but the range has feat or fix commits:\n  "
            + "\n  ".join(subjects)
            + f"\nAdd one file per entry under {FRAGMENT_DIR.name}/, named <id>.<type>.md (AGENTS.md §10)."
        )
    return errors


def default_base() -> str | None:
    """Return origin/main when it exists; a branch is checked against its whole change set."""
    exists = subprocess.run(
        ["git", "rev-parse", "--verify", "--quiet", "origin/main"], cwd=ROOT, capture_output=True
    )
    return "origin/main" if exists.returncode == 0 else None


def assemble() -> int:
    paths = sorted(FRAGMENT_DIR.iterdir()) if FRAGMENT_DIR.is_dir() else []
    entries: dict[str, list[str]] = {kind: [] for kind in SECTIONS}
    errors = []
    for path in paths:
        try:
            kind, text = read_fragment(path)
        except ValueError as err:
            errors.append(str(err))
            continue
        entries[kind].append(render(text))
    if errors:
        for error in errors:
            print(f"error: {error}", file=sys.stderr)
        return 1
    if not paths:
        print("no changelog fragments to assemble")
        return 0

    content = CHANGELOG.read_text()
    header, sep, rest = content.partition("## [Unreleased]")
    if not sep:
        print("error: no [Unreleased] section in CHANGELOG.md", file=sys.stderr)
        return 1
    next_version = re.search(r"\n## \[\d", rest)
    cut = next_version.start() if next_version else len(rest)
    CHANGELOG.write_text(header + "## [Unreleased]" + merge(rest[:cut], entries) + rest[cut:])
    for path in paths:
        path.unlink()
    print(f"assembled {len(paths)} fragment(s) into [Unreleased]")
    return 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="changelog-fragments.py")
    commands = parser.add_subparsers(dest="command", required=True)
    check_parser = commands.add_parser("check", help="check the fragments of a range")
    check_parser.add_argument("--base", help="base ref of the range; default: origin/main")
    commands.add_parser("assemble", help="fold the fragments into CHANGELOG.md")
    args = parser.parse_args(argv[1:])

    try:
        if args.command == "assemble":
            return assemble()
        base = args.base or default_base()
        if base is None:
            print("no origin/main: nothing to check")
            return 0
        errors = check_range(base)
    except (RuntimeError, OSError) as err:
        print(f"error: {err}", file=sys.stderr)
        return 1
    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    if errors:
        return 1
    print("OK: changelog fragments")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

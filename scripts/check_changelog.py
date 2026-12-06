"""A PR that changes what a user sees adds its CHANGELOG.md line in the same PR (#650).

    python3 scripts/check_changelog.py <base-ref> [--labels a,b]

Compares the working tree's HEAD with <base-ref>. The PR needs a CHANGELOG.md line when it
changes server/src/, server/Cargo.toml, Dockerfile, deploy/ or a `flags` line in
features.toml, unless it carries the label `no-changelog` (tests, refactors with no visible
change, CI-only work). Every line it adds to CHANGELOG.md names its issue, `(#123)`.
Labels come from --labels or the PR_LABELS environment variable (comma-separated).

Exit codes: 0 when the rule holds, 1 otherwise (with the rule printed).
"""
import argparse
import os
import re
import subprocess
import sys
from typing import Iterable, List, Set

NEEDS_PREFIXES = ("server/src/", "deploy/")
NEEDS_FILES = ("server/Cargo.toml", "Dockerfile")
SKIP_LABEL = "no-changelog"
ISSUE_RE = re.compile(r"#\d+")
RULE = (
    "A PR that changes server/src/, server/Cargo.toml, Dockerfile, deploy/ or a flag in "
    "features.toml adds a line to CHANGELOG.md under [Unreleased] (naming its issue, `(#123)`), "
    "or carries the label `no-changelog`."
)


def needs_changelog(changed: Iterable[str], flag_lines_changed: bool) -> bool:
    """Whether the changed paths (and a changed features.toml flag) need a changelog line."""
    if flag_lines_changed:
        return True
    return any(p.startswith(NEEDS_PREFIXES) or p in NEEDS_FILES for p in changed)


def entry_lines(added: Iterable[str]) -> List[str]:
    """Added CHANGELOG.md entries (list items), each joined with its indented continuation
    lines, without the diff's `+`."""
    entries: List[str] = []
    for l in added:
        if l.startswith(("- ", "* ")):
            entries.append(l.strip())
        elif entries and l.startswith((" ", "\t")) and l.strip():
            entries[-1] += " " + l.strip()
    return entries


def check(changed: Iterable[str], labels: Set[str], changelog_added: List[str], flag_lines_changed: bool) -> List[str]:
    """Problems with the PR, empty when it follows the rule."""
    changed = list(changed)
    problems = []
    entries = entry_lines(changelog_added)
    for line in entries:
        if not ISSUE_RE.search(line):
            problems.append(f"CHANGELOG.md line names no issue: {line.strip()!r}")
    if SKIP_LABEL in labels:
        return problems
    if needs_changelog(changed, flag_lines_changed) and not entries:
        problems.append(RULE)
    return problems


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def _added_and_removed(base: str, path: str) -> List[str]:
    out = _git("diff", base, "HEAD", "--", path)
    return [l for l in out.splitlines() if l[:1] in "+-" and not l.startswith(("+++", "---"))]


def main(argv: List[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("base")
    ap.add_argument("--labels", default=os.environ.get("PR_LABELS", ""))
    a = ap.parse_args(argv)
    labels = {l.strip() for l in a.labels.split(",") if l.strip()}
    changed = [p for p in _git("diff", "--name-only", a.base, "HEAD").splitlines() if p]
    added = [l[1:] for l in _added_and_removed(a.base, "CHANGELOG.md") if l.startswith("+")]
    flags = any(re.match(r"[+-]\s*flags\s*=", l) for l in _added_and_removed(a.base, "features.toml"))
    problems = check(changed, labels, added, flags)
    for p in problems:
        print(p)
    if not problems:
        print(f"changelog: OK ({len(changed)} files changed, labels: {sorted(labels) or 'none'})")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

"""A release tag, server/Cargo.toml and the top CHANGELOG.md entry agree (#650).

    python3 scripts/check_release_version.py v0.1.0            # exit 0 when they agree
    python3 scripts/check_release_version.py v0.1.0 --notes F  # also write the entry to F
    python3 scripts/check_release_version.py --prepare 0.2.0 --date 2026-12-24
        # moves [Unreleased] under ## [0.2.0] - 2026-12-24 and sets server/Cargo.toml

`release.yml` runs the first form before publishing and uses the notes as the release text;
`prepare-release.yml` runs `--prepare`.
"""
import argparse
import re
import sys
from pathlib import Path
from typing import List, Optional

ROOT = Path(__file__).resolve().parent.parent
CARGO = ROOT / "server" / "Cargo.toml"
CHANGELOG = ROOT / "CHANGELOG.md"
SEMVER = re.compile(r"^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$")
HEADING = re.compile(r"^## \[([^\]]+)\]", re.MULTILINE)


def cargo_version(text: str) -> Optional[str]:
    """The [package] version."""
    m = re.search(r'(?ms)^\[package\]\s*$.*?^version\s*=\s*"([^"]+)"', text)
    return m.group(1) if m else None


def set_cargo_version(text: str, version: str) -> str:
    return re.sub(r'(?ms)(^\[package\]\s*$.*?^version\s*=\s*")[^"]+(")', lambda m: m.group(1) + version + m.group(2), text, count=1)


def top_release(changelog: str) -> Optional[str]:
    """The newest released version: the first `## [x.y.z]` heading that is not Unreleased."""
    for v in HEADING.findall(changelog):
        if v.lower() != "unreleased":
            return v
    return None


def notes(changelog: str, version: str) -> str:
    """The body of the `## [version]` entry."""
    m = re.search(rf"^## \[{re.escape(version)}\][^\n]*\n(.*?)(?=^## \[|\Z)", changelog, re.MULTILINE | re.DOTALL)
    return m.group(1).strip() + "\n" if m else ""


def check(tag: str, cargo: str, changelog: str) -> List[str]:
    problems = []
    if not tag.startswith("v") or not SEMVER.match(tag[1:]):
        return [f"tag {tag!r} is not v<major>.<minor>.<patch>"]
    v = tag[1:]
    cv = cargo_version(cargo)
    if cv != v:
        problems.append(f"server/Cargo.toml version is {cv}, the tag says {v}")
    top = top_release(changelog)
    if top != v:
        problems.append(f"the top CHANGELOG.md entry is {top}, the tag says {v}")
    return problems


def prepare(changelog: str, version: str, date: str) -> str:
    """Moves everything under ## [Unreleased] into a new ## [version] - date entry."""
    m = re.search(r"^## \[Unreleased\][^\n]*\n(.*?)(?=^## \[|\Z)", changelog, re.MULTILINE | re.DOTALL)
    if not m:
        raise ValueError("CHANGELOG.md has no ## [Unreleased] section")
    body = m.group(1).strip()
    new = f"## [Unreleased]\n\n## [{version}] - {date}\n\n{body}\n\n"
    return changelog[: m.start()] + new + changelog[m.end():]


def main(argv: List[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("tag", nargs="?")
    ap.add_argument("--notes")
    ap.add_argument("--prepare")
    ap.add_argument("--date")
    a = ap.parse_args(argv)
    cargo = CARGO.read_text(encoding="utf-8")
    log = CHANGELOG.read_text(encoding="utf-8")
    if a.prepare:
        if not SEMVER.match(a.prepare) or not a.date:
            print("--prepare needs x.y.z and --date YYYY-MM-DD")
            return 1
        if a.prepare in HEADING.findall(log):
            print(f"CHANGELOG.md already has {a.prepare}")
            return 1
        CHANGELOG.write_text(prepare(log, a.prepare, a.date), encoding="utf-8")
        CARGO.write_text(set_cargo_version(cargo, a.prepare), encoding="utf-8")
        print(f"prepared {a.prepare} ({a.date})")
        return 0
    if not a.tag:
        ap.error("a tag or --prepare is needed")
    problems = check(a.tag, cargo, log)
    for p in problems:
        print(p)
    if problems:
        return 1
    if a.notes:
        Path(a.notes).write_text(notes(log, a.tag[1:]), encoding="utf-8")
    print(f"{a.tag}: server/Cargo.toml and CHANGELOG.md agree")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

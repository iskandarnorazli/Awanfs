"""Every COPY/ADD source in the Dockerfile exists and is not excluded by .dockerignore (#683).

    python3 scripts/check_dockerfile_sources.py [--dockerfile Dockerfile] [--root .]

A path the image copies but the repository no longer has breaks `docker build`; docker.yml
builds only when Docker files change, so the PR that deletes the path would not see it (#622,
#679). This check runs on every PR in seconds. `COPY --from=<stage>` and URL sources are
skipped. Exit codes: 0 when every source resolves, 1 otherwise (each bad line named).
"""
import argparse
import glob
import json
import os
import re
import shlex
import sys
from pathlib import Path
from typing import List, Tuple


def instructions(text: str) -> List[Tuple[int, str]]:
    """(line number, instruction) for each instruction, continuation lines joined."""
    out: List[Tuple[int, str]] = []
    buf, start = "", 0
    for n, raw in enumerate(text.splitlines(), 1):
        line = raw.rstrip()
        if not buf and (not line.strip() or line.lstrip().startswith("#")):
            continue
        if not buf:
            start = n
        if line.endswith("\\"):
            buf += line[:-1] + " "
            continue
        buf += line
        out.append((start, buf.strip()))
        buf = ""
    if buf:
        out.append((start, buf.strip()))
    return out


def copy_sources(instr: str) -> List[str]:
    """The local sources of a COPY/ADD instruction; [] when it copies from a stage or a URL."""
    word, _, rest = instr.partition(" ")
    if word.upper() not in ("COPY", "ADD"):
        return []
    rest = rest.strip()
    args = json.loads(rest) if rest.startswith("[") else shlex.split(rest)
    flags = [a for a in args if a.startswith("--")]
    if any(f.startswith("--from=") for f in flags):
        return []
    paths = [a for a in args if not a.startswith("--")]
    return [p for p in paths[:-1] if not re.match(r"^[a-z]+://", p) and not p.startswith("git@")]


def _pattern_re(pat: str) -> "re.Pattern[str]":
    pat = pat.strip().strip("/")
    out, i = "", 0
    while i < len(pat):
        if pat.startswith("**", i):
            out += ".*"
            i += 2
            if pat.startswith("/", i):
                out += "/?"
                i += 1
        elif pat[i] == "*":
            out += "[^/]*"
            i += 1
        elif pat[i] == "?":
            out += "[^/]"
            i += 1
        else:
            out += re.escape(pat[i])
            i += 1
    return re.compile(f"^{out}(/.*)?$")


def ignore_rules(text: str) -> List[Tuple[bool, "re.Pattern[str]"]]:
    """(negated, pattern) for each .dockerignore line, in order (the last match wins)."""
    rules = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        neg = line.startswith("!")
        rules.append((neg, _pattern_re(line[1:] if neg else line)))
    return rules


def ignored(rel: str, rules) -> bool:
    out = False
    for neg, rx in rules:
        if rx.match(rel):
            out = not neg
    return out


def problems(dockerfile: str, root: Path, dockerignore: str) -> List[str]:
    rules = ignore_rules(dockerignore)
    bad = []
    for n, instr in instructions(dockerfile):
        for src in copy_sources(instr):
            pattern = src.lstrip("./") if src.startswith("./") else src.lstrip("/")
            matches = sorted(glob.glob(str(root / pattern))) if any(c in pattern for c in "*?[") else ([str(root / pattern)] if (root / pattern).exists() else [])
            if not matches:
                bad.append(f"Dockerfile:{n}: {src} does not exist ({instr})")
                continue
            kept = []
            for m in matches:
                rel = Path(m).relative_to(root).as_posix()
                if Path(m).is_dir():
                    files = [Path(d, f).relative_to(root).as_posix() for d, _, fs in os.walk(m) for f in fs]
                    if any(not ignored(f, rules) for f in files) or (not files and not ignored(rel, rules)):
                        kept.append(rel)
                elif not ignored(rel, rules):
                    kept.append(rel)
            if not kept:
                bad.append(f"Dockerfile:{n}: {src} is excluded by .dockerignore ({instr})")
    return bad


def main(argv: List[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--root", default=str(Path(__file__).resolve().parent.parent))
    ap.add_argument("--dockerfile", default="Dockerfile")
    a = ap.parse_args(argv)
    root = Path(a.root)
    di = root / ".dockerignore"
    found = problems((root / a.dockerfile).read_text(encoding="utf-8"), root, di.read_text(encoding="utf-8") if di.is_file() else "")
    for p in found:
        print(p)
    if not found:
        print(f"{a.dockerfile}: every COPY/ADD source exists")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

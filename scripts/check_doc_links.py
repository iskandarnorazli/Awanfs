"""Every relative link and every repository path in the docs points at something that exists (#624).

    python3 scripts/check_doc_links.py README.md docs

For each Markdown file named (a directory means every `.md` under it; a missing directory is
skipped), checks:
- relative Markdown link targets `[text](path)` and `[text](path#anchor)`: the file or directory
  exists, relative to the Markdown file;
- code spans that name a repository path (they start with a tracked top-level directory, such as
  `server/` or `dist/`, and hold no `<`, `>`, `*`, `$` or space): the path exists from the
  repository root, unless it is in ALLOWED with its reason.
External links (`http:`, `https:`, `mailto:`) and pure anchors (`#...`) are not checked.
Prints `file:line target` for each one that does not exist and exits 1; exits 0 when all exist.
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

TOP_DIRS = ("server/", "deploy/", "dist/", "scripts/", "benchmarks/", "measurements/", "tests/",
            "verification/", ".github/", "docs/")

# Paths named on purpose although they do not exist, with the reason.
ALLOWED = {
    "benchmarks/s3_warp/": "the pre-split path; README.md explains measurement commands still use it",
}

LINK_RE = re.compile(r"(?<!!)\[[^\]]*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
CODE_RE = re.compile(r"`([^`\n]+)`")
FENCE_RE = re.compile(r"^\s*(```|~~~)")


def markdown_files(paths):
    for p in paths:
        full = p if os.path.isabs(p) else os.path.join(ROOT, p)
        if os.path.isdir(full):
            for d, _, files in os.walk(full):
                for f in sorted(files):
                    if f.endswith(".md"):
                        yield os.path.join(d, f)
        elif os.path.isfile(full):
            yield full


def problems(md_path, root=ROOT):
    found = []
    base = os.path.dirname(md_path)
    in_fence = False
    with open(md_path, encoding="utf-8") as fh:
        for n, line in enumerate(fh, 1):
            if FENCE_RE.match(line):
                in_fence = not in_fence
                continue
            if in_fence:
                continue
            for target in LINK_RE.findall(line):
                if target.startswith(("http:", "https:", "mailto:", "#")):
                    continue
                path = target.split("#", 1)[0]
                if path and not os.path.exists(os.path.normpath(os.path.join(base, path))):
                    found.append((n, target))
            for span in CODE_RE.findall(line):
                if not span.startswith(TOP_DIRS) or any(c in span for c in "<>*$ "):
                    continue
                if span in ALLOWED:
                    continue
                # Strip Rust symbol (`::fn_name`) or line-range (`:10` / `:10-20`) suffixes (#866).
                clean = span.split("::", 1)[0]
                clean = re.sub(r":\d+(?:-\d+)?$", "", clean)
                if clean in ALLOWED:
                    continue
                if not os.path.exists(os.path.join(root, clean)):
                    found.append((n, span))
    return found


def main(argv=None):
    args = (argv if argv is not None else sys.argv[1:]) or ["README.md", "docs"]
    bad = []
    for md in markdown_files(args):
        rel = os.path.relpath(md, ROOT)
        bad += [f"{rel}:{n} {t}" for n, t in problems(md)]
    for b in bad:
        print(b)
    if not bad:
        print("doc links: every relative link and repository path exists")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())

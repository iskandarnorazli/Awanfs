"""Every `uses:` in .github/workflows names a 40-character commit SHA with the tag it came from
in a comment (`uses: owner/repo@<sha> # v4.4.0`), so a moved tag cannot change what a job runs
(#627). Local actions (`./...`) and Docker images by digest (`docker://...@sha256:...`) pass.

    python3 scripts/check_action_pins.py [DIR]     # default: .github/workflows; exit 1 on any problem
"""

import re
import sys
from pathlib import Path
from typing import List, Tuple

USES = re.compile(r"""^\s*(?:-\s+)?uses:\s*(['"]?)([^'"\s#]+)\1\s*(#\s*(\S.*))?$""")
PINNED = re.compile(r"^[^@\s]+@[0-9a-f]{40}$")
DIGEST = re.compile(r"^docker://[^@\s]+@sha256:[0-9a-f]{64}$")


def check_text(name: str, text: str) -> Tuple[List[str], int]:
    problems, count = [], 0
    for n, line in enumerate(text.splitlines(), 1):
        m = USES.match(line)
        if not m:
            continue
        count += 1
        ref, comment = m.group(2), m.group(4)
        if ref.startswith("./") or DIGEST.match(ref):
            continue
        if ref.startswith("docker://"):
            problems.append(f"{name}:{n}: {ref}: a Docker image is pinned by @sha256: digest")
        elif not PINNED.match(ref):
            problems.append(f"{name}:{n}: {ref} is not pinned to a 40-character commit SHA")
        elif not comment:
            problems.append(f"{name}:{n}: {ref} has no `# <tag>` comment naming the tag it came from")
    return problems, count


def check_dir(d: Path) -> Tuple[List[str], int]:
    problems, count = [], 0
    for f in sorted(list(d.glob("*.yml")) + list(d.glob("*.yaml"))):
        p, c = check_text(f.name, f.read_text(encoding="utf-8"))
        problems += p
        count += c
    return problems, count


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    d = Path(argv[0]) if argv else Path(__file__).resolve().parent.parent / ".github" / "workflows"
    problems, count = check_dir(d)
    for p in problems:
        print(p)
    print(f"{count} uses: lines checked, {len(problems)} not pinned")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

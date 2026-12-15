"""Enforce exact-reason negative controls across Rust integration tests (#866, P1-07).

    python3 scripts/check_negative_controls.py [server/tests]

Fails (exit 1) when any test file contains:
- bare `assert!(...is_err())` or `prop_assert!(...is_err())` (must match the exact error variant,
  error code, or diagnostic message via `matches!`, `assert_eq!`, or `unwrap_err()`/`expect_err()`
  with a message assertion);
- bare `assert!(!<expr>.status.success())` without inspecting stdout/stderr or exit code within
  the next 6 lines.

Lines carrying `// allow-bare-err: <reason>` are explicitly exempt (for external network/TLS
errors whose platform error string varies across OSes, though even those should prefer checking
`err.is_connect()`/`err.is_request()`).
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

BARE_IS_ERR_RE = re.compile(r"\b(?:prop_)?assert!\s*\([^\n]*\.is_err\(\)")
UNCHECKED_STATUS_RE = re.compile(r"\bassert!\s*\(\s*![A-Za-z0-9_.\(\)]*\.status\.success\(\)")
ALLOW_RE = re.compile(r"//\s*allow-bare-err:\s*\S+")
DETAIL_CHECK_RE = re.compile(
    r"(stderr|stdout|code\(\)|contains\(|assert_eq!|assert_ne!|matches!|status\.code)"
)


def check_file(path, rel_root=ROOT):
    found = []
    rel = os.path.relpath(path, rel_root).replace("\\", "/")
    with open(path, encoding="utf-8") as fh:
        lines = fh.readlines()
    for idx, line in enumerate(lines):
        lineno = idx + 1
        stripped = line.strip()
        if stripped.startswith("//") or ALLOW_RE.search(line):
            continue
        if BARE_IS_ERR_RE.search(line):
            found.append(
                f"{rel}:{lineno}: bare is_err() assertion; match exact error variant/code/message"
            )
            continue
        if UNCHECKED_STATUS_RE.search(line):
            window = "".join(lines[max(0, idx - 2) : min(len(lines), idx + 7)])
            if not DETAIL_CHECK_RE.search(window):
                found.append(
                    f"{rel}:{lineno}: !status.success() without exit-code or stderr assertion nearby"
                )
    return found


def check_dir(tests_dir, rel_root=ROOT):
    found = []
    if not os.path.isdir(tests_dir):
        return [f"{tests_dir}: directory does not exist"]
    for name in sorted(os.listdir(tests_dir)):
        if not name.endswith(".rs"):
            continue
        full = os.path.join(tests_dir, name)
        if os.path.isfile(full):
            found.extend(check_file(full, rel_root=rel_root))
    return found


def main(argv=None):
    args = argv if argv is not None else sys.argv[1:]
    target = args[0] if args else os.path.join(ROOT, "server", "tests")
    found = check_dir(target, rel_root=ROOT) if os.path.isdir(target) else check_file(target, rel_root=ROOT)
    for item in found:
        print(item)
    if not found:
        print("negative controls: zero bare is_err() or stderr-unchecked !status.success() assertions")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())

"""Enforce exact-reason negative controls across Rust tests (#866, P1-07, v0.6.0).

    python3 scripts/check_negative_controls.py [PATH ...]

By default (with no arguments), scans both `server/tests/` and `server/src/` recursively.
Fails (exit 1) when any Rust file contains:
- single-line or multi-line bare `assert!(...is_err())`, `prop_assert!(...is_err())`,
  `assert_eq!(...is_err(), true)`, or `assert_ne!(...is_err(), false)` (must match the exact
  error variant, error code, or diagnostic message via `matches!`, `assert_eq!`, or
  `unwrap_err()`/`expect_err()` with a message/kind assertion);
- bare `assert!(!<expr>.status.success())` without inspecting stdout/stderr or exit code within
  the next 6 lines.

Lines carrying `// allow-bare-err: <reason>` (on any line of the assertion span) are explicitly
exempt (for external network/TLS errors whose platform error string varies across OSes, though
even those should prefer checking `err.is_connect()`/`err.is_request()`).
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

ASSERT_START_RE = re.compile(r"\b(?:prop_)?assert(?:_eq|_ne)?!\s*\(")
BARE_IS_ERR_CALL_RE = re.compile(r"\.is_err\(\)")
UNCHECKED_STATUS_RE = re.compile(r"\bassert!\s*\(\s*![A-Za-z0-9_.\(\)]*\.status\.success\(\)")
ALLOW_RE = re.compile(r"//\s*allow-bare-err:\s*\S+")
DETAIL_CHECK_RE = re.compile(
    r"(stderr|stdout|code\(\)|contains\(|assert_eq!|assert_ne!|matches!|status\.code)"
)


def _strip_line_comment(line):
    in_str = False
    esc = False
    for idx, ch in enumerate(line):
        if esc:
            esc = False
            continue
        if in_str:
            if ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "/" and idx + 1 < len(line) and line[idx + 1] == "/":
            return line[:idx]
    return line


def _balanced_call_end(text, open_paren_idx):
    """Return index of matching `)` for `(` at `open_paren_idx`, or None."""
    depth = 0
    in_str = False
    esc = False
    n = len(text)
    i = open_paren_idx
    while i < n:
        ch = text[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            i += 1
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            nl = text.find("\n", i)
            i = n if nl == -1 else nl + 1
            continue
        if ch == '"':
            in_str = True
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return None


def _is_bare_is_err_assertion(macro_name, arg_text):
    """True when assertion checks `.is_err()` without matching exact error detail."""
    if not BARE_IS_ERR_CALL_RE.search(arg_text):
        return False
    # Ignore if the assertion combines `.is_err()` with an unrelated boolean or is inside a string.
    if macro_name in ("assert!", "prop_assert!"):
        # Extract first top-level argument before any format-message comma.
        first_arg = _first_top_level_arg(arg_text)
        if BARE_IS_ERR_CALL_RE.search(first_arg):
            return True
        return False
    if macro_name == "assert_eq!":
        # Flag assert_eq!(expr.is_err(), true) or assert_eq!(true, expr.is_err()).
        args = _top_level_args(arg_text)
        if len(args) >= 2:
            a0, a1 = args[0].strip(), args[1].strip()
            if (BARE_IS_ERR_CALL_RE.search(a0) and a1 == "true") or (
                a0 == "true" and BARE_IS_ERR_CALL_RE.search(a1)
            ):
                return True
        return False
    if macro_name == "assert_ne!":
        args = _top_level_args(arg_text)
        if len(args) >= 2:
            a0, a1 = args[0].strip(), args[1].strip()
            if (BARE_IS_ERR_CALL_RE.search(a0) and a1 == "false") or (
                a0 == "false" and BARE_IS_ERR_CALL_RE.search(a1)
            ):
                return True
        return False
    return False


def _top_level_args(arg_text):
    parts = []
    start = 0
    depth = 0
    in_str = False
    esc = False
    for i, ch in enumerate(arg_text):
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth = max(0, depth - 1)
        elif ch == "," and depth == 0:
            parts.append(arg_text[start:i])
            start = i + 1
    parts.append(arg_text[start:])
    return parts


def _first_top_level_arg(arg_text):
    return _top_level_args(arg_text)[0]


def check_file(path, rel_root=ROOT):
    found = []
    rel = os.path.relpath(path, rel_root).replace("\\", "/")
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    lines = text.splitlines(keepends=True)

    # 1. Single-line and multi-line bare `.is_err()` assertions.
    flagged_lines = set()
    for m in ASSERT_START_RE.finditer(text):
        start_pos = m.start()
        line_idx = text.count("\n", 0, start_pos)
        # Skip if match starts inside a line comment on that line.
        line_start = text.rfind("\n", 0, start_pos) + 1
        prefix_on_line = text[line_start:start_pos]
        if "//" in _strip_line_comment(prefix_on_line + "//") and "//" in prefix_on_line:
            continue
        open_paren = m.end() - 1
        close_paren = _balanced_call_end(text, open_paren)
        if close_paren is None:
            continue
        span_end_line = text.count("\n", 0, close_paren)
        span_lines = "".join(lines[line_idx : span_end_line + 1])
        if ALLOW_RE.search(span_lines):
            continue
        macro_name = m.group(0).split("(", 1)[0].strip()
        arg_text = text[open_paren + 1 : close_paren]
        # Strip inline comments from arg_text before matching `.is_err()`.
        clean_arg = "\n".join(_strip_line_comment(ln) for ln in arg_text.splitlines())
        if _is_bare_is_err_assertion(macro_name, clean_arg):
            lineno = line_idx + 1
            if lineno not in flagged_lines:
                flagged_lines.add(lineno)
                found.append(
                    f"{rel}:{lineno}: bare is_err() assertion; match exact error variant/code/message"
                )

    # 2. Unchecked !status.success() assertions.
    for idx, line in enumerate(lines):
        lineno = idx + 1
        stripped = line.strip()
        if stripped.startswith("//") or ALLOW_RE.search(line):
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
    for dirpath, dirnames, filenames in os.walk(tests_dir):
        dirnames.sort()
        for name in sorted(filenames):
            if not name.endswith(".rs"):
                continue
            full = os.path.join(dirpath, name)
            if os.path.isfile(full):
                found.extend(check_file(full, rel_root=rel_root))
    return found


def main(argv=None):
    args = argv if argv is not None else sys.argv[1:]
    if args:
        targets = args
    else:
        targets = [
            os.path.join(ROOT, "server", "tests"),
            os.path.join(ROOT, "server", "src"),
        ]
    found = []
    for target in targets:
        if os.path.isdir(target):
            found.extend(check_dir(target, rel_root=ROOT))
        else:
            found.extend(check_file(target, rel_root=ROOT))
    for item in found:
        print(item)
    if not found:
        print("negative controls: zero bare is_err() or stderr-unchecked !status.success() assertions")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())

"""STATE_MACHINES.md stays true: every explicit row names a function and tests that exist.

    python3 scripts/check_state_machines.py [STATE_MACHINES.md]

Exit 1 with one line per problem. An explicit row with no function or no test is a problem
too: "explicit" means the transition function and its tests are there.
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def rows(text):
    """[(machine, status, [(file, fn)], [test])] from the table."""
    out = []
    for line in text.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) < 7 or cells[0] in ("Machine", "") or set(cells[0]) <= {"-"}:
            continue
        status = cells[2].split()[0] if cells[2] else ""
        fns = re.findall(r"`([\w/.]+)::(\w+)`", cells[3])
        tests = re.findall(r"`(\w+)`", cells[4])
        out.append((cells[0], status, fns, tests))
    return out


def problems(text, root=ROOT):
    found = []
    table = rows(text)
    if not table:
        return ["no table rows found"]
    listed_fsm_fns = set()
    sources = {}
    for machine, status, fns, tests in table:
        if status not in ("explicit", "wired", "implicit", "not"):
            found.append(f"{machine}: status {status!r} is not explicit, wired, implicit or not built")
        if status not in ("explicit", "wired"):
            continue
        if not fns:
            found.append(f"{machine}: {status} but no `file::function`")
        if not tests:
            found.append(f"{machine}: {status} but no tests named")
        row_sources = {}
        for path, fn in fns:
            if path.replace("\\", "/") == "server/src/fsm.rs":
                listed_fsm_fns.add(fn)
            full = os.path.join(root, path)
            if not os.path.isfile(full):
                found.append(f"{machine}: {path} does not exist")
                continue
            if path not in sources:
                with open(full, encoding="utf-8") as fh:
                    sources[path] = fh.read()
            src = sources[path]
            row_sources[path] = src
            if not re.search(rf"\bfn {re.escape(fn)}\b", src):
                found.append(f"{machine}: fn {fn} is not in {path}")
        for t in tests:
            if not any(re.search(rf"#\[test\]\s*\n\s*fn {re.escape(t)}\b", s) for s in row_sources.values()):
                found.append(f"{machine}: test {t} is not in {', '.join(row_sources) or 'any named file'}")
    # Bidirectional check (#866, P2-08): every `pub fn *_step` in `server/src/fsm.rs` must have
    # a row in STATE_MACHINES.md so new pure state machines cannot drift out of the table.
    fsm_path = os.path.join(root, "server", "src", "fsm.rs")
    if os.path.isfile(fsm_path):
        if "server/src/fsm.rs" not in sources:
            with open(fsm_path, encoding="utf-8") as fh:
                sources["server/src/fsm.rs"] = fh.read()
        fsm_src = sources["server/src/fsm.rs"]
        for fn in sorted(set(re.findall(r"\bpub\s+fn\s+([a-z0-9_]+_step)\b", fsm_src))):
            if fn not in listed_fsm_fns:
                found.append(f"server/src/fsm.rs::{fn} is not listed in STATE_MACHINES.md")
    return found


def main(argv=None):
    args = argv if argv is not None else sys.argv[1:]
    path = args[0] if args else os.path.join(ROOT, "STATE_MACHINES.md")
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    found = problems(text)
    for p in found:
        print(p)
    if not found:
        print("STATE_MACHINES.md: every explicit row has its function and tests")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())

"""Renders docs/client-compatibility.md from client harness JSON lines (#670).

    python3 scripts/render_client_compat.py results.jsonl --output /tmp/client-compatibility.md
    python3 scripts/render_client_compat.py --diff docs/client-compatibility.md /tmp/client-compatibility.md
"""

import argparse
import datetime
import json
import os
import re
import sys
from collections import Counter, OrderedDict
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple

CLIENTS: Tuple[str, ...] = (
    "aws-cli",
    "boto3",
    "rclone",
    "s3cmd",
    "mc",
    "go-sdk",
    "js-sdk",
    "java-sdk",
    "dotnet-sdk",
    "rust-sdk",
)

TASKS: Tuple[str, ...] = (
    "create_bucket",
    "put_single",
    "put_multipart_20mib",
    "get_range",
    "head",
    "list_v2_prefix_delim",
    "copy",
    "tagging",
    "presigned_get",
    "versioned_delete",
    "delete_bucket",
)


def _esc_cell(text: str) -> str:
    return " ".join(str(text).splitlines()).replace("|", "\\|").strip()


def parse_jsonl(text: str) -> List[dict]:
    """Parse JSON lines into a list of task result dicts."""
    records: List[dict] = []
    for lineno, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSON on line {lineno}: {exc}") from exc
        if not isinstance(obj, dict):
            raise ValueError(f"expected JSON object on line {lineno}")
        records.append(obj)
    return records


def load_known_failures(path: Optional[Path]) -> Dict[Tuple[str, str], str]:
    """Load optional known-failures JSON ({'entries': [{'client', 'task', 'issue'}]})."""
    if path is None or not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    out: Dict[Tuple[str, str], str] = {}
    for entry in data.get("entries", []):
        out[(entry["client"], entry["task"])] = entry.get("issue", "")
    return out


def _parse_mint_json_entries(text: str) -> Optional[List[dict]]:
    """Decode Mint log JSON (JSONL, concatenated objects, or JSON array), skipping banner lines."""
    stripped = text.strip()
    if not stripped:
        return None
    if stripped.startswith("["):
        try:
            data = json.loads(stripped)
            if isinstance(data, list) and all(isinstance(x, dict) and "name" in x and "status" in x for x in data):
                return data
        except json.JSONDecodeError:
            return None

    decoder = json.JSONDecoder()
    idx = 0
    length = len(text)
    entries: List[dict] = []
    while idx < length:
        while idx < length and text[idx].isspace():
            idx += 1
        if idx >= length:
            break
        if text[idx] == "{":
            try:
                obj, end = decoder.raw_decode(text, idx)
            except json.JSONDecodeError:
                return None
            if isinstance(obj, dict) and "name" in obj and "status" in obj:
                entries.append(obj)
            idx = end
            continue
        # Skip non-JSON stdout banner lines (e.g. "Dependency validation complete").
        line_start = text.rfind("\n", 0, idx) + 1
        if text[line_start:idx].strip() == "":
            next_nl = text.find("\n", idx)
            idx = next_nl + 1 if next_nl != -1 else length
            continue
        return None
    return entries or None


def format_mint_summary(mint_text: Optional[str]) -> List[str]:
    """Format optional Mint JSON log or Markdown/text summary lines."""
    if not mint_text or not mint_text.strip():
        return []
    entries = _parse_mint_json_entries(mint_text)
    lines = ["## MinIO Mint summary", ""]
    if entries is not None:
        counts: "OrderedDict[str, Counter]" = OrderedDict()
        totals: Counter = Counter()
        for entry in entries:
            sdk = str(entry["name"]).split(":", 1)[0].strip() or "unknown"
            raw_status = str(entry["status"]).strip().upper()
            if raw_status == "PASS":
                st = "pass"
            elif raw_status == "FAIL":
                st = "fail"
            else:
                st = "skip"
            counts.setdefault(sdk, Counter())[st] += 1
            totals[st] += 1
        lines.append(
            f"{len(entries)} Mint tests: {totals['pass']} passed, "
            f"{totals['fail']} failed, {totals['skip']} skipped."
        )
        lines.append("")
        lines.append("| SDK | pass | fail | skip | total |")
        lines.append("|---|---|---|---|---|")
        for sdk in sorted(counts):
            c = counts[sdk]
            tot = c["pass"] + c["fail"] + c["skip"]
            lines.append(f"| {_esc_cell(sdk)} | {c['pass']} | {c['fail']} | {c['skip']} | {tot} |")
        lines.append("")
        return lines

    # Plain text or markdown report (e.g. mint-report.md from tests/mint/ratchet.py)
    body_lines = []
    for line in mint_text.strip().splitlines():
        if line.startswith("# "):
            continue
        if line.startswith("## "):
            body_lines.append("### " + line[3:])
        else:
            body_lines.append(line)
    while body_lines and not body_lines[0].strip():
        body_lines.pop(0)
    lines.extend(body_lines)
    lines.append("")
    return lines


def render(
    records: Iterable[dict],
    run_id: Optional[str] = None,
    date: Optional[str] = None,
    mint_summary_text: Optional[str] = None,
    known_failures: Optional[Dict[Tuple[str, str], str]] = None,
) -> str:
    """Render compatibility matrix Markdown from task result records."""
    resolved_run_id = run_id or os.environ.get("GITHUB_RUN_ID") or "local"
    resolved_date = date or datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
    known = known_failures or {}

    versions: Dict[str, str] = {}
    results: Dict[Tuple[str, str], Tuple[bool, str]] = {}
    for rec in records:
        client = str(rec.get("client", "")).strip()
        task = str(rec.get("task", "")).strip()
        if not client or not task:
            continue
        if rec.get("version"):
            versions[client] = str(rec["version"]).strip()
        ok = bool(rec.get("ok"))
        err = "" if ok else str(rec.get("error") or "unknown error").strip()
        results[(client, task)] = (ok, err)

    total_pass = 0
    total_fail = 0
    total_not_run = 0
    per_client_stats: Dict[str, Tuple[int, int, int]] = {}
    errors: List[Tuple[str, str, str, str]] = []

    for client in CLIENTS:
        cp = cf = cn = 0
        for task in TASKS:
            entry = results.get((client, task))
            if entry is None:
                cn += 1
            elif entry[0]:
                cp += 1
            else:
                cf += 1
                errors.append((client, task, entry[1], known.get((client, task), "")))
        per_client_stats[client] = (cp, cf, cn)
        total_pass += cp
        total_fail += cf
        total_not_run += cn

    lines = [
        "# Client compatibility",
        "",
        "Generated by `python3 scripts/render_client_compat.py` from "
        "[`tests/clients/`](../tests/clients/) (#670). Do not edit by hand.",
        "",
        f"- **Run ID:** `{_esc_cell(resolved_run_id)}`",
        f"- **Date:** `{_esc_cell(resolved_date)}`",
        f"- **Summary:** {len(CLIENTS)} clients, {len(TASKS)} tasks per client: "
        f"{total_pass} passed, {total_fail} failed, {total_not_run} not run.",
        "",
        "## Client versions",
        "",
        "| Client | Version | Pass | Fail | Not run |",
        "|---|---|---|---|---|",
    ]
    for client in CLIENTS:
        ver = versions.get(client, "not run")
        cp, cf, cn = per_client_stats[client]
        lines.append(f"| {client} | {_esc_cell(ver)} | {cp} | {cf} | {cn} |")

    lines.extend([
        "",
        "## Task matrix",
        "",
        "| Task | " + " | ".join(CLIENTS) + " |",
        "|---|" + "|".join("---" for _ in CLIENTS) + "|",
    ])
    for task in TASKS:
        cells = []
        for client in CLIENTS:
            entry = results.get((client, task))
            if entry is None:
                cells.append("not run")
            elif entry[0]:
                cells.append("pass")
            else:
                cells.append("FAIL")
        lines.append(f"| {task} | " + " | ".join(cells) + " |")
    lines.append("")

    if errors:
        lines.extend([
            "## Errors",
            "",
            "| Client | Task | Issue | Error |",
            "|---|---|---|---|",
        ])
        for client, task, err, issue in errors:
            issue_cell = _esc_cell(issue) if issue else "—"
            lines.append(f"| {client} | {task} | {issue_cell} | {_esc_cell(err)} |")
        lines.append("")

    lines.extend(format_mint_summary(mint_summary_text))
    return "\n".join(lines).rstrip() + "\n"


def unrecorded_failures(
    records: Iterable[dict],
    known_failures: Optional[Iterable[Tuple[str, str]]] = None,
) -> List[str]:
    """Return descriptions of missing cells or unrecorded task failures."""
    known_set: Set[Tuple[str, str]] = set(known_failures or ())
    results: Dict[Tuple[str, str], Tuple[bool, str]] = {}
    for rec in records:
        client = str(rec.get("client", "")).strip()
        task = str(rec.get("task", "")).strip()
        if client and task:
            results[(client, task)] = (bool(rec.get("ok")), str(rec.get("error") or ""))

    problems: List[str] = []
    for client in CLIENTS:
        for task in TASKS:
            entry = results.get((client, task))
            if entry is None:
                if (client, task) not in known_set:
                    problems.append(f"{client}/{task}: not run")
            elif not entry[0]:
                if (client, task) not in known_set:
                    problems.append(f"{client}/{task}: FAIL ({entry[1]})")
    return problems


def _normalize_for_diff(text: str) -> str:
    """Strip Run ID and Date header lines so routine weekly refreshes match if nothing changed."""
    out = []
    for line in text.splitlines():
        if re.match(r"^- \*\*(?:Run ID|Date):\*\*", line):
            continue
        out.append(line)
    return "\n".join(out).strip()


def pages_differ(committed_text: str, generated_text: str) -> bool:
    """Return True if compatibility content differs beyond Run ID and Date."""
    return _normalize_for_diff(committed_text) != _normalize_for_diff(generated_text)


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("input", nargs="?", help="JSONL results path (or - for stdin)")
    ap.add_argument("--output", help="Path to write Markdown output (or - for stdout)")
    ap.add_argument("--run-id", default="", help="GitHub Actions run ID (default: $GITHUB_RUN_ID or 'local')")
    ap.add_argument("--date", default="", help="UTC date YYYY-MM-DD (default: today)")
    ap.add_argument("--mint-summary", default="", help="Optional Mint JSON log or summary markdown/text path")
    ap.add_argument("--known-failures", default="", help="Optional JSON file of recorded known failures")
    ap.add_argument("--check-failures", action="store_true", help="Exit 1 on missing tasks or unrecorded failures")
    ap.add_argument("--diff", nargs=2, metavar=("COMMITTED", "GENERATED"),
                    help="Compare two rendered pages ignoring Run ID and Date")
    ap.add_argument("--github-output", default="", help="Optional GITHUB_OUTPUT path to append changed=true|false")
    args = ap.parse_args(argv)

    if args.diff:
        old_path, new_path = Path(args.diff[0]), Path(args.diff[1])
        old_text = old_path.read_text(encoding="utf-8") if old_path.exists() else ""
        new_text = new_path.read_text(encoding="utf-8")
        changed = pages_differ(old_text, new_text)
        flag = "true" if changed else "false"
        if args.github_output:
            with open(args.github_output, "a", encoding="utf-8") as fh:
                fh.write(f"changed={flag}\n")
        print(f"changed={flag}")
        return 0

    if not args.input:
        ap.error("input JSONL path is required unless --diff is used")

    raw_input = sys.stdin.read() if args.input == "-" else Path(args.input).read_text(encoding="utf-8")
    records = parse_jsonl(raw_input)
    mint_text = None
    if args.mint_summary:
        mp = Path(args.mint_summary)
        if mp.exists():
            mint_text = mp.read_text(encoding="utf-8")

    known = load_known_failures(Path(args.known_failures) if args.known_failures else None)
    rendered = render(
        records,
        run_id=args.run_id or None,
        date=args.date or None,
        mint_summary_text=mint_text,
        known_failures=known,
    )

    if args.output and args.output != "-":
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered, encoding="utf-8")
    else:
        sys.stdout.write(rendered)

    if args.check_failures:
        problems = unrecorded_failures(records, known.keys())
        if problems:
            print("Unrecorded client compatibility failures:", file=sys.stderr)
            for p in problems:
                print(f"  - {p}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

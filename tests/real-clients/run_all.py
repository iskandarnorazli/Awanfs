"""Orchestrates the real-world S3 client integration suite against live AwanFS (#770).

    python3 tests/real-clients/run_all.py \
      --endpoint http://127.0.0.1:9000 \
      --output /tmp/real-clients-results.jsonl \
      --summary /tmp/real-clients-summary.md
"""

import argparse
import json
import os
import subprocess
import sys
import uuid
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parent
SUITES: Tuple[str, ...] = (
    "restic",
    "duckdb",
    "rclone",
    "boto3",
    "go-sdk",
    "js-sdk",
)


def suite_command(suite: str) -> Tuple[List[str], Path]:
    sdir = ROOT / suite
    if suite in ("restic", "duckdb", "rclone", "boto3"):
        return [sys.executable, str(sdir / "run.py")], sdir
    if suite == "go-sdk":
        bin_path = sdir / ("real-go.exe" if sys.platform == "win32" else "real-go")
        if bin_path.exists():
            return [str(bin_path)], sdir
        return ["go", "run", "."], sdir
    if suite == "js-sdk":
        return ["node", str(sdir / "index.mjs")], sdir
    raise ValueError(f"unknown suite {suite!r}")


def parse_suite_output(suite: str, stdout: str, stderr: str, returncode: int) -> List[dict]:
    records: List[dict] = []
    for raw in stdout.splitlines():
        line = raw.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if obj.get("suite") == suite and obj.get("step"):
            records.append(obj)

    if not records:
        detail = (stderr or stdout or f"exit code {returncode}").strip()[-500:]
        records.append({
            "suite": suite,
            "version": "unknown",
            "step": "harness",
            "ok": False,
            "elapsed_s": 0.0,
            "error": detail or "harness produced no JSON output",
        })
    elif returncode != 0 and all(r.get("ok") for r in records):
        detail = (stderr or f"exit code {returncode}").strip()[-500:]
        records.append({
            "suite": suite,
            "version": records[0].get("version", "unknown"),
            "step": "exit_status",
            "ok": False,
            "elapsed_s": 0.0,
            "error": detail or f"non-zero exit code {returncode}",
        })
    return records


def run_suite(suite: str, base_env: Dict[str, str], run_suffix: str, timeout: int) -> List[dict]:
    cmd, cwd = suite_command(suite)
    env = dict(base_env)
    env["AWANFS_BUCKET"] = f"real-{suite}-{run_suffix}"
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return parse_suite_output(suite, proc.stdout, proc.stderr, proc.returncode)
    except Exception as exc:
        return [{
            "suite": suite,
            "version": "unknown",
            "step": "harness",
            "ok": False,
            "elapsed_s": 0.0,
            "error": str(exc),
        }]


def evaluate_results(selected_suites: Sequence[str], records: Sequence[dict]) -> Tuple[bool, List[str]]:
    """Return (all_ok, failure_descriptions)."""
    failures: List[str] = []
    by_suite: Dict[str, List[dict]] = {s: [] for s in selected_suites}
    for rec in records:
        suite = rec.get("suite")
        if suite in by_suite:
            by_suite[suite].append(rec)

    for suite in selected_suites:
        recs = by_suite[suite]
        if not recs:
            failures.append(f"{suite}: no step results recorded")
            continue
        for r in recs:
            if not r.get("ok"):
                failures.append(f"{suite}/{r.get('step', '?')}: {r.get('error') or 'failed'}")
    return (len(failures) == 0), failures


def render_summary(selected_suites: Sequence[str], records: Sequence[dict]) -> str:
    by_suite: Dict[str, List[dict]] = {s: [] for s in selected_suites}
    for rec in records:
        suite = rec.get("suite")
        if suite in by_suite:
            by_suite[suite].append(rec)

    lines = [
        "## Real-World S3 Client Integration Suite (#770)",
        "",
        "| Suite | Version | Steps Passed | Elapsed (s) | Status |",
        "|---|---|---|---|---|",
    ]
    for suite in selected_suites:
        recs = by_suite[suite]
        version = recs[0].get("version", "unknown") if recs else "unknown"
        passed = sum(1 for r in recs if r.get("ok"))
        total = len(recs)
        elapsed = sum(float(r.get("elapsed_s") or 0.0) for r in recs)
        status = "PASS" if total > 0 and passed == total else "FAIL"
        lines.append(f"| `{suite}` | `{version}` | {passed}/{total} | {elapsed:.2f} | {status} |")

    ok, failures = evaluate_results(selected_suites, records)
    if failures:
        lines.extend(["", "### Failures", ""])
        for item in failures:
            lines.append(f"- {item}")
    else:
        lines.extend(["", "All real-world S3 client workflows passed."])
    return "\n".join(lines) + "\n"


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--endpoint", default=os.environ.get("AWANFS_ENDPOINT", "http://127.0.0.1:9000"))
    ap.add_argument("--access-key", default=os.environ.get("AWANFS_ACCESS_KEY", "realclientkey"))
    ap.add_argument("--secret-key", default=os.environ.get("AWANFS_SECRET_KEY", "realclientsecret"))
    ap.add_argument("--region", default=os.environ.get("AWANFS_REGION", "us-east-1"))
    ap.add_argument("--suites", default=",".join(SUITES), help="Comma-separated subset of suites")
    ap.add_argument("--timeout", type=int, default=300, help="Per-suite timeout in seconds")
    ap.add_argument("--output", default="-", help="JSONL output path (or - for stdout)")
    ap.add_argument("--summary", default="", help="Optional Markdown summary output path")
    args = ap.parse_args(argv)

    selected = [s.strip() for s in args.suites.split(",") if s.strip()]
    base_env = os.environ.copy()
    base_env["AWANFS_ENDPOINT"] = args.endpoint
    base_env["AWANFS_ACCESS_KEY"] = args.access_key
    base_env["AWANFS_SECRET_KEY"] = args.secret_key
    base_env["AWANFS_REGION"] = args.region

    run_suffix = uuid.uuid4().hex[:8]
    all_records: List[dict] = []
    for suite in selected:
        print(f"Running real-client suite: {suite}...", file=sys.stderr, flush=True)
        recs = run_suite(suite, base_env, run_suffix, args.timeout)
        passed = sum(1 for r in recs if r.get("ok"))
        print(f"  {suite}: {passed}/{len(recs)} steps passed", file=sys.stderr, flush=True)
        for r in recs:
            if not r.get("ok"):
                print(f"    FAIL {r.get('step')}: {r.get('error')}", file=sys.stderr, flush=True)
        all_records.extend(recs)

    out_text = "".join(json.dumps(r) + "\n" for r in all_records)
    if args.output == "-":
        sys.stdout.write(out_text)
    else:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(out_text, encoding="utf-8")

    summary_md = render_summary(selected, all_records)
    if args.summary:
        sum_path = Path(args.summary)
        sum_path.parent.mkdir(parents=True, exist_ok=True)
        sum_path.write_text(summary_md, encoding="utf-8")

    ok, _ = evaluate_results(selected, all_records)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

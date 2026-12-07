"""Runs all 10 S3 client compatibility harnesses against an AwanFS endpoint (#670).

    python3 tests/clients/run_all.py --endpoint http://127.0.0.1:9000 --output /tmp/client-results.jsonl
"""

import argparse
import json
import os
import subprocess
import sys
import uuid
from pathlib import Path
from typing import Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent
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


def client_command(client: str) -> Tuple[List[str], Path]:
    cdir = ROOT / client
    if client in ("aws-cli", "boto3", "rclone", "s3cmd", "mc"):
        return [sys.executable, str(cdir / "run.py")], cdir
    if client == "go-sdk":
        bin_path = cdir / ("compat-go.exe" if sys.platform == "win32" else "compat-go")
        if bin_path.exists():
            return [str(bin_path)], cdir
        return ["go", "run", "."], cdir
    if client == "js-sdk":
        return ["node", str(cdir / "index.mjs")], cdir
    if client == "java-sdk":
        return ["mvn", "-q", "-B", "exec:java"], cdir
    if client == "dotnet-sdk":
        return ["dotnet", "run", "--no-build", "--configuration", "Release"], cdir
    if client == "rust-sdk":
        bin_path = cdir / "target" / "release" / ("compat-rust.exe" if sys.platform == "win32" else "compat-rust")
        if bin_path.exists():
            return [str(bin_path)], cdir
        return ["cargo", "run", "--release", "--quiet"], cdir
    raise ValueError(f"unknown client {client!r}")


def run_client(client: str, base_env: Dict[str, str], run_suffix: str, timeout: int) -> List[dict]:
    cmd, cwd = client_command(client)
    env = dict(base_env)
    env["AWANFS_BUCKET"] = f"compat-{client}-{run_suffix}"
    records: List[dict] = []
    seen_tasks = set()
    version = "unknown"
    stderr_tail = ""
    crash_reason: Optional[str] = None

    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        for raw in proc.stdout.splitlines():
            line = raw.strip()
            if not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if obj.get("client") == client and obj.get("task"):
                if obj.get("version"):
                    version = str(obj["version"])
                seen_tasks.add(obj["task"])
                records.append(obj)
        stderr_tail = (proc.stderr or "").strip()[-400:]
        if proc.returncode != 0 and len(seen_tasks) < len(TASKS):
            crash_reason = stderr_tail or f"exit code {proc.returncode}"
    except Exception as exc:
        crash_reason = str(exc)

    for task in TASKS:
        if task not in seen_tasks:
            records.append({
                "client": client,
                "version": version,
                "task": task,
                "ok": False,
                "error": crash_reason or "task did not emit a result",
            })
    return records


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--endpoint", default=os.environ.get("AWANFS_ENDPOINT", "http://127.0.0.1:9000"))
    ap.add_argument("--access-key", default=os.environ.get("AWANFS_ACCESS_KEY", "compatkey"))
    ap.add_argument("--secret-key", default=os.environ.get("AWANFS_SECRET_KEY", "compatsecret"))
    ap.add_argument("--region", default=os.environ.get("AWANFS_REGION", "us-east-1"))
    ap.add_argument("--clients", default=",".join(CLIENTS), help="Comma-separated subset of clients")
    ap.add_argument("--timeout", type=int, default=300, help="Per-client timeout in seconds")
    ap.add_argument("--output", default="-", help="JSONL output path (or - for stdout)")
    args = ap.parse_args(argv)

    selected = [c.strip() for c in args.clients.split(",") if c.strip()]
    base_env = os.environ.copy()
    base_env["AWANFS_ENDPOINT"] = args.endpoint
    base_env["AWANFS_ACCESS_KEY"] = args.access_key
    base_env["AWANFS_SECRET_KEY"] = args.secret_key
    base_env["AWANFS_REGION"] = args.region

    run_suffix = uuid.uuid4().hex[:8]
    all_records: List[dict] = []
    for client in selected:
        print(f"Running client harness: {client}...", file=sys.stderr, flush=True)
        recs = run_client(client, base_env, run_suffix, args.timeout)
        passed = sum(1 for r in recs if r.get("ok"))
        print(f"  {client}: {passed}/{len(TASKS)} passed", file=sys.stderr, flush=True)
        all_records.extend(recs)

    out_text = "".join(json.dumps(r) + "\n" for r in all_records)
    if args.output == "-":
        sys.stdout.write(out_text)
    else:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(out_text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())

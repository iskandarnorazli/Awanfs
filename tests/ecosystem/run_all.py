"""Runs all 9 third-party S3 ecosystem compatibility harnesses against AwanFS (#731).

    python3 tests/ecosystem/run_all.py --endpoint http://127.0.0.1:9000 --output /tmp/ecosystem-results.jsonl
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
CONNECTORS: Tuple[str, ...] = (
    "duckdb",
    "polars",
    "pyarrow-s3fs",
    "opendal",
    "object-store",
    "restic",
    "litestream",
    "s5cmd",
    "django-storages",
)


def run_connector(connector: str, base_env: Dict[str, str], run_suffix: str, timeout: int) -> dict:
    cdir = ROOT / connector
    cmd = [sys.executable, str(cdir / "run.py")]
    env = dict(base_env)
    env["AWANFS_BUCKET"] = f"eco-{connector}-{run_suffix}"

    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cdir),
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
            if obj.get("connector") == connector:
                return obj
        detail = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()[-400:]
        return {
            "connector": connector,
            "version": "unknown",
            "ok": False,
            "elapsed_s": None,
            "non_default_flags": "unknown",
            "error": detail or "harness produced no JSON output",
        }
    except Exception as exc:
        return {
            "connector": connector,
            "version": "unknown",
            "ok": False,
            "elapsed_s": None,
            "non_default_flags": "unknown",
            "error": str(exc),
        }


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--endpoint", default=os.environ.get("AWANFS_ENDPOINT", "http://127.0.0.1:9000"))
    ap.add_argument("--access-key", default=os.environ.get("AWANFS_ACCESS_KEY", "compatkey"))
    ap.add_argument("--secret-key", default=os.environ.get("AWANFS_SECRET_KEY", "compatsecret"))
    ap.add_argument("--region", default=os.environ.get("AWANFS_REGION", "us-east-1"))
    ap.add_argument("--connectors", default=",".join(CONNECTORS), help="Comma-separated subset of connectors")
    ap.add_argument("--timeout", type=int, default=300, help="Per-connector timeout in seconds")
    ap.add_argument("--output", default="-", help="JSONL output path (or - for stdout)")
    args = ap.parse_args(argv)

    selected = [c.strip() for c in args.connectors.split(",") if c.strip()]
    base_env = os.environ.copy()
    base_env["AWANFS_ENDPOINT"] = args.endpoint
    base_env["AWANFS_ACCESS_KEY"] = args.access_key
    base_env["AWANFS_SECRET_KEY"] = args.secret_key
    base_env["AWANFS_REGION"] = args.region

    run_suffix = uuid.uuid4().hex[:8]
    records: List[dict] = []
    for connector in selected:
        print(f"Running ecosystem harness: {connector}...", file=sys.stderr, flush=True)
        rec = run_connector(connector, base_env, run_suffix, args.timeout)
        status = "pass" if rec.get("ok") else f"FAIL ({rec.get('error')})"
        print(f"  {connector}: {status}", file=sys.stderr, flush=True)
        records.append(rec)

    out_text = "".join(json.dumps(r) + "\n" for r in records)
    if args.output == "-":
        sys.stdout.write(out_text)
    else:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(out_text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())

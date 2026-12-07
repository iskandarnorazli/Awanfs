"""Shared helpers for Python-based client compatibility runners (#670)."""

import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from typing import Callable, List, Optional, Tuple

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

SINGLE_PAYLOAD = b"hello-awanfs-compat"
RANGE_PAYLOAD = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
RANGE_SLICE_HEADER = "bytes=10-19"
RANGE_EXPECTED = b"ABCDEFGHIJ"
MULTIPART_SIZE = 20 * 1024 * 1024


def env_config() -> dict:
    return {
        "endpoint": os.environ["AWANFS_ENDPOINT"].rstrip("/"),
        "access_key": os.environ["AWANFS_ACCESS_KEY"],
        "secret_key": os.environ["AWANFS_SECRET_KEY"],
        "region": os.environ.get("AWANFS_REGION", "us-east-1"),
        "bucket": os.environ["AWANFS_BUCKET"],
    }


def emit(client: str, version: str, task: str, ok: bool, error: Optional[str] = None) -> None:
    rec = {
        "client": client,
        "version": version,
        "task": task,
        "ok": ok,
        "error": None if ok else (error or "unknown error"),
    }
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()


def run_tasks(client: str, version: str, handlers: dict) -> int:
    failed = 0
    for task in TASKS:
        fn: Callable[[], None] = handlers[task]
        try:
            fn()
            emit(client, version, task, True)
        except Exception as exc:
            failed += 1
            emit(client, version, task, False, str(exc))
    return 1 if failed else 0


def run_cmd(cmd: List[str], env: Optional[dict] = None, check: bool = True) -> subprocess.CompletedProcess:
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if check and proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
        if len(detail) > 400:
            detail = detail[:400] + "..."
        raise RuntimeError(f"{' '.join(cmd[:3])}: {detail}")
    return proc


def fetch_presigned_get(url: str, expected: bytes = SINGLE_PAYLOAD) -> None:
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            if resp.status != 200:
                raise RuntimeError(f"presigned GET HTTP {resp.status}")
            body = resp.read()
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"presigned GET HTTP {exc.code}: {body[:200]}") from exc
    if body != expected:
        raise RuntimeError(f"presigned GET payload mismatch: got {len(body)} bytes")

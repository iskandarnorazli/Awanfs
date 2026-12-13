"""Shared helpers for the real-world S3 client integration suite (#770)."""

import datetime
import hashlib
import hmac
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple
from urllib.parse import urlparse


def env_config() -> dict:
    return {
        "endpoint": os.environ["AWANFS_ENDPOINT"].rstrip("/"),
        "access_key": os.environ["AWANFS_ACCESS_KEY"],
        "secret_key": os.environ["AWANFS_SECRET_KEY"],
        "region": os.environ.get("AWANFS_REGION", "us-east-1"),
        "bucket": os.environ["AWANFS_BUCKET"],
    }


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _sigv4_headers(
    method: str,
    endpoint: str,
    path: str,
    access_key: str,
    secret_key: str,
    region: str,
    payload: bytes = b"",
) -> dict:
    parsed = urlparse(endpoint)
    host = parsed.netloc
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(payload).hexdigest()

    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join([
        method,
        path,
        "",
        canonical_headers,
        signed_headers,
        payload_hash,
    ])
    credential_scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join([
        "AWS4-HMAC-SHA256",
        amz_date,
        credential_scope,
        hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
    ])
    k_date = _sign(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _sign(k_date, region)
    k_service = _sign(k_region, "s3")
    k_signing = _sign(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    authorization = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    return {
        "Host": host,
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload_hash,
        "Authorization": authorization,
    }


def ensure_bucket(cfg: dict) -> None:
    """Create the test bucket via SigV4 PUT if it does not already exist."""
    path = f"/{cfg['bucket']}"
    url = f"{cfg['endpoint']}{path}"
    headers = _sigv4_headers(
        "PUT",
        cfg["endpoint"],
        path,
        cfg["access_key"],
        cfg["secret_key"],
        cfg["region"],
    )
    req = urllib.request.Request(url, data=b"", method="PUT", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            if resp.status not in (200, 204):
                raise RuntimeError(f"create bucket HTTP {resp.status}")
    except urllib.error.HTTPError as exc:
        if exc.code == 409:
            return
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"create bucket HTTP {exc.code}: {body[:200]}") from exc


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def directory_hashes(root: Path) -> Dict[str, str]:
    """Return a sorted map of POSIX relative file path -> SHA-256 hex digest."""
    out: Dict[str, str] = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            rel = p.relative_to(root).as_posix()
            out[rel] = sha256_file(p)
    return out


def verify_directory_hashes(expected_root: Path, actual_root: Path) -> None:
    """Raise RuntimeError if two directory trees differ in file set or content."""
    expected = directory_hashes(expected_root)
    actual = directory_hashes(actual_root)
    missing = sorted(set(expected) - set(actual))
    extra = sorted(set(actual) - set(expected))
    mismatched = sorted(k for k in set(expected) & set(actual) if expected[k] != actual[k])
    if missing or extra or mismatched:
        parts = []
        if missing:
            parts.append(f"missing={missing[:5]}")
        if extra:
            parts.append(f"extra={extra[:5]}")
        if mismatched:
            parts.append(f"mismatched={mismatched[:5]}")
        raise RuntimeError("directory tree mismatch: " + ", ".join(parts))


def deterministic_bytes(seed: int, size: int) -> bytes:
    """Generate fast, non-trivial deterministic bytes of exact length `size`."""
    if size <= 0:
        return b""
    block = hashlib.sha256(f"awanfs-real-client-{seed}".encode("utf-8")).digest()
    buf = bytearray()
    counter = 0
    while len(buf) < size:
        chunk = hashlib.sha256(block + counter.to_bytes(4, "big")).digest()
        buf.extend(chunk)
        counter += 1
    return bytes(buf[:size])


def emit(
    suite: str,
    version: str,
    step: str,
    ok: bool,
    elapsed_s: float,
    error: Optional[str] = None,
) -> None:
    rec = {
        "suite": suite,
        "version": version,
        "step": step,
        "ok": ok,
        "elapsed_s": round(elapsed_s, 3),
        "error": None if ok else (error or "unknown error"),
    }
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()


def run_steps(
    suite: str,
    version_fn: Callable[[], str],
    steps: List[Tuple[str, Callable[[], None]]],
) -> int:
    try:
        version = version_fn()
    except Exception as exc:
        emit(suite, "unknown", "version_probe", False, 0.0, f"version probe failed: {exc}")
        return 1

    failed = 0
    for step_name, fn in steps:
        start = time.monotonic()
        try:
            fn()
            emit(suite, version, step_name, True, time.monotonic() - start)
        except Exception as exc:
            failed += 1
            emit(suite, version, step_name, False, time.monotonic() - start, str(exc))
    return 1 if failed else 0


def run_cmd(
    cmd: List[str],
    env: Optional[dict] = None,
    cwd: Optional[Path] = None,
    check: bool = True,
    timeout: int = 300,
) -> subprocess.CompletedProcess:
    proc = subprocess.run(
        cmd,
        env=env,
        cwd=str(cwd) if cwd is not None else None,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
        if len(detail) > 600:
            detail = detail[-600:]
        raise RuntimeError(f"{' '.join(cmd[:4])}: {detail}")
    return proc

"""Shared helpers for third-party ecosystem compatibility harnesses (#731)."""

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
from typing import Callable, List, Optional, Sequence, Union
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


def emit(
    connector: str,
    version: str,
    ok: bool,
    elapsed_s: Optional[float],
    non_default_flags: Union[str, Sequence[str]],
    error: Optional[str] = None,
) -> None:
    rec = {
        "connector": connector,
        "version": version,
        "ok": ok,
        "elapsed_s": round(elapsed_s, 3) if elapsed_s is not None else None,
        "non_default_flags": list(non_default_flags)
        if isinstance(non_default_flags, (list, tuple))
        else str(non_default_flags),
        "error": None if ok else (error or "unknown error"),
    }
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()


def run_connector(
    connector: str,
    version_fn: Callable[[], str],
    non_default_flags: Union[str, Sequence[str]],
    fn: Callable[[], None],
) -> int:
    try:
        version = version_fn()
    except Exception as exc:
        version = "unknown"
        emit(connector, version, False, 0.0, non_default_flags, f"version probe failed: {exc}")
        return 1

    start = time.monotonic()
    try:
        fn()
        elapsed = time.monotonic() - start
        emit(connector, version, True, elapsed, non_default_flags)
        return 0
    except Exception as exc:
        elapsed = time.monotonic() - start
        emit(connector, version, False, elapsed, non_default_flags, str(exc))
        return 1


def run_cmd(
    cmd: List[str],
    env: Optional[dict] = None,
    check: bool = True,
    timeout: int = 180,
) -> subprocess.CompletedProcess:
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout)
    if check and proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
        if len(detail) > 500:
            detail = detail[:500] + "..."
        raise RuntimeError(f"{' '.join(cmd[:3])}: {detail}")
    return proc

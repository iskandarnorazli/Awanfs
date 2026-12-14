#!/usr/bin/env python3
"""Continuous live soak driver, JBOD/EC + cluster verifier, and ENOSPC recovery harness (#769).

Pure Python 3 standard library implementation (zero external pip dependencies) with built-in
AWS SigV4 signing, Prometheus `/_awanfs/metrics` scraping, RSS and open-FD sampling, p99
latency tracking, warm-restart integrity verification, disk-full (ENOSPC) exhaustion and
compaction reclamation testing, 4-drive JBOD + Reed-Solomon EC degraded-read verification,
and 5-stage chained 24h soak orchestration.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, field
import datetime
import hashlib
import hmac
import http.client
import json
import math
import os
import platform
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import quote, urlparse
import xml.etree.ElementTree as ET


DEFAULT_ACCESS_KEY = "awanfs-soak-access-key"
DEFAULT_SECRET_KEY = "awanfs-soak-secret-key-0123456789abcdef"
DEFAULT_REGION = "us-east-1"
DEFAULT_BUCKET = "soak-bucket"
EC_BUCKET = "soak-ec-bucket"
ENOSPC_BUCKET = "soak-enospc-bucket"

# Small object sizes for mixed workload (bytes)
SMALL_OBJECT_SIZES = (0, 64, 4096, 32768, 131072, 262144)


@dataclass(frozen=True)
class CeilingConfig:
    """Hard operational stability ceilings asserted at the end of a soak run."""

    max_rss_mb: float = 1024.0
    max_rss_slope_mb_per_min: float = 8.0
    max_rss_growth_mb: float = 256.0
    max_fd_count: int = 1024
    max_fd_delta: int = 128
    max_p99_ms: float = 2000.0
    max_p99_drift_ratio: float = 4.0
    require_reclamation: bool = False


@dataclass
class ResourceSample:
    elapsed_s: float
    rss_mb: float
    fd_count: int
    p99_ms: float
    bytes_pending_reclaim: int = 0
    volume_used_bytes: int = 0


@dataclass
class CeilingResult:
    passed: bool
    violations: List[str] = field(default_factory=list)
    summary: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class StagePlan:
    stage: int
    kind: str  # "single_node" or "multi_drive_cluster"
    resume_from_previous: bool
    run_enospc: bool
    run_cluster_tests: bool
    duration_minutes: float
    description: str


def build_stage_plan(stage: int, duration_minutes: float) -> StagePlan:
    """Return the deterministic execution plan for chained 24h soak stages 1..5."""
    if stage < 1 or stage > 5:
        raise ValueError(f"stage must be between 1 and 5, got {stage}")
    if duration_minutes <= 0:
        raise ValueError(f"duration_minutes must be positive, got {duration_minutes}")
    if stage == 1:
        return StagePlan(
            stage=1,
            kind="single_node",
            resume_from_previous=False,
            run_enospc=False,
            run_cluster_tests=False,
            duration_minutes=duration_minutes,
            description="Single-node soak part 1 (fresh data-dir, mixed load, restart, compaction)",
        )
    if stage == 2:
        return StagePlan(
            stage=2,
            kind="single_node",
            resume_from_previous=True,
            run_enospc=True,
            run_cluster_tests=False,
            duration_minutes=duration_minutes,
            description="Single-node soak part 2 (warm restart from stage 1, ENOSPC exhaustion & recovery)",
        )
    if stage == 3:
        return StagePlan(
            stage=3,
            kind="multi_drive_cluster",
            resume_from_previous=False,
            run_enospc=False,
            run_cluster_tests=True,
            duration_minutes=duration_minutes,
            description="Multi-drive JBOD + Reed-Solomon EC & multi-node cluster soak part 1",
        )
    if stage == 4:
        return StagePlan(
            stage=4,
            kind="multi_drive_cluster",
            resume_from_previous=True,
            run_enospc=False,
            run_cluster_tests=True,
            duration_minutes=duration_minutes,
            description="Multi-drive JBOD + Reed-Solomon EC & multi-node cluster soak part 2",
        )
    return StagePlan(
        stage=5,
        kind="multi_drive_cluster",
        resume_from_previous=True,
        run_enospc=False,
        run_cluster_tests=True,
        duration_minutes=duration_minutes,
        description="Multi-drive JBOD + Reed-Solomon EC & multi-node cluster soak part 3 (final convergence)",
    )


def compute_percentile(values: Sequence[float], pct: float) -> float:
    """Compute percentile (0..100) with linear nearest-rank interpolation."""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (pct / 100.0) * (len(ordered) - 1)
    lo = int(math.floor(rank))
    hi = int(math.ceil(rank))
    if lo == hi:
        return float(ordered[lo])
    frac = rank - lo
    return float(ordered[lo] + (ordered[hi] - ordered[lo]) * frac)


def compute_linear_slope(xs: Sequence[float], ys: Sequence[float]) -> float:
    """Compute ordinary least-squares slope dy/dx; returns 0.0 for < 2 points or flat x."""
    n = len(xs)
    if n < 2 or n != len(ys):
        return 0.0
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    num = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
    den = sum((x - mean_x) ** 2 for x in xs)
    if den <= 1e-12:
        return 0.0
    return num / den


def evaluate_ceilings(
    samples: Sequence[ResourceSample],
    integrity_failures: int,
    reclamation_verified: bool,
    config: CeilingConfig,
) -> CeilingResult:
    """Evaluate hard soak ceilings on resource samples, integrity, and reclamation."""
    violations: List[str] = []

    if integrity_failures > 0:
        violations.append(
            f"integrity failure: {integrity_failures} SHA-256 mismatch(es) or lost committed key(s)"
        )

    if config.require_reclamation and not reclamation_verified:
        violations.append("reclamation failure: deleted bytes were not reclaimed after compaction")

    summary: Dict[str, Any] = {
        "sample_count": len(samples),
        "integrity_failures": integrity_failures,
        "reclamation_verified": reclamation_verified,
    }

    if not samples:
        return CeilingResult(passed=len(violations) == 0, violations=violations, summary=summary)

    # Skip initial warmup slice (first 20% of samples, at least 1 when >= 5 samples) for slope/delta.
    warmup_idx = max(1, len(samples) // 5) if len(samples) >= 5 else 0
    post_warmup = samples[warmup_idx:]

    rss_values = [s.rss_mb for s in samples if s.rss_mb >= 0.0]
    post_rss = [s.rss_mb for s in post_warmup if s.rss_mb >= 0.0]
    if rss_values:
        max_rss = max(rss_values)
        summary["max_rss_mb"] = round(max_rss, 2)
        if max_rss > config.max_rss_mb:
            violations.append(
                f"RSS ceiling exceeded: peak {max_rss:.2f} MiB > limit {config.max_rss_mb:.2f} MiB"
            )

    if len(post_rss) >= 2:
        xs_min = [s.elapsed_s / 60.0 for s in post_warmup if s.rss_mb >= 0.0]
        slope_mb_per_min = compute_linear_slope(xs_min, post_rss)
        rss_growth = post_rss[-1] - post_rss[0]
        summary["post_warmup_rss_slope_mb_per_min"] = round(slope_mb_per_min, 4)
        summary["post_warmup_rss_growth_mb"] = round(rss_growth, 2)
        if slope_mb_per_min > config.max_rss_slope_mb_per_min and rss_growth > 8.0:
            violations.append(
                f"RSS growth slope exceeded: {slope_mb_per_min:.3f} MiB/min > "
                f"limit {config.max_rss_slope_mb_per_min:.3f} MiB/min (growth {rss_growth:.2f} MiB)"
            )
        if rss_growth > config.max_rss_growth_mb:
            violations.append(
                f"RSS post-warmup growth exceeded: +{rss_growth:.2f} MiB > "
                f"limit {config.max_rss_growth_mb:.2f} MiB"
            )

    fd_values = [s.fd_count for s in samples if s.fd_count >= 0]
    post_fds = [s.fd_count for s in post_warmup if s.fd_count >= 0]
    if fd_values:
        max_fd = max(fd_values)
        summary["max_fd_count"] = max_fd
        if max_fd > config.max_fd_count:
            violations.append(
                f"FD ceiling exceeded: peak {max_fd} FDs > limit {config.max_fd_count}"
            )
    if len(post_fds) >= 2:
        fd_delta = max(post_fds) - post_fds[0]
        summary["post_warmup_fd_delta"] = fd_delta
        if fd_delta > config.max_fd_delta:
            violations.append(
                f"FD leak detected: post-warmup delta +{fd_delta} FDs > limit {config.max_fd_delta}"
            )

    p99_values = [s.p99_ms for s in samples if s.p99_ms > 0.0]
    if p99_values:
        max_p99 = max(p99_values)
        summary["max_p99_ms"] = round(max_p99, 2)
        if max_p99 > config.max_p99_ms:
            violations.append(
                f"p99 latency ceiling exceeded: peak {max_p99:.2f} ms > limit {config.max_p99_ms:.2f} ms"
            )
    if len(p99_values) >= 4:
        split = max(1, len(p99_values) // 3)
        baseline_p99 = sum(p99_values[:split]) / split
        late_p99 = sum(p99_values[-split:]) / split
        # Floor baseline at 5ms so sub-millisecond jitter does not false-trigger ratio checks.
        effective_baseline = max(baseline_p99, 5.0)
        drift_ratio = late_p99 / effective_baseline
        summary["p99_baseline_ms"] = round(baseline_p99, 2)
        summary["p99_late_ms"] = round(late_p99, 2)
        summary["p99_drift_ratio"] = round(drift_ratio, 2)
        if drift_ratio > config.max_p99_drift_ratio and late_p99 > 25.0:
            violations.append(
                f"p99 latency drift exceeded: late {late_p99:.2f} ms vs baseline {baseline_p99:.2f} ms "
                f"(ratio {drift_ratio:.2f}x > limit {config.max_p99_drift_ratio:.2f}x)"
            )

    return CeilingResult(passed=len(violations) == 0, violations=violations, summary=summary)


def run_negative_controls() -> Tuple[bool, List[str]]:
    """Prove that injected RSS leak, FD leak, SHA-256 corruption, and p99 drift all FAIL ceilings."""
    cfg = CeilingConfig(
        max_rss_mb=512.0,
        max_rss_slope_mb_per_min=5.0,
        max_rss_growth_mb=64.0,
        max_fd_count=512,
        max_fd_delta=32,
        max_p99_ms=500.0,
        max_p99_drift_ratio=3.0,
        require_reclamation=True,
    )
    baseline = [
        ResourceSample(elapsed_s=float(i * 60), rss_mb=64.0 + (i % 2) * 0.5, fd_count=28 + (i % 2), p99_ms=12.0)
        for i in range(10)
    ]

    checks: List[str] = []
    ok = True

    base_res = evaluate_ceilings(baseline, integrity_failures=0, reclamation_verified=True, config=cfg)
    if not base_res.passed:
        ok = False
        checks.append(f"FAIL baseline unexpectedly rejected: {base_res.violations}")
    else:
        checks.append("PASS baseline accepted")

    # 1. Injected RSS leak (+15 MiB/min)
    rss_leak = [
        ResourceSample(elapsed_s=float(i * 60), rss_mb=64.0 + i * 15.0, fd_count=28, p99_ms=12.0)
        for i in range(10)
    ]
    res_rss = evaluate_ceilings(rss_leak, integrity_failures=0, reclamation_verified=True, config=cfg)
    if res_rss.passed:
        ok = False
        checks.append("FAIL negative-control (RSS leak) was NOT caught")
    else:
        checks.append(f"PASS negative-control (RSS leak) caught: {res_rss.violations[0]}")

    # 2. Injected FD leak (+10 FDs/sample)
    fd_leak = [
        ResourceSample(elapsed_s=float(i * 60), rss_mb=64.0, fd_count=28 + i * 10, p99_ms=12.0)
        for i in range(10)
    ]
    res_fd = evaluate_ceilings(fd_leak, integrity_failures=0, reclamation_verified=True, config=cfg)
    if res_fd.passed:
        ok = False
        checks.append("FAIL negative-control (FD leak) was NOT caught")
    else:
        checks.append(f"PASS negative-control (FD leak) caught: {res_fd.violations[0]}")

    # 3. Injected SHA-256 corruption
    res_corrupt = evaluate_ceilings(baseline, integrity_failures=1, reclamation_verified=True, config=cfg)
    if res_corrupt.passed:
        ok = False
        checks.append("FAIL negative-control (SHA-256 corruption) was NOT caught")
    else:
        checks.append(f"PASS negative-control (SHA-256 corruption) caught: {res_corrupt.violations[0]}")

    # 4. Injected p99 latency drift
    p99_drift = [
        ResourceSample(
            elapsed_s=float(i * 60),
            rss_mb=64.0,
            fd_count=28,
            p99_ms=10.0 if i < 6 else 120.0,
        )
        for i in range(10)
    ]
    res_p99 = evaluate_ceilings(p99_drift, integrity_failures=0, reclamation_verified=True, config=cfg)
    if res_p99.passed:
        ok = False
        checks.append("FAIL negative-control (p99 drift) was NOT caught")
    else:
        checks.append(f"PASS negative-control (p99 drift) caught: {res_p99.violations[0]}")

    return ok, checks


def generate_payload(seed: int, key: str, gen: int, size: int) -> Tuple[bytes, str]:
    """Generate a deterministic payload of `size` bytes and its hex SHA-256 digest."""
    if size == 0:
        return b"", hashlib.sha256(b"").hexdigest()
    header = f"awanfs-soak:{seed}:{key}:{gen}:{size}:".encode("ascii")
    h = hashlib.sha256(header).digest()
    tile_parts = bytearray()
    counter = 0
    target_tile = min(size, 4096)
    while len(tile_parts) < target_tile:
        tile_parts.extend(hashlib.sha256(h + counter.to_bytes(4, "little")).digest())
        counter += 1
    tile = bytes(tile_parts[:target_tile])
    reps, rem = divmod(size, len(tile))
    data = (tile * reps) + tile[:rem]
    if len(data) >= len(header):
        data = header + data[len(header) :]
    return data, hashlib.sha256(data).hexdigest()


def parse_prometheus_metrics(text: str) -> Dict[str, float]:
    """Parse unlabelled Prometheus gauge/counter lines into a dict."""
    metrics: Dict[str, float] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        name = parts[0]
        if "{" in name:
            continue
        try:
            metrics[name] = float(parts[1])
        except ValueError:
            continue
    return metrics


def parse_list_objects_v2(xml_bytes: bytes) -> Tuple[List[Tuple[str, int]], bool, Optional[str]]:
    """Parse an S3 ListObjectsV2 XML body into ([(key, size)], is_truncated, next_token)."""
    root = ET.fromstring(xml_bytes)

    def strip_ns(tag: str) -> str:
        return tag.split("}", 1)[1] if "}" in tag else tag

    items: List[Tuple[str, int]] = []
    is_truncated = False
    next_token: Optional[str] = None
    for child in root:
        tag = strip_ns(child.tag)
        if tag == "IsTruncated":
            is_truncated = (child.text or "").strip().lower() == "true"
        elif tag == "NextContinuationToken":
            next_token = (child.text or "").strip() or None
        elif tag == "Contents":
            k = ""
            sz = 0
            for sub in child:
                sub_tag = strip_ns(sub.tag)
                if sub_tag == "Key":
                    k = sub.text or ""
                elif sub_tag == "Size":
                    sz = int((sub.text or "0").strip())
            items.append((k, sz))
    return items, is_truncated, next_token


def extract_xml_tag(xml_bytes: bytes, tag_name: str) -> Optional[str]:
    """Extract the text of the first matching XML tag (ignoring namespaces)."""
    root = ET.fromstring(xml_bytes)
    for elem in root.iter():
        name = elem.tag.split("}", 1)[1] if "}" in elem.tag else elem.tag
        if name == tag_name:
            return (elem.text or "").strip()
    return None


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def sign_v4_headers(
    method: str,
    host: str,
    path: str,
    query: str,
    body: bytes,
    access_key: str,
    secret_key: str,
    region: str = DEFAULT_REGION,
    extra_headers: Optional[Dict[str, str]] = None,
    now_utc: Optional[datetime.datetime] = None,
) -> Dict[str, str]:
    """Build AWS Signature Version 4 headers using Python stdlib only."""
    now = now_utc or datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()

    headers: Dict[str, str] = {
        "host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    if extra_headers:
        for k, v in extra_headers.items():
            headers[k.lower()] = v.strip()

    # Canonical query string: sort by key, then value.
    canonical_query = ""
    if query:
        pairs: List[Tuple[str, str]] = []
        for part in query.split("&"):
            if "=" in part:
                k, v = part.split("=", 1)
                pairs.append((quote(k, safe="-_.~"), quote(v, safe="-_.~")))
            elif part:
                pairs.append((quote(part, safe="-_.~"), ""))
        pairs.sort()
        canonical_query = "&".join(f"{k}={v}" for k, v in pairs)

    sorted_keys = sorted(headers.keys())
    canonical_headers = "".join(f"{k}:{headers[k]}\n" for k in sorted_keys)
    signed_headers = ";".join(sorted_keys)

    canonical_uri = quote(path, safe="/-_.~")
    canonical_request = "\n".join(
        [method.upper(), canonical_uri, canonical_query, canonical_headers, signed_headers, payload_hash]
    )

    credential_scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )

    k_date = _hmac_sha256(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, "s3")
    k_signing = _hmac_sha256(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    auth_header = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )

    out_headers = dict(headers)
    out_headers["authorization"] = auth_header
    return out_headers


class S3Client:
    """Minimal stdlib S3 HTTP client with AWS SigV4 signing."""

    def __init__(
        self,
        endpoint: str,
        access_key: str = DEFAULT_ACCESS_KEY,
        secret_key: str = DEFAULT_SECRET_KEY,
        region: str = DEFAULT_REGION,
        timeout: float = 30.0,
    ) -> None:
        parsed = urlparse(endpoint)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or 80
        self.host_header = f"{self.host}:{self.port}"
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.timeout = timeout

    def request(
        self,
        method: str,
        path: str,
        query: str = "",
        body: bytes = b"",
        extra_headers: Optional[Dict[str, str]] = None,
        signed: bool = True,
    ) -> Tuple[int, Dict[str, str], bytes, float]:
        t0 = time.perf_counter()
        if signed:
            headers = sign_v4_headers(
                method=method,
                host=self.host_header,
                path=path,
                query=query,
                body=body,
                access_key=self.access_key,
                secret_key=self.secret_key,
                region=self.region,
                extra_headers=extra_headers,
            )
        else:
            headers = {"host": self.host_header}
            if extra_headers:
                headers.update(extra_headers)
        if body:
            headers["content-length"] = str(len(body))

        target = f"{path}?{query}" if query else path
        conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        try:
            conn.request(method.upper(), target, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            return resp.status, resp_headers, data, elapsed_ms
        finally:
            conn.close()

    def create_bucket(self, bucket: str) -> int:
        status, _, _, _ = self.request("PUT", f"/{bucket}")
        return status

    def put_object(self, bucket: str, key: str, data: bytes) -> Tuple[int, float]:
        status, _, _, ms = self.request("PUT", f"/{bucket}/{key}", body=data)
        return status, ms

    def get_object(
        self, bucket: str, key: str, byte_range: Optional[Tuple[int, int]] = None
    ) -> Tuple[int, bytes, float]:
        extra = {"range": f"bytes={byte_range[0]}-{byte_range[1]}"} if byte_range else None
        status, _, data, ms = self.request("GET", f"/{bucket}/{key}", extra_headers=extra)
        return status, data, ms

    def delete_object(self, bucket: str, key: str) -> Tuple[int, float]:
        status, _, _, ms = self.request("DELETE", f"/{bucket}/{key}")
        return status, ms

    def list_objects_v2(self, bucket: str, prefix: str = "") -> Tuple[int, List[Tuple[str, int]]]:
        all_items: List[Tuple[str, int]] = []
        token: Optional[str] = None
        while True:
            q_parts = ["list-type=2"]
            if prefix:
                q_parts.append(f"prefix={prefix}")
            if token:
                q_parts.append(f"continuation-token={token}")
            status, _, data, _ = self.request("GET", f"/{bucket}", query="&".join(q_parts))
            if status != 200:
                return status, all_items
            items, truncated, next_tok = parse_list_objects_v2(data)
            all_items.extend(items)
            if not truncated or not next_tok:
                break
            token = next_tok
        return 200, all_items

    def multipart_upload(self, bucket: str, key: str, parts: Sequence[bytes]) -> Tuple[int, float]:
        t0 = time.perf_counter()
        status, _, data, _ = self.request("POST", f"/{bucket}/{key}", query="uploads")
        if status != 200:
            return status, (time.perf_counter() - t0) * 1000.0
        upload_id = extract_xml_tag(data, "UploadId")
        if not upload_id:
            return 500, (time.perf_counter() - t0) * 1000.0

        etags: List[Tuple[int, str]] = []
        for idx, part_bytes in enumerate(parts, start=1):
            p_status, p_headers, _, _ = self.request(
                "PUT",
                f"/{bucket}/{key}",
                query=f"partNumber={idx}&uploadId={upload_id}",
                body=part_bytes,
            )
            if p_status != 200:
                return p_status, (time.perf_counter() - t0) * 1000.0
            etags.append((idx, p_headers.get("etag", "")))

        xml_parts = "".join(
            f"<Part><PartNumber>{num}</PartNumber><ETag>{etag}</ETag></Part>"
            for num, etag in etags
        )
        complete_body = f"<CompleteMultipartUpload>{xml_parts}</CompleteMultipartUpload>".encode("utf-8")
        c_status, _, _, _ = self.request(
            "POST",
            f"/{bucket}/{key}",
            query=f"uploadId={upload_id}",
            body=complete_body,
        )
        return c_status, (time.perf_counter() - t0) * 1000.0

    def scrape_metrics(self) -> Dict[str, float]:
        status, _, data, _ = self.request("GET", "/_awanfs/metrics", signed=False)
        if status != 200:
            return {}
        return parse_prometheus_metrics(data.decode("utf-8", errors="replace"))

    def is_ready(self) -> bool:
        try:
            status, _, _, _ = self.request("GET", "/_awanfs/health/ready", signed=False)
            return status == 200
        except OSError:
            return False


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def sample_process_resources(pid: int) -> Tuple[float, int]:
    """Return (rss_mb, fd_count) for `pid`. Returns (-1.0, -1) if unavailable."""
    if platform.system() == "Linux":
        rss_mb = -1.0
        fd_count = -1
        status_path = Path(f"/proc/{pid}/status")
        if status_path.exists():
            try:
                for line in status_path.read_text(encoding="utf-8", errors="replace").splitlines():
                    if line.startswith("VmRSS:"):
                        kb = float(line.split()[1])
                        rss_mb = kb / 1024.0
                        break
            except OSError:
                pass
        fd_dir = Path(f"/proc/{pid}/fd")
        if fd_dir.exists():
            try:
                fd_count = len(os.listdir(fd_dir))
            except OSError:
                pass
        return rss_mb, fd_count
    return -1.0, -1


class AwanfsProcess:
    """Manages a single `awanfs` child process with stderr redirected to a log file."""

    def __init__(
        self,
        binary: Path,
        port: int,
        log_file: Path,
        data_dir: Optional[Path] = None,
        pool_dirs: Optional[Sequence[Path]] = None,
        extra_args: Optional[Sequence[str]] = None,
        discard_logs: bool = False,
    ) -> None:
        self.binary = binary
        self.port = port
        self.log_file = log_file
        self.data_dir = data_dir
        self.pool_dirs = list(pool_dirs) if pool_dirs else None
        self.extra_args = list(extra_args) if extra_args else []
        self.discard_logs = discard_logs
        self.proc: Optional[subprocess.Popen[bytes]] = None
        self._log_fp: Optional[Any] = None

    @property
    def endpoint(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self, ready_timeout_s: float = 30.0) -> None:
        self.log_file.parent.mkdir(parents=True, exist_ok=True)
        cmd = [
            str(self.binary),
            "--listen",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--durability",
            "group",
            "--memory-budget",
            "256MiB",
            "--compaction-rate",
            "0",
        ]
        if self.pool_dirs:
            cmd.extend(["--pool-dirs", ",".join(str(p) for p in self.pool_dirs)])
        elif self.data_dir:
            cmd.extend(["--data-dir", str(self.data_dir)])
        cmd.extend(self.extra_args)

        env = dict(os.environ)
        env["AWANFS_ACCESS_KEY"] = DEFAULT_ACCESS_KEY
        env["AWANFS_SECRET_KEY"] = DEFAULT_SECRET_KEY
        env["AWANFS_REGION"] = DEFAULT_REGION

        # Never pipe stderr unread (see AGENTS.md #135): in multi-hour stage runs discard
        # per-request stderr to DEVNULL so 15M+ requests never fill the runner disk.
        if self.discard_logs:
            self._log_fp = None
            self.proc = subprocess.Popen(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=env,
            )
        else:
            self._log_fp = open(self.log_file, "ab")
            self.proc = subprocess.Popen(
                cmd,
                stdout=self._log_fp,
                stderr=subprocess.STDOUT,
                env=env,
            )

        client = S3Client(self.endpoint)
        deadline = time.monotonic() + ready_timeout_s
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self._close_log()
                tail = self._tail_log()
                raise RuntimeError(
                    f"awanfs exited prematurely with code {self.proc.returncode}:\n{tail}"
                )
            if client.is_ready():
                return
            time.sleep(0.1)
        self.stop()
        raise RuntimeError(f"awanfs did not become ready within {ready_timeout_s}s:\n{self._tail_log()}")

    def stop(self, timeout_s: float = 15.0) -> None:
        if self.proc is None:
            self._close_log()
            return
        if self.proc.poll() is None:
            try:
                if platform.system() == "Windows":
                    self.proc.terminate()
                else:
                    self.proc.send_signal(signal.SIGTERM)
                self.proc.wait(timeout=timeout_s)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5.0)
        self.proc = None
        self._close_log()

    def _close_log(self) -> None:
        if self._log_fp is not None:
            try:
                self._log_fp.close()
            except OSError:
                pass
            self._log_fp = None

    def _tail_log(self, max_bytes: int = 4096) -> str:
        try:
            data = self.log_file.read_bytes()
            return data[-max_bytes:].decode("utf-8", errors="replace")
        except OSError:
            return ""


def save_oracle(path: Path, oracle: Dict[str, Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(oracle, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def load_oracle(path: Path) -> Dict[str, Dict[str, Any]]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def verify_live_oracle(
    client: S3Client,
    bucket: str,
    oracle: Dict[str, Dict[str, Any]],
    sample_limit: Optional[int] = None,
) -> Tuple[int, List[str]]:
    """Verify live keys in `oracle` against `GET` SHA-256 and `ListObjectsV2`."""
    failures = 0
    errors: List[str] = []

    status, listed = client.list_objects_v2(bucket)
    if status != 200:
        return 1, [f"ListObjectsV2 failed with HTTP {status}"]
    listed_map = {k: sz for k, sz in listed}

    for k, meta in oracle.items():
        if k not in listed_map:
            failures += 1
            errors.append(f"missing key in ListObjectsV2: {k}")
        elif listed_map[k] != meta["size"]:
            failures += 1
            errors.append(f"size mismatch in ListObjectsV2 for {k}: got {listed_map[k]}, want {meta['size']}")

    for k in listed_map:
        if k not in oracle:
            failures += 1
            errors.append(f"unexpected extra key in ListObjectsV2: {k}")

    keys_to_check = list(oracle.keys())
    if sample_limit is not None and len(keys_to_check) > sample_limit:
        keys_to_check = keys_to_check[:sample_limit]

    for k in keys_to_check:
        meta = oracle[k]
        g_status, body, _ = client.get_object(bucket, k)
        if g_status != 200:
            failures += 1
            errors.append(f"GET {k} failed with HTTP {g_status}")
            continue
        got_sha = hashlib.sha256(body).hexdigest()
        if got_sha != meta["sha256"] or len(body) != meta["size"]:
            failures += 1
            errors.append(
                f"SHA-256/size mismatch for {k}: got ({len(body)}, {got_sha[:12]}), "
                f"want ({meta['size']}, {meta['sha256'][:12]})"
            )
    return failures, errors


def run_enospc_phase(
    binary: Path,
    enospc_dir: Path,
    log_dir: Path,
    seed: int,
) -> Dict[str, Any]:
    """Fill a constrained filesystem until ENOSPC, verify reads, delete, compact, and recover."""
    enospc_dir.mkdir(parents=True, exist_ok=True)
    # Clean any stale files inside enospc_dir from a prior run.
    for child in enospc_dir.iterdir():
        if child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()

    port = pick_free_port()
    srv = AwanfsProcess(
        binary=binary,
        port=port,
        log_file=log_dir / "enospc-server.log",
        data_dir=enospc_dir,
        extra_args=["--reclaim-within", "5s", "--allow-small-parts"],
    )
    srv.start()
    client = S3Client(srv.endpoint)
    result: Dict[str, Any] = {
        "enospc_dir": str(enospc_dir),
        "enospc_triggered": False,
        "committed_fillers": 0,
        "keep_verified_during_enospc": False,
        "reclaimed": False,
        "post_recovery_put_ok": False,
        "errors": [],
    }
    try:
        st = client.create_bucket(ENOSPC_BUCKET)
        if st not in (200, 409):
            raise RuntimeError(f"create_bucket({ENOSPC_BUCKET}) failed: HTTP {st}")

        # 1. Pre-allocate a 2 MiB non-AwanFS emergency reserve file (mimicking operator
        # log/tmp headroom) and write small durable "keep" objects before filling the disk.
        headroom_file = enospc_dir / ".operator-headroom.tmp"
        headroom_bytes = 2 * 1024 * 1024
        headroom_file.write_bytes(b"\x00" * headroom_bytes)

        keep_oracle: Dict[str, Dict[str, Any]] = {}
        for i in range(4):
            key = f"keep/obj-{i:02d}.bin"
            payload, sha = generate_payload(seed, key, 1, 32 * 1024)
            put_st, _ = client.put_object(ENOSPC_BUCKET, key, payload)
            if put_st != 200:
                raise RuntimeError(f"keep PUT {key} failed: HTTP {put_st}")
            keep_oracle[key] = {"sha256": sha, "size": len(payload)}

        # 2. Fill filesystem with 1 MiB filler objects until PUT fails with ENOSPC.
        filler_keys: List[str] = []
        filler_size = 1024 * 1024
        max_fillers = 256  # safety cap (256 MiB)
        for i in range(max_fillers):
            key = f"filler/chunk-{i:04d}.bin"
            payload, _ = generate_payload(seed, key, 1, filler_size)
            try:
                put_st, _ = client.put_object(ENOSPC_BUCKET, key, payload)
            except OSError:
                put_st = 500
            if put_st != 200:
                result["enospc_triggered"] = True
                result["enospc_status"] = put_st
                break
            filler_keys.append(key)

        result["committed_fillers"] = len(filler_keys)
        if not result["enospc_triggered"]:
            result["errors"].append(
                f"ENOSPC was not triggered after {len(filler_keys)} MiB written to {enospc_dir}"
            )
            return result

        # 3. Verify all keep objects remain 100% readable with exact SHA-256 while disk is full.
        keep_ok = True
        for key, meta in keep_oracle.items():
            g_st, body, _ = client.get_object(ENOSPC_BUCKET, key)
            if g_st != 200 or hashlib.sha256(body).hexdigest() != meta["sha256"]:
                keep_ok = False
                result["errors"].append(f"keep object {key} corrupted or unreadable during ENOSPC (HTTP {g_st})")
        result["keep_verified_during_enospc"] = keep_ok

        # 4. Operator recovery: free emergency headroom so DELETE tombstones and compaction can write,
        # delete all filler objects, and wait for --reclaim-within 5s compaction to reclaim volume space.
        if headroom_file.exists():
            headroom_file.unlink()
        free_before = shutil.disk_usage(enospc_dir).free
        for key in filler_keys:
            d_st, _ = client.delete_object(ENOSPC_BUCKET, key)
            if d_st not in (200, 204):
                result["errors"].append(f"DELETE {key} during ENOSPC recovery returned HTTP {d_st}")

        reclaim_deadline = time.monotonic() + 30.0
        reclaimed = False
        while time.monotonic() < reclaim_deadline:
            metrics = client.scrape_metrics()
            pending = int(metrics.get("awanfs_bytes_pending_reclaim", -1))
            free_now = shutil.disk_usage(enospc_dir).free
            if pending == 0 and free_now > free_before + (4 * 1024 * 1024):
                reclaimed = True
                result["free_bytes_before_reclaim"] = free_before
                result["free_bytes_after_reclaim"] = free_now
                break
            time.sleep(0.5)
        result["reclaimed"] = reclaimed
        if not reclaimed:
            result["errors"].append(
                f"compaction did not reclaim ENOSPC space within 30s (free_before={free_before}, "
                f"free_now={shutil.disk_usage(enospc_dir).free})"
            )

        # 5. Verify a new 4 MiB PUT (larger than the 2 MiB headroom) succeeds and reads back intact.
        recovery_key = "recovered/after-enospc.bin"
        rec_payload, rec_sha = generate_payload(seed, recovery_key, 2, 4 * 1024 * 1024)
        rec_put_st, _ = client.put_object(ENOSPC_BUCKET, recovery_key, rec_payload)
        rec_get_st, rec_body, _ = client.get_object(ENOSPC_BUCKET, recovery_key)
        post_ok = (
            rec_put_st == 200
            and rec_get_st == 200
            and hashlib.sha256(rec_body).hexdigest() == rec_sha
        )
        for key, meta in keep_oracle.items():
            g_st, body, _ = client.get_object(ENOSPC_BUCKET, key)
            if g_st != 200 or hashlib.sha256(body).hexdigest() != meta["sha256"]:
                post_ok = False
                result["errors"].append(f"keep object {key} corrupted after ENOSPC recovery")
        result["post_recovery_put_ok"] = post_ok
        if not post_ok:
            result["errors"].append(
                f"post-recovery PUT/GET failed (put={rec_put_st}, get={rec_get_st})"
            )
        return result
    finally:
        srv.stop()


def run_single_node_soak(
    binary: Path,
    data_dir: Path,
    oracle_path: Path,
    log_dir: Path,
    duration_seconds: float,
    seed: int,
    resume_oracle: bool,
) -> Tuple[List[ResourceSample], int, bool, Dict[str, Any]]:
    """Run continuous mixed S3 workload + warm restart + compaction reclamation on a single node."""
    rng = random.Random(seed)
    data_dir.mkdir(parents=True, exist_ok=True)
    oracle = load_oracle(oracle_path) if resume_oracle else {}

    port = pick_free_port()
    srv = AwanfsProcess(
        binary=binary,
        port=port,
        log_file=log_dir / "single-node.log",
        data_dir=data_dir,
        extra_args=["--reclaim-within", "5s", "--allow-small-parts"],
        discard_logs=(duration_seconds > 120.0),
    )
    srv.start()
    client = S3Client(srv.endpoint)
    samples: List[ResourceSample] = []
    latencies_window: List[float] = []
    integrity_failures = 0
    errors: List[str] = []
    ops_count = {"put": 0, "get": 0, "range_get": 0, "delete": 0, "multipart": 0, "list": 0}
    reclamation_verified = False

    try:
        st = client.create_bucket(DEFAULT_BUCKET)
        if st not in (200, 409):
            raise RuntimeError(f"create_bucket failed: HTTP {st}")

        if resume_oracle and oracle:
            f_cnt, f_errs = verify_live_oracle(client, DEFAULT_BUCKET, oracle)
            integrity_failures += f_cnt
            errors.extend(f_errs)

        t_start = time.monotonic()
        midpoint = t_start + (duration_seconds * 0.5)
        t_end = t_start + duration_seconds
        sample_interval = max(2.0, min(30.0, duration_seconds / 600.0))
        restarted = False
        last_sample = t_start - sample_interval
        last_heartbeat = t_start
        gen_counter = 1

        while time.monotonic() < t_end:
            now = time.monotonic()
            # Clean warm restart at midpoint.
            if not restarted and now >= midpoint and len(oracle) >= 4:
                restarted = True
                srv.stop()
                srv.start()
                f_cnt, f_errs = verify_live_oracle(client, DEFAULT_BUCKET, oracle)
                integrity_failures += f_cnt
                errors.extend(f_errs)

            action = rng.random()
            if len(oracle) < 8 or action < 0.40:
                # PUT
                key = f"obj/k-{rng.randint(0, 47):03d}.bin"
                size = rng.choice(SMALL_OBJECT_SIZES)
                gen_counter += 1
                payload, sha = generate_payload(seed, key, gen_counter, size)
                put_st, ms = client.put_object(DEFAULT_BUCKET, key, payload)
                latencies_window.append(ms)
                ops_count["put"] += 1
                if put_st == 200:
                    oracle[key] = {"sha256": sha, "size": size}
                else:
                    integrity_failures += 1
                    errors.append(f"PUT {key} returned HTTP {put_st}")
            elif action < 0.65 and oracle:
                # GET with SHA-256 verification
                key = rng.choice(list(oracle.keys()))
                meta = oracle[key]
                g_st, body, ms = client.get_object(DEFAULT_BUCKET, key)
                latencies_window.append(ms)
                ops_count["get"] += 1
                if g_st != 200 or hashlib.sha256(body).hexdigest() != meta["sha256"]:
                    integrity_failures += 1
                    errors.append(f"GET {key} failed or corrupted (HTTP {g_st})")
            elif action < 0.78 and oracle:
                # Range GET
                non_empty = [k for k, m in oracle.items() if m["size"] >= 64]
                if non_empty:
                    key = rng.choice(non_empty)
                    meta = oracle[key]
                    lo = rng.randint(0, meta["size"] // 2)
                    hi = min(meta["size"] - 1, lo + rng.randint(16, 4096))
                    r_st, body, ms = client.get_object(DEFAULT_BUCKET, key, byte_range=(lo, hi))
                    latencies_window.append(ms)
                    ops_count["range_get"] += 1
                    if r_st != 206 or len(body) != (hi - lo + 1):
                        integrity_failures += 1
                        errors.append(f"Range GET {key} [{lo}-{hi}] failed (HTTP {r_st}, len={len(body)})")
            elif action < 0.88 and len(oracle) > 6:
                # DELETE
                key = rng.choice(list(oracle.keys()))
                d_st, ms = client.delete_object(DEFAULT_BUCKET, key)
                latencies_window.append(ms)
                ops_count["delete"] += 1
                if d_st in (200, 204):
                    oracle.pop(key, None)
                else:
                    integrity_failures += 1
                    errors.append(f"DELETE {key} returned HTTP {d_st}")
            elif action < 0.95:
                # Multipart upload (2 parts of 64 KiB using --allow-small-parts)
                key = f"mp/k-{rng.randint(0, 7):02d}.bin"
                gen_counter += 1
                p1, _ = generate_payload(seed, key + ".p1", gen_counter, 64 * 1024)
                p2, _ = generate_payload(seed, key + ".p2", gen_counter, 32 * 1024)
                full = p1 + p2
                mp_st, ms = client.multipart_upload(DEFAULT_BUCKET, key, [p1, p2])
                latencies_window.append(ms)
                ops_count["multipart"] += 1
                if mp_st == 200:
                    oracle[key] = {"sha256": hashlib.sha256(full).hexdigest(), "size": len(full)}
                else:
                    integrity_failures += 1
                    errors.append(f"Multipart {key} returned HTTP {mp_st}")
            else:
                # ListObjectsV2
                l_st, _ = client.list_objects_v2(DEFAULT_BUCKET)
                ops_count["list"] += 1
                if l_st != 200:
                    integrity_failures += 1
                    errors.append(f"ListObjectsV2 returned HTTP {l_st}")

            if now - last_sample >= sample_interval and srv.proc is not None:
                rss_mb, fd_count = sample_process_resources(srv.proc.pid)
                metrics = client.scrape_metrics()
                p99_ms = compute_percentile(latencies_window, 99.0) if latencies_window else 0.0
                latencies_window.clear()
                samples.append(
                    ResourceSample(
                        elapsed_s=round(now - t_start, 2),
                        rss_mb=rss_mb,
                        fd_count=fd_count,
                        p99_ms=round(p99_ms, 2),
                        bytes_pending_reclaim=int(metrics.get("awanfs_bytes_pending_reclaim", 0)),
                        volume_used_bytes=int(metrics.get("awanfs_volume_used_bytes", 0)),
                    )
                )
                last_sample = now
                if now - last_heartbeat >= 300.0:
                    free_mb = shutil.disk_usage(data_dir).free / (1024 * 1024)
                    total_ops = sum(ops_count.values())
                    print(
                        f"[soak single-node] elapsed={int(now - t_start)}s/{int(duration_seconds)}s "
                        f"ops={total_ops} rss={rss_mb:.1f}MiB fds={fd_count} p99={p99_ms:.2f}ms "
                        f"free={free_mb:.0f}MiB errors={integrity_failures}",
                        flush=True,
                    )
                    last_heartbeat = now

        # Compaction reclamation verification: write + delete a 512 KiB object, wait for --reclaim-within 5s.
        reclaim_key = "reclaim/ephemeral.bin"
        ep_data, _ = generate_payload(seed, reclaim_key, 999, 512 * 1024)
        p_st, _ = client.put_object(DEFAULT_BUCKET, reclaim_key, ep_data)
        d_st, _ = client.delete_object(DEFAULT_BUCKET, reclaim_key)
        if p_st == 200 and d_st in (200, 204):
            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline:
                m = client.scrape_metrics()
                if int(m.get("awanfs_bytes_pending_reclaim", -1)) == 0:
                    reclamation_verified = True
                    break
                time.sleep(0.5)

        # Final full oracle convergence check
        f_cnt, f_errs = verify_live_oracle(client, DEFAULT_BUCKET, oracle)
        integrity_failures += f_cnt
        errors.extend(f_errs)
        save_oracle(oracle_path, oracle)
    finally:
        srv.stop()

    info = {
        "ops": ops_count,
        "live_keys": len(oracle),
        "reclamation_verified": reclamation_verified,
        "errors": errors[:20],
    }
    return samples, integrity_failures, reclamation_verified, info


def run_jbod_ec_and_cluster_phase(
    binary: Path,
    pool_base_dir: Path,
    oracle_path: Path,
    log_dir: Path,
    duration_seconds: float,
    seed: int,
    resume_oracle: bool,
    run_cluster_tests: bool,
    repo_root: Path,
) -> Tuple[List[ResourceSample], int, Dict[str, Any]]:
    """Run 4-drive JBOD + Reed-Solomon EC degraded-read soak and multi-node cluster tests."""
    pool_dirs = [pool_base_dir / f"drive_{i}" for i in range(4)]
    for d in pool_dirs:
        d.mkdir(parents=True, exist_ok=True)

    oracle = load_oracle(oracle_path) if resume_oracle else {}
    port = pick_free_port()
    srv = AwanfsProcess(
        binary=binary,
        port=port,
        log_file=log_dir / "jbod-ec.log",
        pool_dirs=pool_dirs,
        extra_args=["--reclaim-within", "10s"],
        discard_logs=(duration_seconds > 120.0),
    )
    srv.start()
    client = S3Client(srv.endpoint)
    samples: List[ResourceSample] = []
    latencies: List[float] = []
    integrity_failures = 0
    errors: List[str] = []
    degraded_reads_delta = 0
    reconstructions_delta = 0
    two_drive_failure_rejected = False
    cluster_tests_passed = True

    try:
        st = client.create_bucket(EC_BUCKET)
        if st not in (200, 409):
            raise RuntimeError(f"create_bucket({EC_BUCKET}) failed: HTTP {st}")

        if resume_oracle and oracle:
            f_cnt, f_errs = verify_live_oracle(client, EC_BUCKET, oracle)
            integrity_failures += f_cnt
            errors.extend(f_errs)

        t_start = time.monotonic()
        # 1. Upload small objects (< 1 MiB) distributed across JBOD drives.
        for i in range(12):
            key = f"small/jbod-{i:02d}.bin"
            payload, sha = generate_payload(seed, key, 1, 64 * 1024)
            p_st, ms = client.put_object(EC_BUCKET, key, payload)
            latencies.append(ms)
            if p_st == 200:
                oracle[key] = {"sha256": sha, "size": len(payload)}
            else:
                integrity_failures += 1
                errors.append(f"JBOD small PUT {key} failed: HTTP {p_st}")

        # 2. Upload large object (>= 5 MiB: 6 MiB) striped with Reed-Solomon (K=3, M=1).
        ec_key = "large/ec-6m.bin"
        ec_payload, ec_sha = generate_payload(seed, ec_key, 1, 6 * 1024 * 1024)
        p_st, ms = client.put_object(EC_BUCKET, ec_key, ec_payload)
        latencies.append(ms)
        if p_st != 200:
            integrity_failures += 1
            errors.append(f"EC large PUT {ec_key} failed: HTTP {p_st}")
        else:
            oracle[ec_key] = {"sha256": ec_sha, "size": len(ec_payload)}

        # Healthy GET verification
        g_st, body, ms = client.get_object(EC_BUCKET, ec_key)
        latencies.append(ms)
        if g_st != 200 or hashlib.sha256(body).hexdigest() != ec_sha:
            integrity_failures += 1
            errors.append(f"healthy EC GET {ec_key} failed or corrupted (HTTP {g_st})")

        metrics_before = client.scrape_metrics()
        degraded_before = int(metrics_before.get("awanfs_erasure_degraded_reads_total", 0))
        recon_before = int(metrics_before.get("awanfs_erasure_reconstructions_total", 0))

        # 3. Take 1 drive offline (drive_0/ec -> drive_0/ec_OFFLINE) and verify transparent reconstruction.
        d0_ec = pool_dirs[0] / "ec"
        d0_off = pool_dirs[0] / "ec_OFFLINE"
        d1_ec = pool_dirs[1] / "ec"
        d1_off = pool_dirs[1] / "ec_OFFLINE"
        if not d0_ec.exists():
            integrity_failures += 1
            errors.append(f"expected EC shard directory {d0_ec} was not created")
        else:
            os.rename(d0_ec, d0_off)
            try:
                dg_st, dg_body, ms = client.get_object(EC_BUCKET, ec_key)
                latencies.append(ms)
                if dg_st != 200 or hashlib.sha256(dg_body).hexdigest() != ec_sha:
                    integrity_failures += 1
                    errors.append(f"degraded EC GET {ec_key} failed or corrupted (HTTP {dg_st})")

                # Range GET under 1-drive failure
                rng_st, rng_body, ms = client.get_object(EC_BUCKET, ec_key, byte_range=(1000000, 1500000))
                latencies.append(ms)
                if rng_st != 206 or rng_body != ec_payload[1000000:1500001]:
                    integrity_failures += 1
                    errors.append(f"degraded EC Range GET failed (HTTP {rng_st})")

                metrics_after = client.scrape_metrics()
                degraded_reads_delta = int(metrics_after.get("awanfs_erasure_degraded_reads_total", 0)) - degraded_before
                reconstructions_delta = int(metrics_after.get("awanfs_erasure_reconstructions_total", 0)) - recon_before
                if degraded_reads_delta <= 0 or reconstructions_delta <= 0:
                    integrity_failures += 1
                    errors.append(
                        f"expected awanfs_erasure_degraded_reads_total > 0 and reconstructions > 0, "
                        f"got degraded_delta={degraded_reads_delta}, recon_delta={reconstructions_delta}"
                    )

                # Negative check: taking a 2nd drive offline (M+1 = 2) must return 503/500, never corrupted 200.
                if d1_ec.exists():
                    os.rename(d1_ec, d1_off)
                    try:
                        fail_st, _, _ = client.get_object(EC_BUCKET, ec_key)
                        two_drive_failure_rejected = fail_st in (500, 503)
                        if not two_drive_failure_rejected:
                            integrity_failures += 1
                            errors.append(f"M+1 drive failure expected 503/500, got HTTP {fail_st}")
                    finally:
                        os.rename(d1_off, d1_ec)
            finally:
                os.rename(d0_off, d0_ec)

        # 4. Continue soak loop for remaining duration (if stage mode > 10s).
        rng = random.Random(seed + 100)
        t_end = t_start + duration_seconds
        sample_interval = max(2.0, min(30.0, duration_seconds / 600.0))
        last_sample = t_start - sample_interval
        last_heartbeat = t_start
        gen = 2
        while time.monotonic() < t_end:
            now = time.monotonic()
            key = f"small/jbod-{rng.randint(0, 23):02d}.bin"
            gen += 1
            payload, sha = generate_payload(seed, key, gen, rng.choice((4096, 65536)))
            p_st, ms = client.put_object(EC_BUCKET, key, payload)
            latencies.append(ms)
            if p_st == 200:
                oracle[key] = {"sha256": sha, "size": len(payload)}
            else:
                integrity_failures += 1
                errors.append(f"JBOD soak PUT {key} failed: HTTP {p_st}")
            g_st, body, ms = client.get_object(EC_BUCKET, key)
            latencies.append(ms)
            if g_st != 200 or hashlib.sha256(body).hexdigest() != sha:
                integrity_failures += 1
                errors.append(f"JBOD soak GET {key} failed or corrupted (HTTP {g_st})")

            if now - last_sample >= sample_interval and srv.proc is not None:
                rss_mb, fd_count = sample_process_resources(srv.proc.pid)
                p99_ms = compute_percentile(latencies, 99.0) if latencies else 0.0
                latencies.clear()
                samples.append(
                    ResourceSample(
                        elapsed_s=round(now - t_start, 2),
                        rss_mb=rss_mb,
                        fd_count=fd_count,
                        p99_ms=round(p99_ms, 2),
                    )
                )
                last_sample = now
                if now - last_heartbeat >= 300.0:
                    free_mb = shutil.disk_usage(pool_base_dir).free / (1024 * 1024)
                    print(
                        f"[soak jbod-ec] elapsed={int(now - t_start)}s/{int(duration_seconds)}s "
                        f"ops={gen * 2} rss={rss_mb:.1f}MiB fds={fd_count} p99={p99_ms:.2f}ms "
                        f"free={free_mb:.0f}MiB errors={integrity_failures}",
                        flush=True,
                    )
                    last_heartbeat = now

        # Warm restart on 4 pool dirs and verify persistence
        srv.stop()
        srv.start()
        f_cnt, f_errs = verify_live_oracle(client, EC_BUCKET, oracle)
        integrity_failures += f_cnt
        errors.extend(f_errs)
        save_oracle(oracle_path, oracle)
    finally:
        srv.stop()

    # 5. Multi-node cluster failover/CAS + anti-entropy repair/rebalance verification (#799)
    if run_cluster_tests:
        cargo_cmd = [
            "cargo",
            "test",
            "--locked",
            "--manifest-path",
            str(repo_root / "server" / "Cargo.toml"),
            "--test",
            "cluster_failover_cas_test",
            "--test",
            "cluster_repair_rebalance_test",
        ]
        proc = subprocess.run(cargo_cmd, capture_output=True, text=True)
        if proc.returncode != 0:
            cluster_tests_passed = False
            integrity_failures += 1
            errors.append(
                f"multi-node cluster tests failed (exit {proc.returncode}): "
                f"{(proc.stderr or proc.stdout)[-800:]}"
            )

    info = {
        "degraded_reads_delta": degraded_reads_delta,
        "reconstructions_delta": reconstructions_delta,
        "two_drive_failure_rejected": two_drive_failure_rejected,
        "cluster_tests_passed": cluster_tests_passed,
        "live_keys": len(oracle),
        "errors": errors[:20],
    }
    return samples, integrity_failures, info


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="AwanFS continuous soak & ENOSPC recovery harness (#769)")
    ap.add_argument("--mode", choices=("short", "stage"), default="short")
    ap.add_argument("--stage", type=int, default=1, help="Stage number (1..5) for --mode stage")
    ap.add_argument("--duration-minutes", type=float, default=1.0, help="Duration in minutes for --mode stage")
    ap.add_argument("--short-seconds", type=float, default=15.0, help="Per-phase duration in --mode short")
    ap.add_argument("--awanfs-bin", type=Path, default=Path("server/target/release/awanfs"))
    ap.add_argument("--state-dir", type=Path, default=None, help="Persistent state directory for staged runs")
    ap.add_argument("--enospc-dir", type=Path, default=None, help="Constrained filesystem dir (e.g. 32 MiB tmpfs) for ENOSPC test")
    ap.add_argument("--report-json", type=Path, default=None, help="Write JSON report to this path")
    ap.add_argument("--seed", type=int, default=769)
    ap.add_argument("--skip-cluster-tests", action="store_true", help="Skip cargo cluster failover/repair tests")
    ap.add_argument("--negative-control", action="store_true", help="Run ceiling/integrity negative controls and exit")
    ap.add_argument("--max-rss-mb", type=float, default=1024.0)
    ap.add_argument("--max-rss-slope-mb-per-min", type=float, default=8.0)
    ap.add_argument("--max-fd-count", type=int, default=1024)
    ap.add_argument("--max-fd-delta", type=int, default=128)
    ap.add_argument("--max-p99-ms", type=float, default=2000.0)
    return ap.parse_args(argv)


def main(argv: Sequence[str]) -> int:
    args = parse_args(argv)

    if args.negative_control:
        ok, lines = run_negative_controls()
        for line in lines:
            print(line)
        return 0 if ok else 1

    repo_root = Path(__file__).resolve().parents[2]
    binary = args.awanfs_bin
    if not binary.is_absolute():
        binary = (repo_root / binary).resolve()
    if not binary.exists():
        print(f"error: awanfs binary not found at {binary}", file=sys.stderr)
        return 2

    ceiling_cfg = CeilingConfig(
        max_rss_mb=args.max_rss_mb,
        max_rss_slope_mb_per_min=args.max_rss_slope_mb_per_min,
        max_fd_count=args.max_fd_count,
        max_fd_delta=args.max_fd_delta,
        max_p99_ms=args.max_p99_ms,
        require_reclamation=(args.mode == "short" or args.stage in (1, 2)),
    )

    temp_ctx: Optional[tempfile.TemporaryDirectory[str]] = None
    if args.state_dir is None:
        temp_ctx = tempfile.TemporaryDirectory(prefix="awanfs-soak-")
        work_dir = Path(temp_ctx.name)
    else:
        work_dir = args.state_dir.resolve()
        work_dir.mkdir(parents=True, exist_ok=True)

    log_dir = work_dir / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)

    report: Dict[str, Any] = {
        "mode": args.mode,
        "seed": args.seed,
        "platform": platform.platform(),
        "passed": False,
    }
    all_samples: List[ResourceSample] = []
    total_integrity_failures = 0
    reclamation_verified = False

    try:
        if args.mode == "short":
            print("=== Phase A: Single-Node Soak + Warm Restart + Compaction Reclamation ===")
            sn_samples, sn_fail, sn_reclaim, sn_info = run_single_node_soak(
                binary=binary,
                data_dir=work_dir / "single-node-data",
                oracle_path=work_dir / "single-node-oracle.json",
                log_dir=log_dir,
                duration_seconds=args.short_seconds,
                seed=args.seed,
                resume_oracle=False,
            )
            all_samples.extend(sn_samples)
            total_integrity_failures += sn_fail
            reclamation_verified = sn_reclaim
            report["phase_a_single_node"] = sn_info

            if args.enospc_dir is not None:
                print(f"=== Phase A2: ENOSPC Exhaustion & Recovery ({args.enospc_dir}) ===")
                enospc_res = run_enospc_phase(
                    binary=binary,
                    enospc_dir=args.enospc_dir,
                    log_dir=log_dir,
                    seed=args.seed + 1,
                )
                report["phase_a_enospc"] = enospc_res
                if (
                    not enospc_res["enospc_triggered"]
                    or not enospc_res["keep_verified_during_enospc"]
                    or not enospc_res["reclaimed"]
                    or not enospc_res["post_recovery_put_ok"]
                    or enospc_res["errors"]
                ):
                    total_integrity_failures += 1

            print("=== Phase B: Multi-Drive JBOD + Reed-Solomon EC & Multi-Node Cluster ===")
            ec_samples, ec_fail, ec_info = run_jbod_ec_and_cluster_phase(
                binary=binary,
                pool_base_dir=work_dir / "pool-data",
                oracle_path=work_dir / "pool-oracle.json",
                log_dir=log_dir,
                duration_seconds=max(5.0, args.short_seconds / 2.0),
                seed=args.seed + 2,
                resume_oracle=False,
                run_cluster_tests=not args.skip_cluster_tests,
                repo_root=repo_root,
            )
            all_samples.extend(ec_samples)
            total_integrity_failures += ec_fail
            report["phase_b_jbod_ec_cluster"] = ec_info
        else:
            plan = build_stage_plan(args.stage, args.duration_minutes)
            report["stage_plan"] = asdict(plan)
            duration_s = plan.duration_minutes * 60.0
            print(f"=== Stage {plan.stage}/5: {plan.description} ({plan.duration_minutes:.1f} min) ===")

            if plan.kind == "single_node":
                sn_samples, sn_fail, sn_reclaim, sn_info = run_single_node_soak(
                    binary=binary,
                    data_dir=work_dir / "single-node-data",
                    oracle_path=work_dir / "single-node-oracle.json",
                    log_dir=log_dir,
                    duration_seconds=duration_s,
                    seed=args.seed + plan.stage,
                    resume_oracle=plan.resume_from_previous,
                )
                all_samples.extend(sn_samples)
                total_integrity_failures += sn_fail
                reclamation_verified = sn_reclaim
                report["single_node"] = sn_info

                if plan.run_enospc and args.enospc_dir is not None:
                    enospc_res = run_enospc_phase(
                        binary=binary,
                        enospc_dir=args.enospc_dir,
                        log_dir=log_dir,
                        seed=args.seed + 100 + plan.stage,
                    )
                    report["enospc"] = enospc_res
                    if (
                        not enospc_res["enospc_triggered"]
                        or not enospc_res["keep_verified_during_enospc"]
                        or not enospc_res["reclaimed"]
                        or not enospc_res["post_recovery_put_ok"]
                        or enospc_res["errors"]
                    ):
                        total_integrity_failures += 1
            else:
                ec_samples, ec_fail, ec_info = run_jbod_ec_and_cluster_phase(
                    binary=binary,
                    pool_base_dir=work_dir / "pool-data",
                    oracle_path=work_dir / "pool-oracle.json",
                    log_dir=log_dir,
                    duration_seconds=duration_s,
                    seed=args.seed + plan.stage,
                    resume_oracle=plan.resume_from_previous,
                    run_cluster_tests=plan.run_cluster_tests and not args.skip_cluster_tests,
                    repo_root=repo_root,
                )
                all_samples.extend(ec_samples)
                total_integrity_failures += ec_fail
                report["jbod_ec_cluster"] = ec_info

        ceil_res = evaluate_ceilings(
            samples=all_samples,
            integrity_failures=total_integrity_failures,
            reclamation_verified=reclamation_verified,
            config=ceiling_cfg,
        )
        report["ceilings"] = asdict(ceil_res)
        report["passed"] = ceil_res.passed

        if args.report_json is not None:
            args.report_json.parent.mkdir(parents=True, exist_ok=True)
            args.report_json.write_text(json.dumps(report, indent=2), encoding="utf-8")

        print(json.dumps(report, indent=2))
        return 0 if ceil_res.passed else 1
    finally:
        if temp_ctx is not None:
            temp_ctx.cleanup()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

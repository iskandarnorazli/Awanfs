"""Multi-store single-node S3 benchmark across small, medium, and large objects (#727).

    python benchmarks/multistore_bench.py --output <path>.md --json-out <path>.json

Runs AwanFS, MinIO, RustFS, Garage, SeaweedFS, HS5, and VersityGW at their documented
default configurations across 4 KiB..1 GiB for PUT and GET across concurrencies and core
counts. Redirects all child server stderr to files, cleans up data dirs between stores and
large-object sizes, checks host RAM/disk bounds before each cell, and marks any unsupported
or resource-limited cell as "not measured: <why>".
"""
import argparse
import dataclasses
import hashlib
import http.client
import io
import json
import lzma
import os
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
import zipfile
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(HERE)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import core_scaling as cs  # noqa: E402
import run_warp_benchmark as rwb  # noqa: E402

KIB = 1024
MIB = 1024 * 1024
GIB = 1024 * 1024 * 1024

DEFAULT_STORES: Tuple[str, ...] = (
    "AwanFS",
    "MinIO",
    "RustFS",
    "Garage",
    "SeaweedFS",
    "HS5",
    "VersityGW",
)
DEFAULT_OPS: Tuple[str, ...] = ("PUT", "GET")
SUPPORTED_OPS: Tuple[str, ...] = ("PUT", "GET", "Mixed", "Range GET")
OP_ALIASES: Dict[str, str] = {
    "PUT": "PUT",
    "GET": "GET",
    "MIXED": "Mixed",
    "RANGE_GET": "Range GET",
    "RANGE GET": "Range GET",
    "RANGE-GET": "Range GET",
}
RANGE_GET_BYTES = 4 * KIB
SIZE_MAP: Dict[str, int] = {
    "4KiB": 4 * KIB,
    "16KiB": 16 * KIB,
    "64KiB": 64 * KIB,
    "1MiB": 1 * MIB,
    "16MiB": 16 * MIB,
    "64MiB": 64 * MIB,
    "256MiB": 256 * MIB,
    "1GiB": 1 * GIB,
}
DEFAULT_SIZES: Tuple[str, ...] = tuple(SIZE_MAP.keys())
DEFAULT_CONCURRENCIES: Tuple[int, ...] = (1, 16, 64)
DEFAULT_CORES: Tuple[int, ...] = (1, 2, 4)

HS5_TAG = "1.5.0"
VERSITYGW_TAG = "v1.11.0"

PINNED_HS5_SHA256: Dict[Tuple[str, str], str] = {
    ("1.5.0", "hs5-amd64-musl.xz"): "abb1deeb618fc4f983ed50de57de84f31919e91f82f455b329c2ced6b953cffe",
    ("1.5.0", "hs5-arm64-musl.xz"): "6232c9cf6885b430dd9b60f401e177dfbc18fdd117f362e640f2080fd4f9be2a",
}

PINNED_VERSITYGW_SHA256: Dict[Tuple[str, str], str] = {
    ("v1.11.0", "versitygw_v1.11.0_Linux_x86_64.tar.gz"): "1f075c9dc92fef232f5b3c7465711ddc5e1b062b2b6df4a3bd246a4be5b35b52",
    ("v1.11.0", "versitygw_v1.11.0_Linux_arm64.tar.gz"): "8bd88019511c288de3ce2e5f0efb86f4092a98f7067371a1a8fa461ec0cc161b",
    ("v1.11.0", "versitygw_v1.11.0_Windows_x86_64.zip"): "2c647cf9ed07ba9d35fdfbb38bb139bc8fde15dc0c94775cacfdf8ba4fdaf33a",
}


@dataclass(frozen=True)
class CellRecord:
    store: str
    op: str
    size: str
    size_bytes: int
    cores: int
    concurrency: int
    status: str  # "measured" | "not_measured"
    reason: str
    ops_per_sec: Optional[float]
    mib_per_sec: Optional[float]
    p50_ms: Optional[float]
    p99_ms: Optional[float]
    cpu_pct: Optional[float]
    ops_per_busy_core: Optional[float]
    shares_cores: bool
    wall_sec: Optional[float]
    runs_measured: int
    runs_requested: int
    run_id: str = ""

    @property
    def measured(self) -> bool:
        return self.status == "measured" and self.ops_per_sec is not None


def parse_stores(spec: str) -> List[str]:
    if not spec or not spec.strip():
        return list(DEFAULT_STORES)
    by_lower = {s.lower(): s for s in DEFAULT_STORES}
    out: List[str] = []
    for part in spec.split(","):
        token = part.strip()
        if not token:
            continue
        matched = by_lower.get(token.lower())
        if matched is None:
            raise ValueError(f"unknown store {token!r}; expected one of {', '.join(DEFAULT_STORES)}")
        if matched not in out:
            out.append(matched)
    if not out:
        raise ValueError("stores list cannot be empty")
    return out


def parse_ops(spec: str) -> List[str]:
    if not spec or not spec.strip():
        return list(DEFAULT_OPS)
    out: List[str] = []
    for part in spec.split(","):
        token = part.strip().upper()
        if not token:
            continue
        matched = OP_ALIASES.get(token)
        if matched is None:
            raise ValueError(f"unknown op {token!r}; expected one of {', '.join(SUPPORTED_OPS)}")
        if matched not in out:
            out.append(matched)
    if not out:
        raise ValueError("ops list cannot be empty")
    return out


def parse_sizes(spec: str) -> List[Tuple[str, int]]:
    if not spec or not spec.strip():
        return [(k, SIZE_MAP[k]) for k in DEFAULT_SIZES]
    by_lower = {k.lower(): (k, v) for k, v in SIZE_MAP.items()}
    out: List[Tuple[str, int]] = []
    seen = set()
    for part in spec.split(","):
        token = part.strip()
        if not token:
            continue
        entry = by_lower.get(token.lower())
        if entry is None:
            raise ValueError(f"unsupported size {token!r}; expected one of {', '.join(DEFAULT_SIZES)}")
        if entry[0] not in seen:
            seen.add(entry[0])
            out.append(entry)
    if not out:
        raise ValueError("sizes list cannot be empty")
    return out


def _parse_pos_int_list(spec: str, default: Sequence[int], label: str) -> List[int]:
    if not spec or not spec.strip():
        return list(default)
    out: List[int] = []
    for part in spec.split(","):
        token = part.strip()
        if not token:
            continue
        val = int(token)
        if val <= 0:
            raise ValueError(f"{label} values must be >= 1, got {val}")
        if val not in out:
            out.append(val)
    if not out:
        raise ValueError(f"{label} list cannot be empty")
    return out


def parse_concurrencies(spec: str) -> List[int]:
    return _parse_pos_int_list(spec, DEFAULT_CONCURRENCIES, "concurrency")


def parse_cores(spec: str) -> List[int]:
    return _parse_pos_int_list(spec, DEFAULT_CORES, "cores")


def build_matrix_plan(
    stores: Sequence[str],
    ops: Sequence[str],
    sizes: Sequence[str],
    cores: Sequence[int],
    concurrencies: Sequence[int],
) -> List[Tuple[str, str, str, int, int]]:
    return [
        (store, op, size, n_cores, conc)
        for n_cores in cores
        for store in stores
        for size in sizes
        for op in ops
        for conc in concurrencies
    ]


def default_max_inflight_bytes(ram_gb: Optional[float] = None) -> int:
    """Cap estimated in-flight working set (size * concurrency) to avoid runner OOM."""
    gb: Optional[float] = ram_gb
    if gb is None:
        raw = rwb.host_ram_gb()
        try:
            gb = float(raw)
        except (TypeError, ValueError):
            gb = None
    if gb and gb > 0:
        # Use ~15% of host RAM (capped at 2 GiB on 16 GiB hosted runners) since both
        # client load generator and server allocate buffers per concurrent transfer.
        return min(2048 * MIB, max(512 * MIB, int(gb * 0.15 * GIB)))
    return 2048 * MIB


def check_cell_resource_budget(
    size_bytes: int,
    concurrency: int,
    free_disk_bytes: int,
    max_inflight_bytes: int,
) -> Optional[str]:
    """Return a non-empty reason when a cell exceeds host RAM or free disk guard."""
    inflight = size_bytes * concurrency
    if size_bytes >= 16 * MIB and inflight > max_inflight_bytes:
        return (
            f"estimated in-flight working set ({inflight // MIB} MiB) exceeds safe RAM budget "
            f"({max_inflight_bytes // MIB} MiB)"
        )
    # Large objects need room for prefill/GET objects plus PUT writes in the store data dir.
    min_disk = max(3 * size_bytes, 2 * GIB) if size_bytes >= 16 * MIB else 512 * MIB
    if free_disk_bytes < min_disk:
        return (
            f"insufficient free disk space ({free_disk_bytes // MIB} MiB free, "
            f"need >= {min_disk // MIB} MiB for {size_bytes // MIB} MiB phase)"
        )
    return None


def warp_objects_for_size(size_bytes: int, concurrency: int) -> int:
    """Bound warp object count on large objects so prepare/GET phases do not fill runner disk."""
    if size_bytes <= 1 * MIB:
        return max(256, concurrency * 4)
    if size_bytes <= 16 * MIB:
        return max(8, min(16, max(8, concurrency)))
    if size_bytes <= 64 * MIB:
        return 4
    return 2


def phase_duration_for_size(size_bytes: int, base_duration_sec: float) -> float:
    """Scale measurement window for large objects so >=1 full transfer completes."""
    if size_bytes >= 1 * GIB:
        return max(base_duration_sec, 12.0)
    if size_bytes >= 256 * MIB:
        return max(base_duration_sec, 6.0)
    if size_bytes >= 64 * MIB:
        return max(base_duration_sec, 4.0)
    if size_bytes >= 16 * MIB:
        return max(base_duration_sec, 3.0)
    return base_duration_sec


def verify_sha256(data: bytes, expected_hex: str) -> None:
    actual = hashlib.sha256(data).hexdigest().lower()
    want = expected_hex.strip().lower()
    if actual != want:
        raise ValueError(f"checksum mismatch: expected {want}, got {actual}")


def pick_hs5_asset(plat: Optional[str] = None, machine: Optional[str] = None) -> Optional[str]:
    p = sys.platform if plat is None else plat
    if not p.startswith("linux"):
        return None
    arch = (machine if machine is not None else platform.machine()).lower()
    if arch in ("x86_64", "amd64"):
        return "hs5-amd64-musl.xz"
    if arch in ("aarch64", "arm64"):
        return "hs5-arm64-musl.xz"
    return None


def pick_versitygw_asset(
    plat: Optional[str] = None,
    machine: Optional[str] = None,
    tag: str = VERSITYGW_TAG,
) -> Optional[str]:
    p = sys.platform if plat is None else plat
    arch = (machine if machine is not None else platform.machine()).lower()
    if arch in ("x86_64", "amd64"):
        arch_name = "x86_64"
    elif arch in ("aarch64", "arm64"):
        arch_name = "arm64"
    else:
        return None
    if p.startswith("linux"):
        return f"versitygw_{tag}_Linux_{arch_name}.tar.gz"
    if p == "win32":
        return f"versitygw_{tag}_Windows_{arch_name}.zip"
    if p == "darwin":
        return f"versitygw_{tag}_Darwin_{arch_name}.tar.gz"
    return None


def _atomic_write_executable(dest_dir: str, bin_name: str, data: bytes) -> str:
    os.makedirs(dest_dir, exist_ok=True)
    target = os.path.join(dest_dir, bin_name)
    fd, tmp_path = tempfile.mkstemp(prefix=f".{bin_name}_", dir=dest_dir)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        if sys.platform != "win32":
            os.chmod(tmp_path, 0o755)
        os.replace(tmp_path, target)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise
    return target


def ensure_hs5_binary(tag: str = HS5_TAG) -> Optional[str]:
    existing = find_hs5_binary()
    if existing:
        return existing
    asset = pick_hs5_asset()
    if asset is None:
        return None
    want_sha = PINNED_HS5_SHA256.get((tag, asset))
    if not want_sha:
        raise RuntimeError(f"no pinned sha256 for HS5 {tag} {asset}")
    url = f"https://github.com/uroni/hs5/releases/download/{tag}/{asset}"
    with urllib.request.urlopen(url, timeout=600) as r:
        compressed = r.read()
    verify_sha256(compressed, want_sha)
    raw_bin = lzma.decompress(compressed)
    return _atomic_write_executable(os.path.join(REPO_ROOT, ".tmp", "hs5"), "hs5", raw_bin)


def _extract_member_bytes(asset: str, archive_bytes: bytes, target_name: str) -> bytes:
    if asset.endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(archive_bytes)) as zf:
            for name in zf.namelist():
                if os.path.basename(name) == target_name:
                    with zf.open(name) as src:
                        return src.read()
        raise RuntimeError(f"{asset} contains no {target_name}")
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as tf:
        for member in tf.getmembers():
            if member.isfile() and os.path.basename(member.name) == target_name:
                fobj = tf.extractfile(member)
                if fobj is not None:
                    return fobj.read()
    raise RuntimeError(f"{asset} contains no {target_name}")


def ensure_versitygw_binary(tag: str = VERSITYGW_TAG) -> Optional[str]:
    existing = find_versitygw_binary()
    if existing:
        return existing
    asset = pick_versitygw_asset(tag=tag)
    if asset is None:
        return None
    want_sha = PINNED_VERSITYGW_SHA256.get((tag, asset))
    if not want_sha:
        raise RuntimeError(f"no pinned sha256 for VersityGW {tag} {asset}")
    url = f"https://github.com/versity/versitygw/releases/download/{tag}/{asset}"
    with urllib.request.urlopen(url, timeout=600) as r:
        archive = r.read()
    verify_sha256(archive, want_sha)
    bin_name = "versitygw.exe" if sys.platform == "win32" else "versitygw"
    raw_bin = _extract_member_bytes(asset, archive, bin_name)
    return _atomic_write_executable(os.path.join(REPO_ROOT, ".tmp", "versitygw"), bin_name, raw_bin)


def find_hs5_binary() -> Optional[str]:
    candidates = [
        os.path.join(REPO_ROOT, ".tmp", "hs5", "hs5"),
        shutil.which("hs5"),
    ]
    return next((p for p in candidates if p and os.path.isfile(p)), None)


def find_versitygw_binary() -> Optional[str]:
    candidates = [
        os.path.join(REPO_ROOT, ".tmp", "versitygw", "versitygw.exe"),
        os.path.join(REPO_ROOT, ".tmp", "versitygw", "versitygw"),
        shutil.which("versitygw.exe"),
        shutil.which("versitygw"),
    ]
    return next((p for p in candidates if p and os.path.isfile(p)), None)


def discover_store_binaries(args: Optional[argparse.Namespace] = None) -> Dict[str, Optional[str]]:
    minio_def, mc_def = rwb.find_minio_binaries()
    awanfs_bin = getattr(args, "awanfs_bin", "") if args else ""
    minio_bin = getattr(args, "minio_bin", "") if args else ""
    mc_bin = getattr(args, "mc_bin", "") if args else ""
    rustfs_bin = getattr(args, "rustfs_bin", "") if args else ""
    garage_bin = getattr(args, "garage_bin", "") if args else ""
    seaweedfs_bin = getattr(args, "seaweedfs_bin", "") if args else ""
    hs5_bin = getattr(args, "hs5_bin", "") if args else ""
    versitygw_bin = getattr(args, "versitygw_bin", "") if args else ""
    return {
        "AwanFS": awanfs_bin or cs._default_awanfs_bin(),
        "MinIO": minio_bin or minio_def,
        "mc": mc_bin or mc_def,
        "RustFS": rustfs_bin or rwb.find_rustfs_binary(),
        "Garage": garage_bin or cs.find_garage_binary(),
        "SeaweedFS": seaweedfs_bin or cs.find_seaweedfs_binary(),
        "HS5": hs5_bin or find_hs5_binary(),
        "VersityGW": versitygw_bin or find_versitygw_binary(),
    }


def hs5_run_argv(
    hs5_bin: str,
    port: int,
    data_dir: str,
    access_key: str,
    secret_key: str,
    bucket: str,
) -> List[str]:
    """Single-node HS5 default startup (durable commit, no --manual-commit, no --wal-mode)."""
    return [
        hs5_bin,
        "run",
        "-i", "127.0.0.1",
        "-p", str(port),
        "-s", data_dir,
        "--init-root-access-key", access_key,
        "--init-root-password", secret_key,
        "--init-create-bucket", bucket,
    ]


def versitygw_run_argv(
    vgw_bin: str,
    port: int,
    store_dir: str,
    iam_dir: str,
    access_key: str,
    secret_key: str,
) -> List[str]:
    """Single-node VersityGW default startup (POSIX backend, default fsync=false)."""
    return [
        vgw_bin,
        "--port", f"127.0.0.1:{port}",
        "--access", access_key,
        "--secret", secret_key,
        "--iam-dir", iam_dir,
        "--quiet",
        "posix",
        store_dir,
    ]


def _signed_create_bucket_and_probe(port: int, bucket: str, auth: cs.S3Auth, timeout_sec: float = 15.0) -> None:
    signer = cs.SigV4Signer(auth)
    host_hdr = f"127.0.0.1:{port}"
    deadline = time.time() + timeout_sec
    last_err = ""
    while time.time() < deadline:
        try:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
            hdrs = signer.sign_headers("PUT", f"/{bucket}", host_hdr, {"Content-Length": "0", "Connection": "close"})
            conn.request("PUT", f"/{bucket}", body=b"", headers=hdrs)
            resp = conn.getresponse()
            body = resp.read()
            conn.close()
            if resp.status in (200, 409):
                if cs._signed_put_ok("127.0.0.1", port, bucket, auth):
                    return
                last_err = "signed probe PUT failed"
            else:
                last_err = f"bucket PUT HTTP {resp.status}: {body.decode('utf-8', 'replace')[:120]}"
        except Exception as e:  # noqa: BLE001
            last_err = str(e)
        time.sleep(0.2)
    raise RuntimeError(last_err or "bucket setup timed out")


def _start_hs5(hs5_bin: Optional[str], n_cores: int, data_root: str) -> Tuple[subprocess.Popen, int, str, str, cs.S3Auth]:
    if not hs5_bin or not os.path.isfile(hs5_bin):
        if sys.platform != "linux":
            raise RuntimeError("HS5 binary not found (upstream releases Linux binaries only)")
        raise RuntimeError("HS5 binary not found")
    data = tempfile.mkdtemp(prefix="multistore_hs5_", dir=data_root)
    port = rwb.get_free_port()
    log_path = os.path.join(data_root, f"multistore_hs5_{port}.log")
    auth = cs.S3Auth(access_key="root", secret_key="hs5benchpass123", region="us-east-1")
    argv = hs5_run_argv(hs5_bin, port, data, auth.access_key, auth.secret_key, cs.BUCKET)
    proc = cs._spawn_pinned(argv, n_cores, log_path)
    err = cs._wait_port(proc, port, timeout=25.0)
    if err:
        cs._stop_proc(proc)
        tail = cs._tail_log(log_path)
        shutil.rmtree(data, ignore_errors=True)
        raise RuntimeError(f"hs5 {err}" + (f": {tail}" if tail else ""))
    deadline = time.time() + 15.0
    while time.time() < deadline:
        if proc.poll() is not None:
            tail = cs._tail_log(log_path)
            shutil.rmtree(data, ignore_errors=True)
            raise RuntimeError(f"hs5 exited with code {proc.returncode}" + (f": {tail}" if tail else ""))
        if cs._signed_put_ok("127.0.0.1", port, cs.BUCKET, auth):
            return proc, port, data, log_path, auth
        time.sleep(0.2)
    cs._stop_proc(proc)
    tail = cs._tail_log(log_path)
    shutil.rmtree(data, ignore_errors=True)
    raise RuntimeError("hs5 setup failed: signed PUT probe failed" + (f": {tail}" if tail else ""))


def _start_versitygw(
    vgw_bin: Optional[str],
    n_cores: int,
    data_root: str,
) -> Tuple[subprocess.Popen, int, str, str, cs.S3Auth]:
    if not vgw_bin or not os.path.isfile(vgw_bin):
        raise RuntimeError("versitygw binary not found")
    root_dir = tempfile.mkdtemp(prefix="multistore_vgw_", dir=data_root)
    store_dir = os.path.join(root_dir, "store")
    iam_dir = os.path.join(root_dir, "iam")
    os.makedirs(store_dir, exist_ok=True)
    os.makedirs(iam_dir, exist_ok=True)
    port = rwb.get_free_port()
    log_path = os.path.join(data_root, f"multistore_vgw_{port}.log")
    auth = cs.S3Auth(access_key="vgwadmin", secret_key="vgwbenchpass123", region="us-east-1")
    argv = versitygw_run_argv(vgw_bin, port, store_dir, iam_dir, auth.access_key, auth.secret_key)
    proc = cs._spawn_pinned(argv, n_cores, log_path)
    err = cs._wait_port(proc, port, timeout=20.0)
    if err:
        cs._stop_proc(proc)
        tail = cs._tail_log(log_path)
        shutil.rmtree(root_dir, ignore_errors=True)
        raise RuntimeError(f"versitygw {err}" + (f": {tail}" if tail else ""))
    try:
        _signed_create_bucket_and_probe(port, cs.BUCKET, auth)
        return proc, port, root_dir, log_path, auth
    except Exception as e:
        cs._stop_proc(proc)
        tail = cs._tail_log(log_path)
        shutil.rmtree(root_dir, ignore_errors=True)
        raise RuntimeError(f"versitygw setup failed: {e}" + (f" | {tail}" if tail else "")) from e


def make_starter(
    store: str,
    n_cores: int,
    data_root: str,
    bins: Dict[str, Optional[str]],
    driver: str,
) -> Callable[[int], Tuple]:
    """Return a starter(n_cores) callable for `store` using documented defaults only."""
    awanfs_auth = cs.default_s3_auth_for("AwanFS") if driver == "warp" else None
    starters: Dict[str, Callable[[int], Tuple]] = {
        "AwanFS": lambda c: cs._start_awanfs(bins.get("AwanFS"), c, data_root, durability="group", auth=awanfs_auth),
        "MinIO": lambda c: cs._start_minio(bins.get("MinIO"), bins.get("mc"), c, data_root),
        "RustFS": lambda c: cs._start_rustfs(bins.get("RustFS"), bins.get("mc"), c, data_root),
        "Garage": lambda c: cs._start_garage(bins.get("Garage"), c, data_root),
        "SeaweedFS": lambda c: cs._start_seaweedfs(bins.get("SeaweedFS"), c, data_root),
        "HS5": lambda c: _start_hs5(bins.get("HS5"), c, data_root),
        "VersityGW": lambda c: _start_versitygw(bins.get("VersityGW"), c, data_root),
    }
    if store not in starters:
        raise ValueError(f"unknown store {store!r}")
    return starters[store]


def _default_auth_for_store(store: str, auth: Optional[cs.S3Auth]) -> cs.S3Auth:
    if auth is not None:
        return auth
    if store == "HS5":
        return cs.S3Auth("root", "hs5benchpass123", region="us-east-1")
    if store == "VersityGW":
        return cs.S3Auth("vgwadmin", "vgwbenchpass123", region="us-east-1")
    return cs.default_s3_auth_for(store)


def range_objects_for_size(size_bytes: int) -> int:
    """Bound prefilled objects for Range GET / Python Mixed so large sizes stay inside runner disk."""
    if size_bytes <= 1 * MIB:
        return 16
    if size_bytes <= 64 * MIB:
        return 4
    if size_bytes <= 256 * MIB:
        return 2
    return 1


def _payload_for_size(size_bytes: int, seed: int) -> bytes:
    if size_bytes <= 1 * MIB:
        return cs.deterministic_bytes(size_bytes, seed)
    chunk = cs.deterministic_bytes(1 * MIB, seed)
    reps, rem = divmod(size_bytes, len(chunk))
    return chunk * reps + chunk[:rem]


def _prefill_keys(
    host: str,
    port: int,
    bucket: str,
    key_prefix: str,
    size_bytes: int,
    n_keys: int,
    seed: int,
    auth: Optional[cs.S3Auth] = None,
    timeout_sec: float = 120.0,
) -> Optional[str]:
    """Uploads `n_keys` deterministic objects at `{key_prefix}/{idx:03d}` using SigV4 when auth is given."""
    signer = cs.SigV4Signer(auth) if auth is not None else None
    host_hdr = f"{host}:{port}"
    payload = _payload_for_size(size_bytes, seed)
    base_headers = {"Content-Length": str(len(payload)), "Connection": "keep-alive"}
    conn = http.client.HTTPConnection(host, port, timeout=max(15.0, min(timeout_sec, 60.0)))
    try:
        for idx in range(n_keys):
            path = f"/{bucket}/{key_prefix}/{idx:03d}"
            req_hdrs = cs._make_headers(signer, "PUT", path, host_hdr, base_headers)
            conn.request("PUT", path, body=payload, headers=req_hdrs)
            resp = conn.getresponse()
            resp.read()
            if resp.status not in (200, 201, 204):
                return f"prefill {key_prefix} HTTP {resp.status}"
        return None
    except Exception as e:  # noqa: BLE001
        return f"prefill {key_prefix} {type(e).__name__}: {e}"
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _run_range_get_phase_with_cpu(
    host: str,
    port: int,
    bucket: str,
    size_bytes: int,
    concurrency: int,
    duration_sec: float,
    server_pid: Optional[int] = None,
    shares_cores: bool = False,
    cli_cores: Optional[Sequence[int]] = None,
    auth: Optional[cs.S3Auth] = None,
    seed: int = 42,
    prefill: bool = True,
) -> cs.PointResult:
    """Runs 4 KiB RFC 9110 Range GET (`Range: bytes=0-4095`, HTTP 206) across `concurrency` threads."""
    if size_bytes <= 0:
        raise ValueError(f"size_bytes must be >= 1, got {size_bytes}")
    n_cli_cores = len(cli_cores) if cli_cores else None
    n_keys = range_objects_for_size(size_bytes)
    key_prefix = f"bench-range/{size_bytes}"
    if prefill:
        err = _prefill_keys(
            host=host,
            port=port,
            bucket=bucket,
            key_prefix=key_prefix,
            size_bytes=size_bytes,
            n_keys=n_keys,
            seed=seed,
            auth=auth,
        )
        if err:
            return cs.PointResult(
                reason=err,
                shares_cores=shares_cores,
                client_cores_given=n_cli_cores,
                concurrency=concurrency,
            )

    range_end = min(RANGE_GET_BYTES - 1, size_bytes - 1)
    cpu_0 = cs.process_cpu_times_total(server_pid) if server_pid else None
    res = cs._run_http_threads(
        host=host,
        port=port,
        concurrency=concurrency,
        duration_sec=duration_sec,
        size=size_bytes,
        request_fn=lambda wid, rc: cs.RequestSpec(
            "GET", f"{key_prefix}/{(wid + rc) % n_keys:03d}", 0, range_end
        ),
        bucket=bucket,
        auth=auth,
        validate_get_size=False,
        label=f"range-get {size_bytes}B c={concurrency}",
    )
    cpu_1 = cs.process_cpu_times_total(server_pid) if server_pid else None
    return cs.aggregate_worker_results(
        [res],
        wall_sec=res.wall_sec,
        server_cpu_before=cpu_0,
        server_cpu_after=cpu_1,
        shares_cores=shares_cores,
        client_cores_given=n_cli_cores,
        client_procs=1,
        concurrency=concurrency,
    )


def _run_mixed_phase_with_cpu(
    host: str,
    port: int,
    bucket: str,
    size_bytes: int,
    concurrency: int,
    duration_sec: float,
    server_pid: Optional[int] = None,
    shares_cores: bool = False,
    cli_cores: Optional[Sequence[int]] = None,
    auth: Optional[cs.S3Auth] = None,
    seed: int = 42,
    prefill: bool = True,
) -> cs.PointResult:
    """Python fallback for Mixed (80% GET / 20% PUT) when `warp` is not used."""
    n_cli_cores = len(cli_cores) if cli_cores else None
    n_keys = range_objects_for_size(size_bytes)
    key_prefix = f"bench-mixed/{size_bytes}"
    if prefill:
        err = _prefill_keys(
            host=host,
            port=port,
            bucket=bucket,
            key_prefix=key_prefix,
            size_bytes=size_bytes,
            n_keys=n_keys,
            seed=seed,
            auth=auth,
        )
        if err:
            return cs.PointResult(
                reason=err,
                shares_cores=shares_cores,
                client_cores_given=n_cli_cores,
                concurrency=concurrency,
            )

    payload = _payload_for_size(size_bytes, seed + 1)
    cpu_0 = cs.process_cpu_times_total(server_pid) if server_pid else None
    res = cs._run_http_threads(
        host=host,
        port=port,
        concurrency=concurrency,
        duration_sec=duration_sec,
        size=size_bytes,
        request_fn=lambda wid, rc: cs.RequestSpec(
            "PUT" if (rc % 5 == 0) else "GET", f"{key_prefix}/{(wid + rc) % n_keys:03d}"
        ),
        payload=payload,
        bucket=bucket,
        auth=auth,
        validate_get_size=True,
        label=f"mixed {size_bytes}B c={concurrency}",
    )
    cpu_1 = cs.process_cpu_times_total(server_pid) if server_pid else None
    return cs.aggregate_worker_results(
        [res],
        wall_sec=res.wall_sec,
        server_cpu_before=cpu_0,
        server_cpu_after=cpu_1,
        shares_cores=shares_cores,
        client_cores_given=n_cli_cores,
        client_procs=1,
        concurrency=concurrency,
    )


def _run_one_cell(
    store: str,
    op: str,
    size_bytes: int,
    concurrency: int,
    duration_sec: float,
    host: str,
    port: int,
    server_pid: int,
    n_cores: int,
    shares_cores: bool,
    cli_cores: Sequence[int],
    auth: cs.S3Auth,
    driver: str,
    warp_bin: Optional[str],
    seed: int,
    data_root: str,
    prefill_range: bool = True,
) -> cs.PointResult:
    eff_dur = phase_duration_for_size(size_bytes, duration_sec)
    if op == "Range GET":
        return _run_range_get_phase_with_cpu(
            host=host,
            port=port,
            bucket=cs.BUCKET,
            size_bytes=size_bytes,
            concurrency=concurrency,
            duration_sec=eff_dur,
            server_pid=server_pid,
            shares_cores=shares_cores,
            cli_cores=cli_cores,
            auth=auth,
            seed=seed,
            prefill=prefill_range,
        )
    if op == "Mixed":
        if driver == "warp" and warp_bin:
            return cs._run_warp_phase_with_cpu(
                warp_bin=warp_bin,
                host=host,
                port=port,
                bucket=cs.BUCKET,
                op="mixed",
                size=size_bytes,
                concurrency=concurrency,
                duration_sec=eff_dur,
                server_pid=server_pid,
                n_cores=n_cores,
                shares_cores=shares_cores,
                cli_cores=cli_cores,
                access_key=auth.access_key,
                secret_key=auth.secret_key,
                objects=warp_objects_for_size(size_bytes, concurrency),
                profile_threads=False,
                data_root=data_root,
                get_distrib=80,
                put_distrib=20,
            )
        return _run_mixed_phase_with_cpu(
            host=host,
            port=port,
            bucket=cs.BUCKET,
            size_bytes=size_bytes,
            concurrency=concurrency,
            duration_sec=eff_dur,
            server_pid=server_pid,
            shares_cores=shares_cores,
            cli_cores=cli_cores,
            auth=auth,
            seed=seed,
            prefill=True,
        )

    pattern = "seq-write" if op == "PUT" else "seq-read"
    if driver == "warp" and warp_bin:
        return cs._run_warp_phase_with_cpu(
            warp_bin=warp_bin,
            host=host,
            port=port,
            bucket=cs.BUCKET,
            op=pattern,
            size=size_bytes,
            concurrency=concurrency,
            duration_sec=eff_dur,
            server_pid=server_pid,
            n_cores=n_cores,
            shares_cores=shares_cores,
            cli_cores=cli_cores,
            access_key=auth.access_key,
            secret_key=auth.secret_key,
            objects=warp_objects_for_size(size_bytes, concurrency),
            profile_threads=False,
            data_root=data_root,
        )
    prefill = min(64 * MIB, max(size_bytes, 4 * size_bytes if size_bytes <= 16 * MIB else size_bytes))
    return cs._run_pattern_phase_with_cpu(
        host=host,
        port=port,
        bucket=cs.BUCKET,
        pattern=pattern,
        size=size_bytes,
        concurrency=concurrency,
        duration_sec=eff_dur,
        seed=seed,
        prefill_bytes=prefill,
        server_pid=server_pid,
        shares_cores=shares_cores,
        profile_threads=False,
        auth=auth,
        client_procs=1,
        cli_cores=cli_cores,
        data_root=data_root,
    )


def _cleanup_server(proc: Optional[subprocess.Popen], data_dir: str, log_path: str) -> None:
    cs._stop_proc(proc)
    if data_dir:
        shutil.rmtree(data_dir, ignore_errors=True)
    if log_path:
        try:
            os.remove(log_path)
        except OSError:
            pass


def measure_store_cells(
    store: str,
    starter: Callable[[int], Tuple],
    n_cores: int,
    cli_cores: Sequence[int],
    shares_cores: bool,
    ops: Sequence[str],
    sizes: Sequence[Tuple[str, int]],
    concurrencies: Sequence[int],
    duration_sec: float,
    data_root: str,
    driver: str,
    warp_bin: Optional[str],
    seed: int = 42,
    max_inflight_bytes: Optional[int] = None,
) -> Dict[Tuple[str, str, int], cs.PointResult]:
    """Measure one `(store, n_cores)` slice; cleans data dirs per large size and on errors."""
    out: Dict[Tuple[str, str, int], cs.PointResult] = {}
    ram_cap = default_max_inflight_bytes() if max_inflight_bytes is None else max_inflight_bytes

    # Small/medium sizes (<= 1 MiB) share one server instance; large sizes (>= 16 MiB)
    # get an isolated server instance each so disk usage stays bounded on hosted runners.
    small_sizes = [(lbl, sz) for lbl, sz in sizes if sz <= 1 * MIB]
    large_sizes = [(lbl, sz) for lbl, sz in sizes if sz > 1 * MIB]
    groups: List[List[Tuple[str, int]]] = []
    if small_sizes:
        groups.append(small_sizes)
    for item in large_sizes:
        groups.append([item])

    for group in groups:
        eligible: List[Tuple[str, int, str, int]] = []
        for sz_lbl, sz_bytes in group:
            free_disk = shutil.disk_usage(data_root).free
            for op in ops:
                for conc in concurrencies:
                    skip_reason = check_cell_resource_budget(sz_bytes, conc, free_disk, ram_cap)
                    if skip_reason is not None:
                        out[(op, sz_lbl, conc)] = cs.PointResult(reason=skip_reason, shares_cores=shares_cores, concurrency=conc)
                    else:
                        eligible.append((op, sz_bytes, sz_lbl, conc))
        if not eligible:
            continue

        proc: Optional[subprocess.Popen] = None
        data_dir = ""
        log_path = ""
        try:
            proc, port, data_dir, log_path, raw_auth = cs._unpack_starter_result(starter(n_cores))
        except Exception as e:  # noqa: BLE001
            reason = str(e).strip() or f"{store} failed to start"
            for op, _sz_bytes, sz_lbl, conc in eligible:
                out[(op, sz_lbl, conc)] = cs.PointResult(reason=reason, shares_cores=shares_cores, concurrency=conc)
            # If the whole store failed to start on the first group, propagate that clear
            # startup failure to remaining groups without repeatedly retrying broken binaries.
            if group is groups[0]:
                for rem_group in groups[1:]:
                    for sz_lbl, _sz_bytes in rem_group:
                        for op in ops:
                            for conc in concurrencies:
                                out.setdefault(
                                    (op, sz_lbl, conc),
                                    cs.PointResult(reason=reason, shares_cores=shares_cores, concurrency=conc),
                                )
                break
            continue

        eff_auth = _default_auth_for_store(store, raw_auth)
        try:
            cs.pin_process(os.getpid(), cli_cores)
            if driver != "warp":
                # Python driver reads objects uploaded before GET phases.
                need_get = "GET" in ops
                if need_get:
                    max_sz = max(sz for _, sz in group)
                    if max_sz <= 1 * MIB:
                        prefill_err = cs._prefill_server(
                            "127.0.0.1", port, cs.BUCKET, seed, 16 * MIB, ["seq-read"], [sz for _, sz in group], auth=raw_auth
                        )
                        if prefill_err:
                            for op, _sz_bytes, sz_lbl, conc in eligible:
                                out[(op, sz_lbl, conc)] = cs.PointResult(
                                    reason=prefill_err, shares_cores=shares_cores, concurrency=conc
                                )
                            continue

            prefilled_range_sizes = set()
            for op, sz_bytes, sz_lbl, conc in eligible:
                if sz_bytes >= 16 * MIB:
                    live_reason = check_cell_resource_budget(
                        sz_bytes, conc, shutil.disk_usage(data_root).free, ram_cap
                    )
                    if live_reason is not None:
                        out[(op, sz_lbl, conc)] = cs.PointResult(
                            reason=live_reason, shares_cores=shares_cores, concurrency=conc
                        )
                        continue
                if proc.poll() is not None:
                    tail = cs._tail_log(log_path)
                    reason = f"{store} exited (code {proc.returncode})" + (f": {tail}" if tail else "")
                    out[(op, sz_lbl, conc)] = cs.PointResult(reason=reason, shares_cores=shares_cores, concurrency=conc)
                    continue
                print(f"    {store} N={n_cores} {op} {sz_lbl} c={conc}...", flush=True)
                try:
                    pt = _run_one_cell(
                        store=store,
                        op=op,
                        size_bytes=sz_bytes,
                        concurrency=conc,
                        duration_sec=duration_sec,
                        host="127.0.0.1",
                        port=port,
                        server_pid=proc.pid,
                        n_cores=n_cores,
                        shares_cores=shares_cores,
                        cli_cores=cli_cores,
                        auth=eff_auth,
                        driver=driver,
                        warp_bin=warp_bin,
                        seed=seed,
                        data_root=data_root,
                        prefill_range=(sz_bytes not in prefilled_range_sizes),
                    )
                except Exception as e:  # noqa: BLE001
                    pt = cs.PointResult(reason=str(e).strip() or "cell failed", shares_cores=shares_cores, concurrency=conc)
                if op == "Range GET" and (pt.measured or not (pt.reason or "").startswith("prefill ")):
                    prefilled_range_sizes.add(sz_bytes)
                if not pt.measured and proc.poll() is not None:
                    tail = cs._tail_log(log_path)
                    pt.reason = f"{store} exited during {op} {sz_lbl} c={conc} (code {proc.returncode})" + (
                        f": {tail}" if tail else ""
                    )
                out[(op, sz_lbl, conc)] = pt
        finally:
            _cleanup_server(proc, data_dir, log_path)
    return out


def store_metadata_rows(os_name: Optional[str] = None) -> List[Dict[str, object]]:
    plat = os.name if os_name is None else os_name
    base_rows = {
        srv: (doc, sync, notes)
        for srv, doc, sync, notes in cs.server_durability_rows(plat)
    }
    versions = {
        "AwanFS": "main (repo release build)",
        "MinIO": cs.MINIO_RELEASE,
        "RustFS": "1.0.5",
        "Garage": "v2.5.0",
        "SeaweedFS": "4.54",
        "HS5": HS5_TAG,
        "VersityGW": VERSITYGW_TAG,
    }
    extra = {
        "HS5": (
            "hs5 run (default commit, no --manual-commit, no --wal-mode)",
            "Yes",
            "Syncs data0 and index.lmdb before answering, batching commits up to 10 ms; Linux binaries only.",
        ),
        "VersityGW": (
            "versitygw posix (default --fsync=false)",
            "No",
            "POSIX filesystem gateway; --fsync is off by default so PUTs write to page cache without fsync.",
        ),
    }
    rows: List[Dict[str, object]] = []
    for store in DEFAULT_STORES:
        if store in base_rows:
            doc, sync_str, notes = base_rows[store]
            waits_sync = sync_str.strip().lower().startswith("yes")
        else:
            doc, sync_str, notes = extra[store]
            waits_sync = sync_str.strip().lower().startswith("yes")
        rows.append(
            {
                "store": store,
                "version": versions[store],
                "default_durability": doc,
                "put_waits_for_sync": waits_sync,
                "put_waits_for_sync_label": sync_str,
                "notes": notes,
            }
        )
    return rows


def compute_unfavorable_rows(records: Sequence[CellRecord]) -> List[Dict[str, object]]:
    sync_map = {m["store"]: bool(m["put_waits_for_sync"]) for m in store_metadata_rows()}
    awanfs_map: Dict[Tuple[str, str, int, int], CellRecord] = {
        (r.op, r.size, r.cores, r.concurrency): r
        for r in records
        if r.store == "AwanFS" and r.measured
    }
    unfavorable: List[Dict[str, object]] = []
    for r in records:
        if r.store == "AwanFS" or not r.measured or r.ops_per_sec is None:
            continue
        aw = awanfs_map.get((r.op, r.size, r.cores, r.concurrency))
        if aw is None or aw.ops_per_sec is None or aw.ops_per_sec <= 0:
            continue
        if r.ops_per_sec > aw.ops_per_sec:
            unfavorable.append(
                {
                    "op": r.op,
                    "size": r.size,
                    "size_bytes": r.size_bytes,
                    "cores": r.cores,
                    "concurrency": r.concurrency,
                    "awanfs_ops_per_sec": round(aw.ops_per_sec, 4),
                    "awanfs_mib_per_sec": round(aw.mib_per_sec, 4) if aw.mib_per_sec is not None else None,
                    "competitor": r.store,
                    "competitor_ops_per_sec": round(r.ops_per_sec, 4),
                    "competitor_mib_per_sec": round(r.mib_per_sec, 4) if r.mib_per_sec is not None else None,
                    "ratio": round(r.ops_per_sec / aw.ops_per_sec, 4),
                    "competitor_put_waits_for_sync": sync_map.get(r.store),
                }
            )
    unfavorable.sort(
        key=lambda x: (x["op"], x["size_bytes"], x["cores"], x["concurrency"], -x["ratio"], x["competitor"])
    )
    return unfavorable


def build_json_report(
    command: str,
    run_id: str,
    stores: Sequence[str],
    ops: Sequence[str],
    sizes: Sequence[Tuple[str, int]],
    concurrencies: Sequence[int],
    cores: Sequence[int],
    runs: int,
    duration_sec: float,
    driver: str,
    seed: int,
    records: Sequence[CellRecord],
) -> Dict[str, object]:
    meta_by_store = {m["store"]: m for m in store_metadata_rows()}
    stores_meta = [meta_by_store[s] for s in stores if s in meta_by_store]
    measured_count = sum(1 for r in records if r.measured)
    unmeasured_count = len(records) - measured_count
    unfavorable = compute_unfavorable_rows(records)
    return {
        "schema_version": 1,
        "issue": 727,
        "command": command,
        "run_id": run_id,
        "generated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "machine": {
            "hostname": platform.node(),
            "platform": platform.platform(),
            "logical_cores": os.cpu_count() or 1,
            "ram_gb": rwb.host_ram_gb(),
            "cpu_model": rwb.cpu_model(),
        },
        "config": {
            "stores": list(stores),
            "ops": list(ops),
            "sizes": [lbl for lbl, _ in sizes],
            "size_bytes": {lbl: sz for lbl, sz in sizes},
            "concurrencies": list(concurrencies),
            "cores": list(cores),
            "runs": runs,
            "duration_sec": duration_sec,
            "driver": driver,
            "seed": seed,
        },
        "stores_metadata": stores_meta,
        "records": [dataclasses.asdict(r) for r in records],
        "summary": {
            "total_cells": len(records),
            "measured_cells": measured_count,
            "unmeasured_cells": unmeasured_count,
            "unfavorable_rows": unfavorable,
        },
    }


def _fmt_ops(val: Optional[float]) -> str:
    if val is None:
        return "-"
    return f"{val:,.2f}" if val < 100 else f"{val:,.0f}"


def _clean_cell_text(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip().replace("|", "/")


def render_markdown(payload: Dict[str, object]) -> str:
    cmd = str(payload.get("command", ""))
    run_id = str(payload.get("run_id", "") or "")
    header_cmd = f"Command: `{cmd}`" + (f" (run {run_id})" if run_id else "")
    machine = payload["machine"]
    cfg = payload["config"]
    summary = payload["summary"]
    records = payload["records"]
    stores_meta = payload["stores_metadata"]

    lines: List[str] = [
        header_cmd,
        "",
        f"# Multi-Store S3 Benchmark: {', '.join(cfg['stores'])} ({payload['generated_utc']})",
        "",
        f"- **Machine:** {machine['hostname']} ({machine['platform']}, {machine['logical_cores']} logical cores, {machine['ram_gb']} GB RAM, CPU: {machine['cpu_model']})",
        f"- **Matrix:** `ops = {', '.join(cfg['ops'])}`, `sizes = {', '.join(cfg['sizes'])}`, `cores = {', '.join(str(c) for c in cfg['cores'])}`, `concurrencies = {', '.join(str(c) for c in cfg['concurrencies'])}`",
        f"- **Protocol & Aggregation:** driver = `{cfg['driver']}`, {cfg['runs']} alternating runs per cell (median reported), base phase = {cfg['duration_sec']}s (scaled up for >=16 MiB), seed = `{cfg['seed']}`, defaults-only per `AGENTS.md`.",
        f"- **Cells:** {summary['measured_cells']}/{summary['total_cells']} measured, {summary['unmeasured_cells']} unmeasured.",
    ]
    run_ids = payload.get("run_ids") or []
    if len(run_ids) > 1:
        lines.append(f"- **Run IDs:** {', '.join(str(r) for r in run_ids)}")
    src_cmds = payload.get("commands") or []
    if len(src_cmds) > 1:
        lines.append(f"- **Source Commands:** {'; '.join(f'`{c}`' for c in src_cmds)}")
    lines.extend([
        "",
        "## Store Defaults & Durability",
        "",
        "| Store | Version | Documented Default | PUT waits for sync? | Notes |",
        "|---|---|---|---|---|",
    ])
    for m in stores_meta:
        lines.append(
            f"| {m['store']} | {m['version']} | {_clean_cell_text(str(m['default_durability']))} | "
            f"{m['put_waits_for_sync_label']} | {_clean_cell_text(str(m['notes']))} |"
        )

    unfav = summary["unfavorable_rows"]
    lines.extend([
        "",
        "## Wins & Unfavorable Rows",
        "",
        f"- **Unfavorable comparisons (competitor ops/s > AwanFS ops/s):** {len(unfav)}",
        "",
        "### Unfavorable Rows (AwanFS < Competitor)",
        "",
    ])
    if unfav:
        lines.extend([
            "| Op | Size | Cores | Concurrency | AwanFS ops/s | AwanFS MiB/s | Competitor | Competitor ops/s | Competitor MiB/s | Competitor / AwanFS | Competitor syncs PUT? |",
            "|---|---|---:|---:|---:|---:|---|---:|---:|---:|---|",
        ])
        for u in unfav:
            sync_lbl = "Yes" if u["competitor_put_waits_for_sync"] else "No"
            lines.append(
                f"| {u['op']} | {u['size']} | {u['cores']} | {u['concurrency']} | "
                f"{_fmt_ops(u['awanfs_ops_per_sec'])} | {_fmt_ops(u['awanfs_mib_per_sec'])} | "
                f"{u['competitor']} | {_fmt_ops(u['competitor_ops_per_sec'])} | "
                f"{_fmt_ops(u['competitor_mib_per_sec'])} | {u['ratio']:.2f}x | {sync_lbl} |"
            )
    else:
        lines.append("None across measured cells.")

    lines.extend([
        "",
        "## All Cells",
        "",
        "| Store | Op | Size | Cores | Concurrency | ops/s | MiB/s | P50 (ms) | P99 (ms) | CPU % | Status |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|",
    ])
    unmeasured_rows = []
    for r in records:
        if r["status"] == "measured":
            cpu_s = f"{r['cpu_pct']:.1f}%" if r["cpu_pct"] is not None else "-"
            p50_s = f"{r['p50_ms']:.2f}" if r["p50_ms"] is not None else "-"
            p99_s = f"{r['p99_ms']:.2f}" if r["p99_ms"] is not None else "-"
            lines.append(
                f"| {r['store']} | {r['op']} | {r['size']} | {r['cores']} | {r['concurrency']} | "
                f"{_fmt_ops(r['ops_per_sec'])} | {_fmt_ops(r['mib_per_sec'])} | {p50_s} | {p99_s} | {cpu_s} | "
                f"measured ({r['runs_measured']}/{r['runs_requested']} runs) |"
            )
        else:
            reason = _clean_cell_text(str(r.get("reason") or "unknown"))
            lines.append(
                f"| {r['store']} | {r['op']} | {r['size']} | {r['cores']} | {r['concurrency']} | "
                f"- | - | - | - | - | not measured: {reason} |"
            )
            unmeasured_rows.append(r)

    if unmeasured_rows:
        lines.extend(["", "## Unmeasured Cells", ""])
        for r in unmeasured_rows:
            reason = _clean_cell_text(str(r.get("reason") or "unknown"))
            lines.append(
                f"- {r['store']} {r['op']} {r['size']} cores={r['cores']} c={r['concurrency']}: not measured: {reason}"
            )

    lines.append("")
    return "\n".join(lines)


def run_benchmark(a: argparse.Namespace, cmd_str: str) -> Dict[str, object]:
    stores = parse_stores(a.stores)
    ops = parse_ops(a.ops)
    sizes = parse_sizes(a.sizes)
    concurrencies = parse_concurrencies(a.concurrencies)
    cores = parse_cores(a.cores)
    total_cores = os.cpu_count() or 1

    data_root = os.path.abspath(a.data_dir or os.environ.get("RUNNER_TEMP") or tempfile.gettempdir())
    os.makedirs(data_root, exist_ok=True)
    bins = discover_store_binaries(a)
    warp_bin = rwb.find_warp_binary(a.warp_bin or None)
    driver = rwb.resolve_driver(a.driver, warp_bin=warp_bin)
    max_inflight = (a.max_inflight_mib * MIB) if a.max_inflight_mib > 0 else default_max_inflight_bytes()

    # Collect per-(store, op, size, n_cores, conc) runs across alternating store order.
    raw_runs: Dict[Tuple[str, str, str, int, int], List[cs.PointResult]] = {
        (store, op, sz_lbl, n, conc): []
        for store in stores
        for op in ops
        for sz_lbl, _ in sizes
        for n in cores
        for conc in concurrencies
    }

    orig_affinity = cs.get_process_affinity(os.getpid())
    try:
        for n in cores:
            if n > total_cores:
                reason = f"requested {n} cores > {total_cores} available"
                for store in stores:
                    for op in ops:
                        for sz_lbl, _ in sizes:
                            for conc in concurrencies:
                                raw_runs[(store, op, sz_lbl, n, conc)].append(cs.PointResult(reason=reason, concurrency=conc))
                continue

            cli_cores, shares = cs.client_cores_for(n, total_cores)
            for run_idx in range(a.runs):
                order = cs.server_order_for_run(run_idx, stores)
                for store in order:
                    print(
                        f"[N={n}, run {run_idx + 1}/{a.runs}] Measuring {store} "
                        f"(client cores={cli_cores}, shares={shares})...",
                        flush=True,
                    )
                    starter = make_starter(store, n, data_root, bins, driver)
                    phase_map = measure_store_cells(
                        store=store,
                        starter=starter,
                        n_cores=n,
                        cli_cores=cli_cores,
                        shares_cores=shares,
                        ops=ops,
                        sizes=sizes,
                        concurrencies=concurrencies,
                        duration_sec=a.duration,
                        data_root=data_root,
                        driver=driver,
                        warp_bin=warp_bin,
                        seed=a.seed + run_idx,
                        max_inflight_bytes=max_inflight,
                    )
                    for (op, sz_lbl, conc), pt in phase_map.items():
                        raw_runs[(store, op, sz_lbl, n, conc)].append(pt)
    finally:
        if orig_affinity:
            cs.pin_process(os.getpid(), orig_affinity)

    eff_run_id = a.run_id or os.environ.get("GITHUB_RUN_ID", "")
    size_bytes_lookup = dict(sizes)
    records: List[CellRecord] = []
    for store in stores:
        for op in ops:
            for sz_lbl, sz_bytes in sizes:
                for n in cores:
                    for conc in concurrencies:
                        pts = raw_runs[(store, op, sz_lbl, n, conc)]
                        agg = cs.aggregate_runs(pts)
                        runs_ok = sum(1 for p in pts if p.measured)
                        records.append(
                            CellRecord(
                                store=store,
                                op=op,
                                size=sz_lbl,
                                size_bytes=size_bytes_lookup[sz_lbl],
                                cores=n,
                                concurrency=conc,
                                status="measured" if agg.measured else "not_measured",
                                reason="" if agg.measured else (agg.reason or "measurement failed"),
                                ops_per_sec=agg.ops_per_sec,
                                mib_per_sec=agg.mib_per_sec,
                                p50_ms=agg.p50_ms,
                                p99_ms=agg.p99_ms,
                                cpu_pct=agg.cpu_pct,
                                ops_per_busy_core=agg.ops_per_busy_core,
                                shares_cores=agg.shares_cores,
                                wall_sec=agg.wall_sec,
                                runs_measured=runs_ok,
                                runs_requested=a.runs,
                                run_id=eff_run_id,
                            )
                        )

    return build_json_report(
        command=cmd_str,
        run_id=eff_run_id,
        stores=stores,
        ops=ops,
        sizes=sizes,
        concurrencies=concurrencies,
        cores=cores,
        runs=a.runs,
        duration_sec=a.duration,
        driver=driver,
        seed=a.seed,
        records=records,
    )


def _canonical_sort_order(values: Sequence[str], preferred: Sequence[str]) -> List[str]:
    rank = {v: idx for idx, v in enumerate(preferred)}
    seen = []
    for v in values:
        if v not in seen:
            seen.append(v)
    return sorted(seen, key=lambda v: (rank.get(v, len(preferred)), v))


def _record_from_dict(rec: Dict[str, object], fallback_run_id: str) -> CellRecord:
    rec_run_id = str(rec.get("run_id") or fallback_run_id or "")
    return CellRecord(
        store=str(rec["store"]),
        op=str(rec["op"]),
        size=str(rec["size"]),
        size_bytes=int(rec["size_bytes"]),
        cores=int(rec["cores"]),
        concurrency=int(rec["concurrency"]),
        status=str(rec["status"]),
        reason=str(rec.get("reason") or ""),
        ops_per_sec=float(rec["ops_per_sec"]) if rec.get("ops_per_sec") is not None else None,
        mib_per_sec=float(rec["mib_per_sec"]) if rec.get("mib_per_sec") is not None else None,
        p50_ms=float(rec["p50_ms"]) if rec.get("p50_ms") is not None else None,
        p99_ms=float(rec["p99_ms"]) if rec.get("p99_ms") is not None else None,
        cpu_pct=float(rec["cpu_pct"]) if rec.get("cpu_pct") is not None else None,
        ops_per_busy_core=float(rec["ops_per_busy_core"]) if rec.get("ops_per_busy_core") is not None else None,
        shares_cores=bool(rec.get("shares_cores", False)),
        wall_sec=float(rec["wall_sec"]) if rec.get("wall_sec") is not None else None,
        runs_measured=int(rec.get("runs_measured", 0)),
        runs_requested=int(rec.get("runs_requested", 0)),
        run_id=rec_run_id,
    )


def merge_report_jsons(
    inputs: Sequence[object],
    command: str = "",
    run_id: str = "",
) -> Dict[str, object]:
    """Merge two or more multistore JSON payloads/files; measured records win over not_measured."""
    if not inputs:
        raise ValueError("merge_report_jsons requires at least one input")
    payloads: List[Dict[str, object]] = []
    for item in inputs:
        if isinstance(item, dict):
            payloads.append(item)
        else:
            with open(os.fspath(item), encoding="utf-8") as fh:
                payloads.append(json.load(fh))

    merged_map: Dict[Tuple[str, str, str, int, int], CellRecord] = {}
    commands: List[str] = []
    run_ids: List[str] = []
    all_stores: List[str] = []
    all_ops: List[str] = []
    all_sizes: Dict[str, int] = {}
    all_concs: set = set()
    all_cores: set = set()
    machine: Optional[Dict[str, object]] = None
    runs_val = 0
    dur_val = 0.0
    driver_val = ""
    seed_val = 42

    def _add_unique(lst: List[str], val: object) -> None:
        s = str(val or "").strip()
        if s and s not in lst:
            lst.append(s)

    for src in payloads:
        src_run_id = str(src.get("run_id") or "")
        _add_unique(run_ids, src_run_id)
        for rid in src.get("run_ids") or []:
            _add_unique(run_ids, rid)
        _add_unique(commands, src.get("command"))
        for c in src.get("commands") or []:
            _add_unique(commands, c)
        if machine is None and isinstance(src.get("machine"), dict):
            machine = dict(src["machine"])
        cfg = src.get("config") or {}
        if isinstance(cfg, dict):
            for s in cfg.get("stores") or []:
                _add_unique(all_stores, s)
            for o in cfg.get("ops") or []:
                _add_unique(all_ops, o)
            sz_map = cfg.get("size_bytes") or {}
            if isinstance(sz_map, dict):
                for lbl, szb in sz_map.items():
                    all_sizes.setdefault(str(lbl), int(szb))
            for c in cfg.get("concurrencies") or []:
                all_concs.add(int(c))
            for n in cfg.get("cores") or []:
                all_cores.add(int(n))
            if cfg.get("runs"):
                runs_val = max(runs_val, int(cfg["runs"]))
            if not dur_val and cfg.get("duration_sec"):
                dur_val = float(cfg["duration_sec"])
            if not driver_val and cfg.get("driver"):
                driver_val = str(cfg["driver"])
            if "seed" in cfg and cfg["seed"] is not None:
                seed_val = int(cfg["seed"])

        for raw_rec in src.get("records") or []:
            rec = _record_from_dict(raw_rec, src_run_id)
            _add_unique(run_ids, rec.run_id)
            _add_unique(all_stores, rec.store)
            _add_unique(all_ops, rec.op)
            all_sizes.setdefault(rec.size, rec.size_bytes)
            all_concs.add(rec.concurrency)
            all_cores.add(rec.cores)
            key = (rec.store, rec.op, rec.size, rec.cores, rec.concurrency)
            existing = merged_map.get(key)
            if existing is None or rec.measured or not existing.measured:
                merged_map[key] = rec

    ordered_stores = _canonical_sort_order(all_stores, DEFAULT_STORES)
    ordered_ops = _canonical_sort_order(all_ops, SUPPORTED_OPS)
    ordered_sizes = sorted(all_sizes.items(), key=lambda kv: (kv[1], kv[0]))
    ordered_concs = sorted(all_concs)
    ordered_cores = sorted(all_cores)

    store_rank = {s: i for i, s in enumerate(ordered_stores)}
    op_rank = {o: i for i, o in enumerate(ordered_ops)}
    merged_records = sorted(
        merged_map.values(),
        key=lambda r: (
            store_rank.get(r.store, len(ordered_stores)),
            op_rank.get(r.op, len(ordered_ops)),
            r.size_bytes,
            r.cores,
            r.concurrency,
        ),
    )

    eff_cmd = command.strip() or (commands[0] if commands else "")
    eff_run_id = run_id.strip() or (run_ids[0] if len(run_ids) == 1 else ",".join(run_ids))
    report = build_json_report(
        command=eff_cmd,
        run_id=eff_run_id,
        stores=ordered_stores,
        ops=ordered_ops,
        sizes=ordered_sizes,
        concurrencies=ordered_concs,
        cores=ordered_cores,
        runs=runs_val or 2,
        duration_sec=dur_val or 2.0,
        driver=driver_val or "warp",
        seed=seed_val,
        records=merged_records,
    )
    if machine is not None:
        report["machine"] = machine
    report["run_ids"] = run_ids
    report["commands"] = commands
    return report


def merge_reports(
    input_paths: Sequence[str],
    output_md: str = "",
    json_out: str = "",
    command: str = "",
    run_id: str = "",
) -> Dict[str, object]:
    """Load, merge, and optionally write unified JSON + Markdown reports."""
    payload = merge_report_jsons(input_paths, command=command, run_id=run_id)
    md = render_markdown(payload)
    if json_out:
        _write_text_file(json_out, json.dumps(payload, indent=2) + "\n")
    if output_md:
        _write_text_file(output_md, md)
    return payload


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--fetch-extra", action="store_true", help="Download pinned HS5 and VersityGW binaries into .tmp/ and exit")
    ap.add_argument("--stores", default=",".join(DEFAULT_STORES), help="Comma-separated store names")
    ap.add_argument("--ops", default=",".join(DEFAULT_OPS), help="Comma-separated ops (PUT,GET,MIXED,RANGE_GET)")
    ap.add_argument("--sizes", default=",".join(DEFAULT_SIZES), help="Comma-separated sizes (4KiB..1GiB)")
    ap.add_argument("--concurrencies", default=",".join(str(c) for c in DEFAULT_CONCURRENCIES))
    ap.add_argument("--cores", default=",".join(str(c) for c in DEFAULT_CORES))
    ap.add_argument("--runs", type=int, default=2, help="Alternating rounds per store/core (default: 2)")
    ap.add_argument("--duration", type=float, default=2.0, help="Base seconds per phase (default: 2.0)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--driver", choices=("auto", "warp", "python"), default="auto")
    ap.add_argument("--warp-bin", default="")
    ap.add_argument("--awanfs-bin", default="")
    ap.add_argument("--minio-bin", default="")
    ap.add_argument("--mc-bin", default="")
    ap.add_argument("--rustfs-bin", default="")
    ap.add_argument("--garage-bin", default="")
    ap.add_argument("--seaweedfs-bin", default="")
    ap.add_argument("--hs5-bin", default="")
    ap.add_argument("--versitygw-bin", default="")
    ap.add_argument("--data-dir", default="", help="Temp root for server data dirs and logs (default: RUNNER_TEMP)")
    ap.add_argument("--max-inflight-mib", type=int, default=0, help="Override estimated in-flight RAM cap in MiB (0 = auto)")
    ap.add_argument("--run-id", default="", help="CI run ID to record in Markdown and JSON")
    ap.add_argument("--merge-inputs", nargs="+", default=None, help="Merge two or more multistore JSON report files into unified JSON/Markdown")
    ap.add_argument("--output", default="", help="Markdown report path")
    ap.add_argument("--json-out", default="", help="Structured JSON output path")
    return ap


def _write_text_file(path: str, text: str) -> None:
    abs_path = os.path.abspath(path)
    parent = os.path.dirname(abs_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(abs_path, "w", encoding="utf-8") as fh:
        fh.write(text)


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = build_parser()
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    a = ap.parse_args(raw_argv)

    if a.fetch_extra:
        failed = False
        try:
            p = ensure_hs5_binary()
            print(f"HS5: {p or 'unsupported platform'}")
        except Exception as e:  # noqa: BLE001
            print(f"HS5 fetch failed: {e}", file=sys.stderr)
            failed = True
        try:
            p = ensure_versitygw_binary()
            print(f"VersityGW: {p or 'unsupported platform'}")
        except Exception as e:  # noqa: BLE001
            print(f"VersityGW fetch failed: {e}", file=sys.stderr)
            failed = True
        return 1 if failed else 0

    cmd_str = "python3 benchmarks/multistore_bench.py" + (" " + " ".join(raw_argv) if raw_argv else "")
    if a.merge_inputs:
        eff_run_id = a.run_id or os.environ.get("GITHUB_RUN_ID", "")
        payload = merge_reports(
            a.merge_inputs,
            output_md=a.output,
            json_out=a.json_out,
            command=cmd_str,
            run_id=eff_run_id,
        )
        if not a.output:
            print(render_markdown(payload))
        return 0

    payload = run_benchmark(a, cmd_str)
    md = render_markdown(payload)

    if a.json_out:
        _write_text_file(a.json_out, json.dumps(payload, indent=2) + "\n")
    if a.output:
        _write_text_file(a.output, md)
    else:
        print(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())

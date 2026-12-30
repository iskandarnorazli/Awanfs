#!/usr/bin/env python3
"""Real-kernel Linux crash and power-loss durability harness for AwanFS (#768).

Drives concurrent S3 workloads (tiny, 64 KiB, and 1 MiB PUTs, overwrites,
DELETEs, and bucket-config manifest rotations) against a live `awanfs` process
while injecting repeated SIGKILL crashes and optional Linux device-mapper
(`dm-flakey` / `dm-dust`) power-cut faults across loopback `ext4`, `xfs`, or
`btrfs` filesystems.

After every crash + restart, the harness verifies:
  1. Zero silent data corruption (exact payload SHA-256 and length match for
     every surviving object).
  2. Zero loss of client-acknowledged writes under `--durability strict`.
  3. Zero resurrected client-acknowledged deletes.
  4. Full index convergence between `ListObjectsV2` and `GET` object state.

Negative control (`--negative-control`):
  - Under `dm-flakey`: runs `awanfs --durability fast` (no `fdatasync`) across
    `drop_writes` power cuts and asserts that the harness detects lost or torn
    acknowledged writes.
  - Under `sigkill` (no `dm-flakey` kernel module): simulates an un-fsynced
    power cut by rolling back the data directory to a pre-batch snapshot before
    restart and asserts that the harness detects the lost acknowledged writes.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, field
import hashlib
import http.client
import json
import os
import platform
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Protocol, Sequence, Tuple
from urllib.parse import quote, urlparse
import xml.etree.ElementTree as ET


DEFAULT_SIZES = (0, 17, 512, 65536, 1048576)


@dataclass(frozen=True)
class ObjectState:
    sha256: str
    size: int


@dataclass(frozen=True)
class Violation:
    kind: str
    key: str
    detail: str


@dataclass(frozen=True)
class Capabilities:
    is_linux: bool
    has_sudo: bool
    has_losetup: bool
    has_dmsetup: bool
    has_dm_flakey: bool
    has_dm_dust: bool
    available_mkfs: List[str] = field(default_factory=list)


class ServerController(Protocol):
    def start(self) -> str: ...
    def kill(self) -> None: ...
    def restart(self) -> str: ...


def generate_payload(seed: int, key: str, gen: int, size: int) -> Tuple[bytes, str]:
    """Generate a deterministic payload and its hex SHA-256 digest."""
    if size == 0:
        return b"", hashlib.sha256(b"").hexdigest()
    header = f"awanfs-crash:{seed}:{key}:{gen}:{size}:".encode("ascii")
    h = hashlib.sha256(header).digest()
    # Expand deterministically in 4 KiB chunks so 1 MiB payloads generate quickly.
    block = bytearray()
    counter = 0
    while len(block) < min(size, 4096):
        block.extend(hashlib.sha256(h + counter.to_bytes(4, "little")).digest())
        counter += 1
    tile = bytes(block[:4096])
    reps, rem = divmod(size, len(tile))
    data = (tile * reps) + tile[:rem]
    if len(data) >= len(header):
        data = header + data[len(header) :]
    return data, hashlib.sha256(data).hexdigest()


def parse_list_objects_v2(xml_bytes: bytes) -> Tuple[List[Tuple[str, int]], bool, Optional[str]]:
    """Parse an S3 ListObjectsV2 XML response into ([(key, size)], is_truncated, next_token)."""
    root = ET.fromstring(xml_bytes)

    def strip_ns(tag: str) -> str:
        return tag.split("}", 1)[1] if "}" in tag else tag

    items: List[Tuple[str, int]] = []
    is_truncated = False
    next_token: Optional[str] = None

    for child in root:
        name = strip_ns(child.tag)
        if name == "IsTruncated":
            is_truncated = (child.text or "").strip().lower() == "true"
        elif name == "NextContinuationToken":
            next_token = (child.text or "").strip() or None
        elif name == "Contents":
            k: Optional[str] = None
            sz: Optional[int] = None
            for sub in child:
                sname = strip_ns(sub.tag)
                if sname == "Key":
                    k = sub.text or ""
                elif sname == "Size":
                    sz = int((sub.text or "0").strip())
            if k is not None and sz is not None:
                items.append((k, sz))

    return items, is_truncated, next_token


def build_dm_flakey_normal_table(sectors: int, backing_dev: str) -> str:
    return f"0 {sectors} flakey {backing_dev} 0 180 0"


def build_dm_flakey_drop_writes_table(sectors: int, backing_dev: str) -> str:
    return f"0 {sectors} flakey {backing_dev} 0 0 180 1 drop_writes"


def build_dm_dust_table(sectors: int, backing_dev: str, block_size: int = 4096) -> str:
    return f"0 {sectors} dust {backing_dev} 0 {block_size}"


def _cmd_ok(cmd: Sequence[str]) -> bool:
    try:
        res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5)
        return res.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def detect_capabilities() -> Capabilities:
    is_linux = platform.system().lower() == "linux"
    if not is_linux:
        return Capabilities(
            is_linux=False,
            has_sudo=False,
            has_losetup=False,
            has_dmsetup=False,
            has_dm_flakey=False,
            has_dm_dust=False,
            available_mkfs=[],
        )

    is_root = hasattr(os, "geteuid") and os.geteuid() == 0
    has_sudo = is_root or (shutil.which("sudo") is not None and _cmd_ok(["sudo", "-n", "true"]))
    has_losetup = shutil.which("losetup") is not None
    has_dmsetup = shutil.which("dmsetup") is not None

    has_dm_flakey = False
    has_dm_dust = False
    if has_sudo and has_dmsetup:
        prefix = [] if is_root else ["sudo", "-n"]
        # Check whether the kernel already has the target or can load the module.
        targets_out = ""
        try:
            proc = subprocess.run(
                prefix + ["dmsetup", "targets"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if proc.returncode == 0:
                targets_out = proc.stdout
        except (OSError, subprocess.SubprocessError):
            pass

        has_dm_flakey = ("flakey" in targets_out) or _cmd_ok(prefix + ["modprobe", "dm-flakey"])
        has_dm_dust = ("dust" in targets_out) or _cmd_ok(prefix + ["modprobe", "dm-dust"])

    mkfs_list: List[str] = []
    for fs_name in ("ext4", "xfs", "btrfs"):
        if shutil.which(f"mkfs.{fs_name}") is not None:
            mkfs_list.append(fs_name)

    return Capabilities(
        is_linux=True,
        has_sudo=has_sudo,
        has_losetup=has_losetup,
        has_dmsetup=has_dmsetup,
        has_dm_flakey=has_dm_flakey,
        has_dm_dust=has_dm_dust,
        available_mkfs=mkfs_list,
    )


def select_fault_mode(requested: str, caps: Capabilities) -> str:
    if requested == "auto":
        if caps.is_linux and caps.has_sudo and caps.has_losetup and caps.has_dmsetup and caps.has_dm_flakey:
            return "dm-flakey"
        return "sigkill"
    if requested == "dm-flakey" and not (caps.is_linux and caps.has_sudo and caps.has_dm_flakey):
        raise RuntimeError("dm-flakey requested but Linux + sudo + dm-flakey kernel module are not available")
    if requested == "dm-dust" and not (caps.is_linux and caps.has_sudo and caps.has_dm_dust):
        raise RuntimeError("dm-dust requested but Linux + sudo + dm-dust kernel module are not available")
    return requested


class KeyOracle:
    """Thread-safe linearizable crash-consistency oracle.

    Each key is owned by a single worker at a time, so at most one operation is
    in flight per key. On crash recovery:
      - Keys with no in-flight op must match `committed[key]`.
      - Keys with an in-flight op `pending` may legitimately converge to either
        `committed[key]` or `pending`, but never to a third/corrupted state.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.committed: Dict[str, Optional[ObjectState]] = {}
        self.in_flight: Dict[str, List[Optional[ObjectState]]] = {}
        self.acked_puts = 0
        self.acked_deletes = 0
        self.failed_ops = 0

    def begin_op(self, key: str, target_state: Optional[ObjectState]) -> None:
        with self._lock:
            pending_list = self.in_flight.setdefault(key, [])
            if target_state not in pending_list:
                pending_list.append(target_state)

    def ack_op(self, key: str, target_state: Optional[ObjectState]) -> None:
        with self._lock:
            self.committed[key] = target_state
            self.in_flight.pop(key, None)
            if target_state is None:
                self.acked_deletes += 1
            else:
                self.acked_puts += 1

    def fail_op(self, key: str) -> None:
        # Leave key in `in_flight` because the server may have committed it
        # right before dying even though the client saw a socket error.
        with self._lock:
            self.failed_ops += 1

    def all_tracked_keys(self) -> List[str]:
        with self._lock:
            return sorted(set(self.committed.keys()) | set(self.in_flight.keys()))

    def reconcile(
        self,
        observed_get: Dict[str, Optional[ObjectState]],
        observed_list: Dict[str, int],
    ) -> List[Violation]:
        violations: List[Violation] = []
        with self._lock:
            all_keys = sorted(
                set(self.committed.keys())
                | set(self.in_flight.keys())
                | set(observed_get.keys())
                | set(observed_list.keys())
            )

            for key in all_keys:
                actual = observed_get.get(key)
                has_inflight = key in self.in_flight
                prev = self.committed.get(key)
                pending_states = self.in_flight.get(key, []) if has_inflight else []

                if not has_inflight:
                    if prev is None and actual is not None:
                        violations.append(
                            Violation(
                                kind="resurrected_delete",
                                key=key,
                                detail=f"expected absent/deleted, observed size={actual.size} sha256={actual.sha256[:12]}",
                            )
                        )
                    elif prev is not None and actual is None:
                        violations.append(
                            Violation(
                                kind="lost_acknowledged_write",
                                key=key,
                                detail=f"expected size={prev.size} sha256={prev.sha256[:12]}, observed 404/missing",
                            )
                        )
                    elif prev is not None and actual is not None and actual != prev:
                        violations.append(
                            Violation(
                                kind="silent_data_corruption",
                                key=key,
                                detail=(
                                    f"expected size={prev.size} sha256={prev.sha256[:12]}, "
                                    f"observed size={actual.size} sha256={actual.sha256[:12]}"
                                ),
                            )
                        )
                else:
                    valid_outcomes = [prev] + pending_states
                    if actual in valid_outcomes:
                        self.committed[key] = actual
                    elif prev is not None and actual is None and None not in pending_states:
                        violations.append(
                            Violation(
                                kind="lost_acknowledged_write",
                                key=key,
                                detail=(
                                    f"in-flight key lost acknowledged write (no pending delete): "
                                    f"prev={prev}, pending={pending_states}, observed=404/missing"
                                ),
                            )
                        )
                    else:
                        violations.append(
                            Violation(
                                kind="silent_data_corruption",
                                key=key,
                                detail=(
                                    f"in-flight key converged to unexpected state: "
                                    f"prev={prev}, pending={pending_states}, observed={actual}"
                                ),
                            )
                        )

                # Index convergence checks between ListObjectsV2 and GET.
                listed_size = observed_list.get(key)
                if listed_size is not None and actual is None:
                    violations.append(
                        Violation(
                            kind="orphan_index_entry",
                            key=key,
                            detail=f"present in ListObjectsV2 (size={listed_size}) but missing on GET",
                        )
                    )
                elif listed_size is None and actual is not None:
                    violations.append(
                        Violation(
                            kind="missing_index_entry",
                            key=key,
                            detail=f"present on GET (size={actual.size}) but absent from ListObjectsV2",
                        )
                    )
                elif listed_size is not None and actual is not None and listed_size != actual.size:
                    violations.append(
                        Violation(
                            kind="index_size_mismatch",
                            key=key,
                            detail=f"ListObjectsV2 size={listed_size} != GET size={actual.size}",
                        )
                    )

            self.in_flight.clear()
        return violations


class S3HttpClient:
    """Minimal stdlib HTTP/1.1 S3 client (anonymous mode)."""

    def __init__(self, endpoint: str, timeout: float = 5.0):
        parsed = urlparse(endpoint)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or 80
        self.timeout = timeout

    def _request(
        self,
        method: str,
        path: str,
        body: bytes = b"",
        headers: Optional[Dict[str, str]] = None,
    ) -> Tuple[int, bytes]:
        conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        try:
            req_headers = {"Host": f"{self.host}:{self.port}", "Connection": "close"}
            if headers:
                req_headers.update(headers)
            conn.request(method, path, body=body, headers=req_headers)
            resp = conn.getresponse()
            data = resp.read()
            return resp.status, data
        finally:
            conn.close()

    def create_bucket(self, bucket: str) -> None:
        status, body = self._request("PUT", f"/{quote(bucket)}")
        if status not in (200, 204, 409):
            raise RuntimeError(f"create_bucket({bucket}) failed: HTTP {status}: {body[:200]!r}")

    def put_bucket_tagging(self, bucket: str, generation: int) -> bool:
        xml_body = (
            f'<Tagging><TagSet><Tag><Key>crash-gen</Key><Value>{generation}</Value></Tag></TagSet></Tagging>'
        ).encode("utf-8")
        status, _ = self._request(
            "PUT",
            f"/{quote(bucket)}?tagging",
            body=xml_body,
            headers={"Content-Type": "application/xml"},
        )
        return status in (200, 204)

    def put_object(self, bucket: str, key: str, data: bytes) -> bool:
        status, _ = self._request(
            "PUT",
            f"/{quote(bucket)}/{quote(key, safe='/')}",
            body=data,
            headers={"Content-Type": "application/octet-stream"},
        )
        return status in (200, 204)

    def get_object(self, bucket: str, key: str) -> Optional[ObjectState]:
        status, body = self._request("GET", f"/{quote(bucket)}/{quote(key, safe='/')}")
        if status == 404:
            return None
        if status != 200:
            raise RuntimeError(f"GET /{bucket}/{key} returned HTTP {status}: {body[:200]!r}")
        return ObjectState(sha256=hashlib.sha256(body).hexdigest(), size=len(body))

    def delete_object(self, bucket: str, key: str) -> bool:
        status, _ = self._request("DELETE", f"/{quote(bucket)}/{quote(key, safe='/')}")
        return status in (200, 204)

    def list_objects_v2(self, bucket: str) -> Dict[str, int]:
        result: Dict[str, int] = {}
        token: Optional[str] = None
        while True:
            path = f"/{quote(bucket)}?list-type=2"
            if token is not None:
                path += f"&continuation-token={quote(token, safe='')}"
            status, body = self._request("GET", path)
            if status != 200:
                raise RuntimeError(f"ListObjectsV2({bucket}) returned HTTP {status}: {body[:200]!r}")
            items, truncated, next_token = parse_list_objects_v2(body)
            for k, sz in items:
                result[k] = sz
            if not truncated or not next_token:
                break
            token = next_token
        return result


class LoopbackFsDevice:
    """Manages a Linux loopback filesystem with optional dm-flakey / dm-dust layer."""

    def __init__(
        self,
        fs_type: str,
        fault_mode: str,
        size_mb: int,
        work_dir: Path,
    ):
        self.fs_type = fs_type
        self.fault_mode = fault_mode
        self.size_mb = size_mb
        self.work_dir = work_dir
        self.is_root = hasattr(os, "geteuid") and os.geteuid() == 0
        self.img_path = work_dir / f"disk-{fs_type}.img"
        self.mount_dir = work_dir / f"mnt-{fs_type}"
        self.loop_dev: Optional[str] = None
        self.dm_name: Optional[str] = None
        self.sectors: int = (size_mb * 1024 * 1024) // 512
        self.mounted = False

    def _sudo(self, cmd: Sequence[str], check: bool = True) -> subprocess.CompletedProcess:
        full = list(cmd) if self.is_root else ["sudo", "-n"] + list(cmd)
        return subprocess.run(full, capture_output=True, text=True, check=check)

    @property
    def block_dev(self) -> str:
        if self.dm_name:
            return f"/dev/mapper/{self.dm_name}"
        assert self.loop_dev is not None
        return self.loop_dev

    def setup(self) -> Path:
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.mount_dir.mkdir(parents=True, exist_ok=True)
        with open(self.img_path, "wb") as f:
            f.truncate(self.size_mb * 1024 * 1024)

        res = self._sudo(["losetup", "--find", "--show", str(self.img_path)])
        self.loop_dev = res.stdout.strip()

        if self.fault_mode == "dm-flakey":
            self._sudo(["modprobe", "dm-flakey"], check=False)
            self.dm_name = f"awanfs-flakey-{os.getpid()}-{int(time.time())}"
            table = build_dm_flakey_normal_table(self.sectors, self.loop_dev)
            self._sudo(["dmsetup", "create", self.dm_name, "--table", table])
        elif self.fault_mode == "dm-dust":
            self._sudo(["modprobe", "dm-dust"], check=False)
            self.dm_name = f"awanfs-dust-{os.getpid()}-{int(time.time())}"
            table = build_dm_dust_table(self.sectors, self.loop_dev)
            self._sudo(["dmsetup", "create", self.dm_name, "--table", table])

        mkfs_cmd = [f"mkfs.{self.fs_type}"]
        if self.fs_type == "ext4":
            mkfs_cmd.extend(["-F", "-q", self.block_dev])
        elif self.fs_type in ("xfs", "btrfs"):
            mkfs_cmd.extend(["-f", self.block_dev])
        else:
            raise ValueError(f"Unsupported filesystem: {self.fs_type}")
        self._sudo(mkfs_cmd)

        self._sudo(["mount", self.block_dev, str(self.mount_dir)])
        self.mounted = True
        self._sudo(["chmod", "0777", str(self.mount_dir)])
        data_dir = self.mount_dir / "data"
        data_dir.mkdir(parents=True, exist_ok=True)
        return data_dir

    def begin_power_cut(self) -> None:
        """Drop all subsequent writes at the block layer before SIGKILL."""
        if self.fault_mode == "dm-flakey" and self.dm_name and self.loop_dev:
            drop_table = build_dm_flakey_drop_writes_table(self.sectors, self.loop_dev)
            self._sudo(["dmsetup", "suspend", "--nolockfs", self.dm_name])
            self._sudo(["dmsetup", "load", self.dm_name, "--table", drop_table])
            self._sudo(["dmsetup", "resume", self.dm_name])
        elif self.fault_mode == "dm-dust" and self.dm_name:
            for blk in (16, 32, 64):
                self._sudo(["dmsetup", "message", self.dm_name, "0", "addbadblock", str(blk)], check=False)
            self._sudo(["dmsetup", "message", self.dm_name, "0", "enable"], check=False)

    def remount_after_crash(self) -> None:
        """Unmount (evicting kernel page cache), restore block device, and remount."""
        if self.mounted:
            res = self._sudo(["umount", str(self.mount_dir)], check=False)
            if res.returncode != 0:
                self._sudo(["umount", "-l", str(self.mount_dir)], check=False)
            self.mounted = False

        if self.fault_mode == "dm-flakey" and self.dm_name and self.loop_dev:
            normal_table = build_dm_flakey_normal_table(self.sectors, self.loop_dev)
            self._sudo(["dmsetup", "suspend", "--nolockfs", self.dm_name])
            self._sudo(["dmsetup", "load", self.dm_name, "--table", normal_table])
            self._sudo(["dmsetup", "resume", self.dm_name])
        elif self.fault_mode == "dm-dust" and self.dm_name:
            self._sudo(["dmsetup", "message", self.dm_name, "0", "disable"], check=False)
            self._sudo(["dmsetup", "message", self.dm_name, "0", "clearbadblocks"], check=False)

        self._sudo(["mount", self.block_dev, str(self.mount_dir)])
        self.mounted = True
        self._sudo(["chmod", "0777", str(self.mount_dir)])

    def teardown(self) -> None:
        if self.mounted:
            res = self._sudo(["umount", str(self.mount_dir)], check=False)
            if res.returncode != 0:
                self._sudo(["umount", "-l", str(self.mount_dir)], check=False)
            self.mounted = False
        if self.dm_name:
            self._sudo(["dmsetup", "remove", "--force", self.dm_name], check=False)
            self.dm_name = None
        if self.loop_dev:
            self._sudo(["losetup", "-d", self.loop_dev], check=False)
            self.loop_dev = None
        if self.img_path.exists():
            try:
                self.img_path.unlink()
            except OSError:
                pass


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class AwanfsServerController:
    """Manages a live `awanfs` binary process across SIGKILL and optional dm-flakey faults."""

    def __init__(
        self,
        binary: Path,
        data_dir: Path,
        log_dir: Path,
        durability: str = "strict",
        loop_device: Optional[LoopbackFsDevice] = None,
        verify_payloads_at_boot: bool = False,
        on_before_restart=None,
    ):
        self.binary = binary
        self.data_dir = data_dir
        self.log_dir = log_dir
        self.durability = durability
        self.loop_device = loop_device
        self.verify_payloads_at_boot = verify_payloads_at_boot
        self.on_before_restart = on_before_restart
        self.proc: Optional[subprocess.Popen] = None
        self.log_file = None
        self.start_count = 0
        self.port = 0

    def start(self) -> str:
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.start_count += 1
        self.port = _pick_free_port()
        log_path = self.log_dir / f"awanfs-run-{self.start_count}.log"
        # Never pipe stderr/stdout on awanfs (#135): write directly to a log file.
        self.log_file = open(log_path, "wb")
        cmd = [
            str(self.binary),
            "--listen",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--data-dir",
            str(self.data_dir),
            "--durability",
            self.durability,
            "--allow-anonymous",
            "--auto-compaction",
            "on",
            "--reclaim-within",
            "1s",
        ]
        if self.verify_payloads_at_boot:
            cmd.append("--verify-payloads-at-boot")

        self.proc = subprocess.Popen(
            cmd,
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
        )
        endpoint = f"http://127.0.0.1:{self.port}"
        self._wait_ready(endpoint, log_path)
        return endpoint

    def _wait_ready(self, endpoint: str, log_path: Path, timeout: float = 20.0) -> None:
        deadline = time.monotonic() + timeout
        parsed = urlparse(endpoint)
        while time.monotonic() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                self._close_log()
                tail = log_path.read_text(encoding="utf-8", errors="replace")[-2000:]
                raise RuntimeError(f"awanfs exited early with code {self.proc.returncode}:\n{tail}")
            try:
                conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=1.0)
                conn.request("GET", "/_awanfs/health/ready")
                resp = conn.getresponse()
                resp.read()
                conn.close()
                if resp.status == 200:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        self.kill()
        tail = log_path.read_text(encoding="utf-8", errors="replace")[-2000:]
        raise RuntimeError(f"awanfs did not become ready within {timeout}s:\n{tail}")

    def _close_log(self) -> None:
        if self.log_file is not None:
            try:
                self.log_file.close()
            except OSError:
                pass
            self.log_file = None

    def kill(self, inject_power_cut: bool = True) -> None:
        # Exact xfstests dm-flakey power-cut ordering:
        # 1. SIGKILL awanfs FIRST so it cannot acknowledge any request while
        #    dm-flakey is dropping writes (drop_writes returns 0 to fdatasync).
        # 2. Switch dm-flakey to drop_writes so any un-fsynced dirty pages
        #    remaining in the Linux kernel page cache are discarded on umount.
        had_proc = self.proc is not None
        if self.proc is not None:
            if self.proc.poll() is None:
                if hasattr(signal, "SIGKILL"):
                    try:
                        os.kill(self.proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                else:
                    self.proc.kill()
                try:
                    self.proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=5)
            self.proc = None
        self._close_log()
        if inject_power_cut and had_proc and self.loop_device is not None:
            self.loop_device.begin_power_cut()

    def restart(self) -> str:
        if self.loop_device is not None:
            self.loop_device.remount_after_crash()
        if self.on_before_restart is not None:
            self.on_before_restart(self.data_dir, self.start_count)
        return self.start()


def _verify_recovery(endpoint: str, bucket: str, oracle: KeyOracle) -> Tuple[List[Violation], int]:
    client = S3HttpClient(endpoint, timeout=10.0)
    observed_list = client.list_objects_v2(bucket)
    keys_to_check = sorted(set(oracle.all_tracked_keys()) | set(observed_list.keys()))
    observed_get: Dict[str, Optional[ObjectState]] = {}
    for key in keys_to_check:
        observed_get[key] = client.get_object(bucket, key)
    violations = oracle.reconcile(observed_get=observed_get, observed_list=observed_list)
    return violations, len(keys_to_check)


def run_crash_loop(
    controller: ServerController,
    bucket: str = "crash-durability-bkt",
    cycles: int = 3,
    workers: int = 4,
    cycle_seconds: float = 1.5,
    seed: int = 768,
    size_choices: Sequence[int] = DEFAULT_SIZES,
    rotate_manifest: bool = True,
    on_after_bucket_created=None,
    on_before_kill=None,
) -> Dict[str, Any]:
    """Execute concurrent S3 workloads across repeated crash/restart cycles."""
    oracle = KeyOracle()
    cycle_reports: List[Dict[str, Any]] = []
    endpoint = controller.start()
    setup_client = S3HttpClient(endpoint, timeout=10.0)
    setup_client.create_bucket(bucket)
    if on_after_bucket_created is not None:
        on_after_bucket_created()

    tag_gen = 0

    for cycle_idx in range(1, cycles + 1):
        stop_event = threading.Event()
        worker_threads: List[threading.Thread] = []

        def worker_fn(worker_id: int, c_idx: int) -> None:
            rng = random.Random(seed * 10007 + c_idx * 131 + worker_id)
            client = S3HttpClient(endpoint, timeout=3.0)
            key_pool = [f"w{worker_id}/obj-{i}" for i in range(6)]
            gen = c_idx * 10000
            while not stop_event.is_set():
                gen += 1
                key = rng.choice(key_pool)
                # 75% PUT (new or overwrite), 25% DELETE
                do_delete = rng.random() < 0.25
                if do_delete:
                    oracle.begin_op(key, None)
                    try:
                        ok = client.delete_object(bucket, key)
                        if ok:
                            oracle.ack_op(key, None)
                        else:
                            oracle.fail_op(key)
                    except (OSError, http.client.HTTPException):
                        oracle.fail_op(key)
                        break
                else:
                    size = rng.choice(size_choices)
                    payload, sha = generate_payload(seed, key, gen, size)
                    state = ObjectState(sha256=sha, size=size)
                    oracle.begin_op(key, state)
                    try:
                        ok = client.put_object(bucket, key, payload)
                        if ok:
                            oracle.ack_op(key, state)
                        else:
                            oracle.fail_op(key)
                    except (OSError, http.client.HTTPException):
                        oracle.fail_op(key)
                        break

                if rotate_manifest and worker_id == 0 and (gen % 5 == 0):
                    try:
                        client.put_bucket_tagging(bucket, gen)
                    except (OSError, http.client.HTTPException):
                        break

        for w in range(workers):
            t = threading.Thread(target=worker_fn, args=(w, cycle_idx), daemon=True)
            t.start()
            worker_threads.append(t)

        # Let concurrent traffic run until at least cycle_seconds have elapsed
        # and at least one acknowledged write has occurred (up to 2x cycle_seconds).
        t0 = time.monotonic()
        while time.monotonic() - t0 < cycle_seconds:
            time.sleep(0.05)
        extra_deadline = time.monotonic() + max(1.0, cycle_seconds)
        while oracle.acked_puts == 0 and time.monotonic() < extra_deadline:
            time.sleep(0.05)

        if on_before_kill is not None:
            on_before_kill(cycle_idx, oracle)

        # Inject crash while workers are still actively writing!
        controller.kill()
        stop_event.set()
        for t in worker_threads:
            t.join(timeout=5.0)

        tag_gen += 1
        try:
            endpoint = controller.restart()
        except RuntimeError as exc:
            violation = Violation(
                kind="unrecoverable_after_crash",
                key="<server>",
                detail=str(exc),
            )
            cycle_reports.append(
                {
                    "cycle": cycle_idx,
                    "checked_keys": 0,
                    "acked_puts_cumulative": oracle.acked_puts,
                    "acked_deletes_cumulative": oracle.acked_deletes,
                    "failed_ops_cumulative": oracle.failed_ops,
                    "violations": [asdict(violation)],
                }
            )
            break

        violations, checked_keys = _verify_recovery(endpoint, bucket, oracle)
        cycle_reports.append(
            {
                "cycle": cycle_idx,
                "checked_keys": checked_keys,
                "acked_puts_cumulative": oracle.acked_puts,
                "acked_deletes_cumulative": oracle.acked_deletes,
                "failed_ops_cumulative": oracle.failed_ops,
                "violations": [asdict(v) for v in violations],
            }
        )

    total_violations = sum(len(c["violations"]) for c in cycle_reports)
    return {
        "seed": seed,
        "bucket": bucket,
        "cycles_requested": cycles,
        "workers": workers,
        "total_acked_puts": oracle.acked_puts,
        "total_acked_deletes": oracle.acked_deletes,
        "total_failed_ops": oracle.failed_ops,
        "total_violations": total_violations,
        "passed": total_violations == 0,
        "cycles": cycle_reports,
    }


def _copy_dir_contents(src: Path, dst: Path) -> None:
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="AwanFS real-kernel crash durability harness (#768)")
    parser.add_argument("--awanfs-bin", type=Path, help="Path to awanfs binary")
    parser.add_argument(
        "--fs",
        choices=("dir", "ext4", "xfs", "btrfs"),
        default="dir",
        help="Filesystem backing the data directory (default: dir)",
    )
    parser.add_argument(
        "--fault-mode",
        choices=("auto", "sigkill", "dm-flakey", "dm-dust"),
        default="auto",
        help="Fault injection mode (default: auto -> dm-flakey if available, else sigkill)",
    )
    parser.add_argument(
        "--durability",
        choices=("strict", "group", "fast"),
        default="strict",
        help="AwanFS durability mode (default: strict)",
    )
    parser.add_argument("--cycles", type=int, default=3, help="Number of crash/restart cycles")
    parser.add_argument("--workers", type=int, default=4, help="Number of concurrent S3 worker threads")
    parser.add_argument("--cycle-seconds", type=float, default=1.5, help="Workload duration before each crash")
    parser.add_argument("--seed", type=int, default=768, help="Deterministic PRNG seed")
    parser.add_argument("--image-mb", type=int, default=512, help="Loopback filesystem image size in MiB")
    parser.add_argument("--log-dir", type=Path, default=None, help="Directory for server logs")
    parser.add_argument("--report-json", type=Path, default=None, help="Write JSON summary report to this path")
    parser.add_argument(
        "--verify-payloads-at-boot",
        action="store_true",
        help="Pass --verify-payloads-at-boot to awanfs",
    )
    parser.add_argument(
        "--negative-control",
        action="store_true",
        help="Run negative control expecting the harness to detect lost/corrupted acknowledged writes",
    )
    parser.add_argument(
        "--check-capabilities",
        action="store_true",
        help="Print detected OS/kernel/filesystem capabilities as JSON and exit 0",
    )
    args = parser.parse_args(argv)

    caps = detect_capabilities()
    if args.check_capabilities:
        print(json.dumps(asdict(caps), indent=2))
        return 0

    if args.awanfs_bin is None or not args.awanfs_bin.exists():
        print(f"error: --awanfs-bin is required and must exist (got {args.awanfs_bin})", file=sys.stderr)
        return 2

    effective_fault_mode = select_fault_mode(args.fault_mode, caps)
    if args.fs == "dir" and effective_fault_mode in ("dm-flakey", "dm-dust"):
        # dm-flakey / dm-dust require a loopback block device; downgrade to sigkill if --fs dir.
        if args.fault_mode == "auto":
            effective_fault_mode = "sigkill"
        else:
            print("error: dm-flakey/dm-dust requires --fs ext4|xfs|btrfs", file=sys.stderr)
            return 2

    effective_durability = args.durability
    neg_mechanism: Optional[str] = None
    snapshot_dir: Optional[Path] = None

    if args.negative_control:
        if effective_fault_mode == "dm-flakey":
            effective_durability = "fast"
            neg_mechanism = "dm_flakey_durability_fast"
        else:
            neg_mechanism = "simulated_power_cut_snapshot_rollback"

    work_dir = Path(tempfile.mkdtemp(prefix="awanfs-crash-"))
    log_dir = args.log_dir if args.log_dir is not None else (work_dir / "logs")
    loop_device: Optional[LoopbackFsDevice] = None
    controller: Optional[AwanfsServerController] = None

    try:
        if args.fs != "dir":
            if not (caps.is_linux and caps.has_sudo and caps.has_losetup):
                raise RuntimeError(f"--fs {args.fs} requires Linux + passwordless sudo + losetup")
            if args.fs not in caps.available_mkfs:
                raise RuntimeError(f"mkfs.{args.fs} is not installed (available: {caps.available_mkfs})")
            loop_device = LoopbackFsDevice(
                fs_type=args.fs,
                fault_mode=effective_fault_mode,
                size_mb=args.image_mb,
                work_dir=work_dir,
            )
            data_dir = loop_device.setup()
        else:
            data_dir = work_dir / "data"
            data_dir.mkdir(parents=True, exist_ok=True)

        on_before_restart = None
        on_after_bucket_created = None

        if neg_mechanism == "dm_flakey_durability_fast":
            def _sync_after_bucket() -> None:
                if hasattr(os, "sync"):
                    os.sync()

            on_after_bucket_created = _sync_after_bucket

        if neg_mechanism == "simulated_power_cut_snapshot_rollback":
            snapshot_dir = work_dir / "pre-batch-snapshot"
            snap_rolled_back = {"done": False}

            def _snapshot_after_bucket() -> None:
                _copy_dir_contents(data_dir, snapshot_dir)

            # Roll back to the post-bucket snapshot before restart to simulate
            # loss of un-fsynced dirty page-cache writes on sudden power cut.
            def _rollback_snapshot(target_data_dir: Path, _restart_num: int) -> None:
                if snapshot_dir is not None and snapshot_dir.exists() and not snap_rolled_back["done"]:
                    snap_rolled_back["done"] = True
                    for entry in list(target_data_dir.iterdir()):
                        if entry.is_dir():
                            shutil.rmtree(entry)
                        else:
                            entry.unlink()
                    for entry in snapshot_dir.iterdir():
                        dst = target_data_dir / entry.name
                        if entry.is_dir():
                            shutil.copytree(entry, dst)
                        else:
                            shutil.copy2(entry, dst)

            on_after_bucket_created = _snapshot_after_bucket
            on_before_restart = _rollback_snapshot

        controller = AwanfsServerController(
            binary=args.awanfs_bin,
            data_dir=data_dir,
            log_dir=log_dir,
            durability=effective_durability,
            loop_device=loop_device,
            verify_payloads_at_boot=args.verify_payloads_at_boot,
            on_before_restart=on_before_restart,
        )

        report = run_crash_loop(
            controller=controller,
            cycles=args.cycles,
            workers=args.workers,
            cycle_seconds=args.cycle_seconds,
            seed=args.seed,
            on_after_bucket_created=on_after_bucket_created,
        )
        report["fs"] = args.fs
        report["fault_mode"] = effective_fault_mode
        report["durability"] = effective_durability
        report["negative_control"] = args.negative_control
        report["negative_control_mechanism"] = neg_mechanism
        report["capabilities"] = asdict(caps)

        if args.negative_control:
            # Negative control PASSES only if it detected at least one violation!
            detected = report["total_violations"] > 0
            report["negative_control_passed"] = detected
            exit_code = 0 if detected else 1
        else:
            exit_code = 0 if report["passed"] else 1

        if args.report_json is not None:
            args.report_json.parent.mkdir(parents=True, exist_ok=True)
            args.report_json.write_text(json.dumps(report, indent=2), encoding="utf-8")

        print(json.dumps(report, indent=2))
        return exit_code
    finally:
        if controller is not None:
            controller.kill(inject_power_cut=False)
        if loop_device is not None:
            loop_device.teardown()
        shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())

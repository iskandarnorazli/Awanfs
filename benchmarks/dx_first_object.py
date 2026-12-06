"""Measure developer-experience time-to-first-object (TTFO) and errors before success (#673).

Measures AwanFS against Garage, RustFS, and SeaweedFS across install paths
(`release-binary`, `container`, `install-script`, `package`) using the `aws` CLI
and Python 3 standard library only.

Usage:
    python3 benchmarks/dx_first_object.py --output "$RUNNER_TEMP/dx-linux.md" --json-out "$RUNNER_TEMP/dx-linux.json"
    python3 benchmarks/dx_first_object.py --combine --input-json linux.json windows.json --output "$RUNNER_TEMP/dx-first-object.md"
"""

from __future__ import annotations

import argparse
import dataclasses
import difflib
import hashlib
import http.server
import io
import json
import os
import platform
import re
import shlex
import shutil
import socket
import statistics
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
import urllib.error
import urllib.request
import zipfile
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS_ACCESS_DATE = "2026-12-06"
OBJECT_SIZE_BYTES = 1024  # 1 KiB
DEFAULT_RUNS = 5

INSTALL_PATHS: Tuple[str, ...] = ("release-binary", "container", "install-script", "package")
STORES: Tuple[str, ...] = ("AwanFS", "Garage", "RustFS", "SeaweedFS")

DOCS_URLS: Dict[Tuple[str, str, str], str] = {
    ("AwanFS", "release-binary", "linux"): "https://github.com/iskandarnorazli/Awanfs/blob/main/docs/quickstart.md",
    ("AwanFS", "release-binary", "windows"): "https://github.com/iskandarnorazli/Awanfs/blob/main/docs/quickstart.md",
    ("AwanFS", "container", "linux"): "https://github.com/iskandarnorazli/Awanfs/blob/main/docs/operations.md",
    ("AwanFS", "container", "windows"): "https://github.com/iskandarnorazli/Awanfs/blob/main/docs/operations.md",
    ("AwanFS", "install-script", "linux"): "https://github.com/iskandarnorazli/Awanfs/blob/main/README.md",
    ("AwanFS", "install-script", "windows"): "https://github.com/iskandarnorazli/Awanfs/blob/main/README.md",
    ("AwanFS", "package", "linux"): "https://github.com/iskandarnorazli/Awanfs/blob/main/README.md",
    ("AwanFS", "package", "windows"): "https://github.com/iskandarnorazli/Awanfs/blob/main/README.md",
    ("Garage", "release-binary", "linux"): "https://garagehq.deuxfleurs.fr/documentation/quick-start/",
    ("Garage", "release-binary", "windows"): "https://garagehq.deuxfleurs.fr/documentation/quick-start/",
    ("Garage", "container", "linux"): "https://garagehq.deuxfleurs.fr/documentation/quick-start/",
    ("Garage", "container", "windows"): "https://garagehq.deuxfleurs.fr/documentation/quick-start/",
    ("Garage", "install-script", "linux"): "https://garagehq.deuxfleurs.fr/documentation/quick-start/",
    ("Garage", "install-script", "windows"): "https://garagehq.deuxfleurs.fr/documentation/quick-start/",
    ("Garage", "package", "linux"): "https://garagehq.deuxfleurs.fr/documentation/quick-start/",
    ("Garage", "package", "windows"): "https://garagehq.deuxfleurs.fr/documentation/quick-start/",
    ("RustFS", "release-binary", "linux"): "https://docs.rustfs.com/installation/linux/quick-start/",
    ("RustFS", "release-binary", "windows"): "https://docs.rustfs.com/installation/windows/",
    ("RustFS", "container", "linux"): "https://docs.rustfs.com/installation/docker/",
    ("RustFS", "container", "windows"): "https://docs.rustfs.com/installation/docker/",
    ("RustFS", "install-script", "linux"): "https://docs.rustfs.com/installation/linux/quick-start/",
    ("RustFS", "install-script", "windows"): "https://docs.rustfs.com/installation/windows/",
    ("RustFS", "package", "linux"): "https://docs.rustfs.com/installation/linux/quick-start/",
    ("RustFS", "package", "windows"): "https://docs.rustfs.com/installation/windows/",
    ("SeaweedFS", "release-binary", "linux"): "https://github.com/seaweedfs/seaweedfs#quick-start",
    ("SeaweedFS", "release-binary", "windows"): "https://github.com/seaweedfs/seaweedfs#quick-start",
    ("SeaweedFS", "container", "linux"): "https://github.com/seaweedfs/seaweedfs#quick-start",
    ("SeaweedFS", "container", "windows"): "https://github.com/seaweedfs/seaweedfs#quick-start",
    ("SeaweedFS", "install-script", "linux"): "https://github.com/seaweedfs/seaweedfs#quick-start",
    ("SeaweedFS", "install-script", "windows"): "https://github.com/seaweedfs/seaweedfs#quick-start",
    ("SeaweedFS", "package", "linux"): "https://github.com/seaweedfs/seaweedfs#quick-start",
    ("SeaweedFS", "package", "windows"): "https://github.com/seaweedfs/seaweedfs#quick-start",
}

GARAGE_TAG = "v2.5.0"
RUSTFS_TAG = "1.0.5"
SEAWEEDFS_TAG = "4.54"


@dataclasses.dataclass
class CommandResult:
    command: str
    returncode: int
    stdout: str
    stderr: str
    http_status: Optional[int] = None


@dataclasses.dataclass
class CellResult:
    platform: str
    store: str
    install_path: str
    runs: int
    ttfo_samples_s: List[float]
    median_s: Optional[float]
    p95_s: Optional[float]
    command_count: Optional[int]
    errors_before_success: Optional[int]
    download_bytes: Optional[int]
    copied_from_docs: str
    docs_diff: str
    docs_url: str
    access_date: str
    status: str
    notes: str = ""


@dataclasses.dataclass
class HypothesisVerdict:
    hypothesis: str
    statement: str
    verdict: str  # "ACCEPTED" | "REJECTED"
    evidence: str


def compute_ttfo_stats(samples: Sequence[float]) -> Tuple[float, float]:
    """Return (median_seconds, p95_seconds) from a non-empty list of elapsed timings."""
    if not samples:
        raise ValueError("samples must not be empty")
    s = sorted(float(x) for x in samples)
    med = float(statistics.median(s))
    idx = int(round(0.95 * (len(s) - 1)))
    p95 = float(s[max(0, min(len(s) - 1, idx))])
    return med, p95


def count_errors_before_success(
    results: Sequence[CommandResult],
    success_index: Optional[int] = None,
) -> int:
    """Count non-zero exits and non-2xx HTTP statuses before the first success."""
    limit = len(results) if success_index is None else min(len(results), success_index + 1)
    errors = 0
    for res in results[:limit]:
        bad_rc = res.returncode != 0
        bad_http = res.http_status is not None and not (200 <= res.http_status < 300)
        if bad_rc or bad_http:
            errors += 1
    return errors


def verify_object_bytes(expected: bytes, actual: bytes) -> Tuple[bool, str]:
    """Check that downloaded object bytes match the 1 KiB uploaded payload."""
    if len(expected) != OBJECT_SIZE_BYTES or len(actual) != OBJECT_SIZE_BYTES:
        return (
            False,
            f"byte length mismatch: expected {OBJECT_SIZE_BYTES} (got expected={len(expected)}, actual={len(actual)})",
        )
    if expected != actual:
        return False, "payload byte mismatch between uploaded and downloaded 1 KiB object"
    return True, "1024 bytes matched"


def extract_fenced_commands(markdown_text: str) -> List[str]:
    """Extract shell commands from fenced code blocks in a quick-start markdown fixture."""
    commands: List[str] = []
    in_fence = False
    pending = ""
    for raw in markdown_text.splitlines():
        stripped = raw.strip()
        if stripped.startswith("```") or stripped.startswith("~~~"):
            if in_fence and pending:
                commands.append(pending.strip())
                pending = ""
            in_fence = not in_fence
            continue
        if not in_fence:
            continue
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.endswith("\\"):
            pending += stripped[:-1].rstrip() + " "
        else:
            full = (pending + stripped).strip()
            pending = ""
            if full:
                commands.append(full)
    if pending.strip():
        commands.append(pending.strip())
    return commands


def compare_docs_commands(
    docs_commands: Sequence[str],
    executed_commands: Sequence[str],
) -> Tuple[str, str]:
    """Compare executed commands with documented commands; return ('yes', '') or ('no', diff)."""
    norm_docs = [c.strip() for c in docs_commands if c.strip()]
    norm_exec = [c.strip() for c in executed_commands if c.strip()]
    if norm_docs == norm_exec:
        return "yes", ""
    diff = "\n".join(
        difflib.unified_diff(
            norm_docs,
            norm_exec,
            fromfile="docs",
            tofile="executed",
            lineterm="",
        )
    )
    return "no", diff


def check_copied_from_docs_against_fixture(
    fixture_markdown: str,
    executed_commands: Sequence[str],
) -> Tuple[str, str]:
    """Extract documented commands from fixture markdown and compare with executed commands."""
    docs_commands = extract_fenced_commands(fixture_markdown)
    return compare_docs_commands(docs_commands, executed_commands)


def extract_platform_quickstart_commands(markdown_text: str, plat: str) -> List[str]:
    """Extract release-binary quickstart commands for `plat` ('linux' or 'windows') from docs."""
    heading_re = (
        re.compile(r"^###\s+Linux\b", re.IGNORECASE)
        if plat == "linux"
        else re.compile(r"^###\s+Windows\b", re.IGNORECASE)
    )
    lines = markdown_text.splitlines()
    start_idx: Optional[int] = None
    for idx, line in enumerate(lines):
        if heading_re.match(line.strip()):
            start_idx = idx + 1
            break
    if start_idx is None:
        return []
    section_lines: List[str] = []
    for line in lines[start_idx:]:
        stripped = line.strip()
        if stripped.startswith("## ") or stripped.startswith("### "):
            break
        section_lines.append(line)
    return extract_fenced_commands("\n".join(section_lines))


def load_release_binary_quickstart_commands(
    plat: str,
    doc_rel_path: str = os.path.join("docs", "quickstart.md"),
) -> List[str]:
    """Read `doc_rel_path` in REPO_ROOT and extract quickstart commands for `plat`."""
    full_path = os.path.join(REPO_ROOT, doc_rel_path)
    with open(full_path, encoding="utf-8") as fh:
        return extract_platform_quickstart_commands(fh.read(), plat)


def parse_awanfs_start_command(cmd: str, plat: str) -> Tuple[Dict[str, str], str, List[str]]:
    """Parse an AwanFS server start command into (env_overrides, exe_rel, cli_args)."""
    env_overrides: Dict[str, str] = {}
    if plat == "linux":
        tokens = shlex.split(cmd)
        idx = 0
        while idx < len(tokens) and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=.*", tokens[idx]):
            key, val = tokens[idx].split("=", 1)
            env_overrides[key] = val
            idx += 1
        if idx >= len(tokens):
            raise ValueError(f"missing server executable in command: {cmd!r}")
        return env_overrides, tokens[idx], tokens[idx + 1 :]

    parts = [p.strip() for p in cmd.split(";") if p.strip()]
    cmd_part: Optional[str] = None
    for part in parts:
        m = re.match(r"^\$env:([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+)$", part)
        if m and cmd_part is None:
            raw_val = m.group(2).strip()
            if len(raw_val) >= 2 and raw_val[0] == raw_val[-1] and raw_val[0] in ("'", '"'):
                raw_val = raw_val[1:-1]
            env_overrides[m.group(1)] = raw_val
        else:
            if cmd_part is not None:
                raise ValueError(f"unexpected extra statement {part!r} in server command: {cmd!r}")
            cmd_part = part
    if not cmd_part:
        raise ValueError(f"missing server executable in command: {cmd!r}")
    tokens = shlex.split(cmd_part, posix=False)
    cleaned = [
        t[1:-1] if len(t) >= 2 and t[0] == t[-1] and t[0] in ("'", '"') else t
        for t in tokens
    ]
    return env_overrides, cleaned[0], cleaned[1:]


class FakeReleaseServer:
    """Local HTTP server mimicking GitHub Releases layout for AWANFS_INSTALL_BASE_URL."""

    def __init__(self, root_dir: str) -> None:
        self.root_dir = os.path.abspath(root_dir)
        self.bytes_served = 0
        self._lock = threading.Lock()
        self._server: Optional[http.server.ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None
        self.base_url = ""

    def __enter__(self) -> "FakeReleaseServer":
        outer = self

        class Handler(http.server.SimpleHTTPRequestHandler):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, directory=outer.root_dir, **kwargs)

            def log_message(self, format: str, *args) -> None:  # noqa: A002
                return

            def copyfile(self, source, outputfile) -> None:
                data = source.read()
                with outer._lock:
                    outer.bytes_served += len(data)
                outputfile.write(data)

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = self._server.server_address[1]
        self.base_url = f"http://127.0.0.1:{port}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)


def current_platform() -> str:
    return "windows" if sys.platform == "win32" else "linux"


def default_work_dir() -> str:
    base = os.environ.get("RUNNER_TEMP") or tempfile.gettempdir()
    return os.path.join(base, "awanfs_dx_first_object")


def spawn_logged(
    argv: Sequence[str],
    log_path: str,
    env: Optional[Dict[str, str]] = None,
    cwd: Optional[str] = None,
) -> subprocess.Popen:
    """Spawn a background process with stdout/stderr redirected to log_path (never an unread pipe)."""
    os.makedirs(os.path.dirname(os.path.abspath(log_path)), exist_ok=True)
    log_fh = open(log_path, "ab")
    try:
        return subprocess.Popen(
            list(argv),
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            env=env,
            cwd=cwd,
        )
    finally:
        log_fh.close()


def stop_process(proc: Optional[subprocess.Popen]) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def tail_file(path: str, lines: int = 30) -> str:
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return "".join(fh.readlines()[-lines:])
    except OSError:
        return ""


def wait_for_tcp(
    host: str,
    port: int,
    proc: Optional[subprocess.Popen] = None,
    timeout: float = 30.0,
) -> Optional[str]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            return f"exited early with code {proc.returncode}"
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return None
        except OSError:
            time.sleep(0.1)
    return f"port {host}:{port} not listening within {timeout}s"


def wait_for_port_free(host: str, port: int, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.3):
                time.sleep(0.1)
        except OSError:
            return


def wait_for_http_ready(url: str, timeout: float = 30.0) -> Tuple[bool, Optional[int], str]:
    deadline = time.monotonic() + timeout
    last_status: Optional[int] = None
    last_err = ""
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2.0) as r:
                last_status = r.status
                if 200 <= r.status < 300:
                    return True, r.status, ""
        except urllib.error.HTTPError as e:
            last_status = e.code
            last_err = str(e)
        except Exception as e:  # noqa: BLE001
            last_err = str(e)
        time.sleep(0.1)
    return False, last_status, last_err


def wait_for_http_accepting(url: str, timeout: float = 30.0) -> Optional[str]:
    """Wait until an HTTP endpoint responds (even 403/400/404), avoiding startup connection resets."""
    deadline = time.monotonic() + timeout
    last_err = ""
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2.0) as r:
                r.read()
                return None
        except urllib.error.HTTPError:
            return None
        except Exception as e:  # noqa: BLE001
            last_err = str(e)
        time.sleep(0.1)
    return last_err or f"HTTP endpoint {url} did not respond within {timeout}s"


def run_cmd(
    argv: Sequence[str],
    *,
    env: Optional[Dict[str, str]] = None,
    cwd: Optional[str] = None,
    timeout: float = 120.0,
    display: Optional[str] = None,
) -> CommandResult:
    cmd_str = display or " ".join(argv)
    try:
        proc = subprocess.run(
            list(argv),
            env=env,
            cwd=cwd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        http_status = None
        if proc.returncode != 0:
            m = re.search(r"\((\d{3})\)", proc.stderr or "")
            if m:
                http_status = int(m.group(1))
        return CommandResult(cmd_str, proc.returncode, proc.stdout, proc.stderr, http_status)
    except subprocess.TimeoutExpired as e:
        return CommandResult(cmd_str, 124, e.stdout or "", f"timeout after {timeout}s", None)


def aws_cmd(
    endpoint_url: str,
    args: Sequence[str],
    *,
    env: Dict[str, str],
    cwd: str,
) -> CommandResult:
    aws_bin = shutil.which("aws") or "aws"
    argv = [aws_bin, "--endpoint-url", endpoint_url, *args]
    return run_cmd(argv, env=env, cwd=cwd, display=" ".join(["aws", "--endpoint-url", endpoint_url, *args]))


def make_1kib_payload(path: str) -> bytes:
    data = (b"awanfs-dx-1kib-payload-" * 45)[:OBJECT_SIZE_BYTES]
    assert len(data) == OBJECT_SIZE_BYTES
    with open(path, "wb") as fh:
        fh.write(data)
    return data


def _http_get_bytes(url: str, timeout: int = 300) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "AwanFS-dx-bench"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def _github_release(repo: str, tag: str) -> dict:
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    headers = {"User-Agent": "AwanFS-dx-bench"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    last = None
    for candidate in (tag, tag.lstrip("v"), f"v{tag.lstrip('v')}"):
        url = f"https://api.github.com/repos/{repo}/releases/tags/{candidate}"
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except Exception as e:  # noqa: BLE001
            last = e
    raise RuntimeError(f"release {repo}@{tag} not found: {last}")


def _docker_os_type() -> Tuple[bool, str]:
    docker_bin = shutil.which("docker")
    if not docker_bin:
        return False, "docker CLI not installed"
    res = run_cmd([docker_bin, "info", "--format", "{{.OSType}}"], timeout=15.0)
    if res.returncode != 0:
        return False, f"docker daemon unavailable: {(res.stderr or res.stdout).strip()}"
    ostype = res.stdout.strip().lower()
    if ostype != "linux":
        return False, f"Docker daemon OSType={ostype!r} (Linux container runtime required)"
    return True, "linux"


def _docker_image_size_bytes(image: str) -> Optional[int]:
    docker_bin = shutil.which("docker") or "docker"
    res = run_cmd([docker_bin, "image", "inspect", "--format", "{{.Size}}", image], timeout=20.0)
    if res.returncode == 0 and res.stdout.strip().isdigit():
        return int(res.stdout.strip())
    return None


def _docker_rm_container_and_volume(container: str, volume: Optional[str] = None, ancestor: Optional[str] = None) -> None:
    docker_bin = shutil.which("docker") or "docker"
    if container:
        run_cmd([docker_bin, "rm", "-f", container], timeout=30.0)
    if ancestor:
        ps = run_cmd([docker_bin, "ps", "-aq", "--filter", f"ancestor={ancestor}"], timeout=20.0)
        for cid in ps.stdout.split():
            if cid.strip():
                run_cmd([docker_bin, "rm", "-f", cid.strip()], timeout=30.0)
    if volume:
        run_cmd([docker_bin, "volume", "rm", "-f", volume], timeout=30.0)


def _unmeasured(
    plat: str,
    store: str,
    install_path: str,
    reason: str,
    docs_commands: Sequence[str] = (),
) -> CellResult:
    return CellResult(
        platform=plat,
        store=store,
        install_path=install_path,
        runs=0,
        ttfo_samples_s=[],
        median_s=None,
        p95_s=None,
        command_count=None,
        errors_before_success=None,
        download_bytes=None,
        copied_from_docs="n/a",
        docs_diff="",
        docs_url=DOCS_URLS.get((store, install_path, plat), ""),
        access_date=DOCS_ACCESS_DATE,
        status=f"not measured: {reason}",
        notes="",
    )


def _measured_cell(
    plat: str,
    store: str,
    install_path: str,
    samples: List[float],
    command_count: int,
    errors_before_success: int,
    download_bytes: Optional[int],
    copied_from_docs: str,
    docs_diff: str,
    notes: str = "",
) -> CellResult:
    med, p95 = compute_ttfo_stats(samples)
    return CellResult(
        platform=plat,
        store=store,
        install_path=install_path,
        runs=len(samples),
        ttfo_samples_s=samples,
        median_s=med,
        p95_s=p95,
        command_count=command_count,
        errors_before_success=errors_before_success,
        download_bytes=download_bytes,
        copied_from_docs=copied_from_docs,
        docs_diff=docs_diff,
        docs_url=DOCS_URLS.get((store, install_path, plat), ""),
        access_date=DOCS_ACCESS_DATE,
        status="measured",
        notes=notes,
    )


def _find_awanfs_bin(explicit: Optional[str]) -> Optional[str]:
    exe = ".exe" if sys.platform == "win32" else ""
    candidates = [
        explicit,
        os.path.join(REPO_ROOT, "server", "target", "release", f"awanfs{exe}"),
        os.path.join(REPO_ROOT, "server", "target", "x86_64-unknown-linux-musl", "release", "awanfs"),
        shutil.which(f"awanfs{exe}"),
    ]
    return next((p for p in candidates if p and os.path.isfile(p)), None)


def clean_aws_client_env(base_env: Dict[str, str]) -> Dict[str, str]:
    """Return a copy of `base_env` without AWS_* credential/region overrides."""
    return {k: v for k, v in base_env.items() if not k.upper().startswith("AWS_")}


def build_windows_client_ps1(commands: Sequence[str]) -> str:
    """Build a PowerShell script executing `commands` verbatim and failing on any non-zero exit."""
    lines = ["$ErrorActionPreference = 'Stop'"]
    for cmd in commands:
        lines.append(cmd)
        lines.append("if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }")
    return "\n".join(lines) + "\n"


def run_quickstart_client_commands(
    plat: str,
    client_cmds: Sequence[str],
    env: Dict[str, str],
    cwd: str,
) -> CommandResult:
    """Execute documented client quickstart commands verbatim in a single shell session."""
    if plat == "linux":
        script = "\n".join(client_cmds)
        return run_cmd(
            ["bash", "-euo", "pipefail", "-c", script],
            env=env,
            cwd=cwd,
            display=" ; ".join(client_cmds),
        )
    ps_bin = shutil.which("pwsh") or shutil.which("powershell") or "powershell"
    ps_path = os.path.join(cwd, "_dx_quickstart_client.ps1")
    with open(ps_path, "w", encoding="utf-8") as fh:
        fh.write(build_windows_client_ps1(client_cmds))
    try:
        return run_cmd(
            [ps_bin, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", ps_path],
            env=powershell_subprocess_env(ps_bin, env),
            cwd=cwd,
            display=" ; ".join(client_cmds),
        )
    finally:
        try:
            os.remove(ps_path)
        except OSError:
            pass


def _run_awanfs_release_binary(plat: str, work_dir: str, runs: int, awanfs_bin: Optional[str]) -> CellResult:
    bin_path = _find_awanfs_bin(awanfs_bin)
    if not bin_path:
        return _unmeasured(plat, "AwanFS", "release-binary", "awanfs release binary not built/staged")

    docs_cmds = load_release_binary_quickstart_commands(plat)
    if not docs_cmds:
        return _unmeasured(plat, "AwanFS", "release-binary", f"no {plat} quickstart commands found in docs/quickstart.md")

    start_env, exe_rel, cli_args = parse_awanfs_start_command(docs_cmds[0], plat)
    client_cmds = list(docs_cmds[1:])
    port = 9000
    if "--port" in cli_args:
        port_idx = cli_args.index("--port")
        if port_idx + 1 < len(cli_args) and cli_args[port_idx + 1].isdigit():
            port = int(cli_args[port_idx + 1])

    exec_cmds = [docs_cmds[0], *client_cmds]
    copied, diff = compare_docs_commands(docs_cmds, exec_cmds)
    bin_size = os.path.getsize(bin_path)
    samples: List[float] = []
    total_errors = 0

    for idx in range(runs):
        wait_for_port_free("127.0.0.1", port)
        run_dir = tempfile.mkdtemp(prefix=f"awanfs_bin_r{idx}_", dir=work_dir)
        log_path = os.path.join(run_dir, "server.log")
        proc: Optional[subprocess.Popen] = None
        try:
            staged_bin = os.path.normpath(os.path.join(run_dir, exe_rel))
            os.makedirs(os.path.dirname(staged_bin), exist_ok=True)
            shutil.copy2(bin_path, staged_bin)
            if plat != "windows":
                os.chmod(staged_bin, 0o755)
            hello_in = os.path.join(run_dir, "hello.txt")
            hello_out = os.path.join(run_dir, "hello.out")
            payload = make_1kib_payload(hello_in)

            srv_env = dict(os.environ, **start_env)
            cli_env = clean_aws_client_env(os.environ)
            results: List[CommandResult] = []
            t0 = time.monotonic()
            proc = spawn_logged(
                [staged_bin, *cli_args],
                log_path,
                env=srv_env,
                cwd=run_dir,
            )
            tcp_err = wait_for_tcp("127.0.0.1", port, proc=proc, timeout=30.0)
            if tcp_err:
                stop_process(proc)
                return _unmeasured(plat, "AwanFS", "release-binary", f"server failed: {tcp_err} ({tail_file(log_path)})")

            ok_ready, status_ready, err_ready = wait_for_http_ready(f"http://127.0.0.1:{port}/_awanfs/health/ready", timeout=20.0)
            if not ok_ready:
                results.append(CommandResult("health", 1, "", err_ready, status_ready))
            results.append(run_quickstart_client_commands(plat, client_cmds, cli_env, run_dir))
            elapsed = time.monotonic() - t0
            total_errors += count_errors_before_success(results)
            if any(r.returncode != 0 for r in results):
                return _unmeasured(
                    plat,
                    "AwanFS",
                    "release-binary",
                    f"command failed: {[(r.stderr or r.stdout) for r in results if r.returncode != 0]}",
                )
            if not os.path.isfile(hello_out):
                return _unmeasured(plat, "AwanFS", "release-binary", "hello.out was not created")
            with open(hello_out, "rb") as fh:
                ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
            if not ok_bytes:
                return _unmeasured(plat, "AwanFS", "release-binary", byte_detail)
            samples.append(elapsed)
        finally:
            stop_process(proc)
            shutil.rmtree(run_dir, ignore_errors=True)

    return _measured_cell(
        plat,
        "AwanFS",
        "release-binary",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=0,
        copied_from_docs=copied,
        docs_diff=diff,
        notes=f"No GitHub release published yet; staged local release binary ({bin_size} bytes)",
    )


def _run_awanfs_container(plat: str, work_dir: str, runs: int) -> CellResult:
    ok_docker, reason = _docker_os_type()
    if not ok_docker:
        return _unmeasured(plat, "AwanFS", "container", reason)

    docs_cmds = [
        "docker build -t awanfs .",
        "docker run --read-only --cap-drop=ALL --security-opt no-new-privileges --pids-limit 256 -p 9000:9000 -v awanfs-data:/data -e AWANFS_ACCESS_KEY=mykey -e AWANFS_SECRET_KEY=mysecret awanfs",
        "curl -sf http://127.0.0.1:9000/_awanfs/health/ready",
        "aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt",
        "aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
        "aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out",
    ]
    docker_bin = shutil.which("docker") or "docker"
    build_res = run_cmd([docker_bin, "build", "-t", "awanfs", "."], cwd=REPO_ROOT, timeout=900.0)
    if build_res.returncode != 0:
        return _unmeasured(plat, "AwanFS", "container", f"docker build failed: {build_res.stderr[-400:]}")
    image_size = _docker_image_size_bytes("awanfs")

    samples: List[float] = []
    total_errors = 0
    for idx in range(runs):
        wait_for_port_free("127.0.0.1", 9000)
        _docker_rm_container_and_volume("", "awanfs-data", ancestor="awanfs")
        run_dir = tempfile.mkdtemp(prefix=f"awanfs_ctr_r{idx}_", dir=work_dir)
        log_path = os.path.join(run_dir, "docker.log")
        proc: Optional[subprocess.Popen] = None
        try:
            hello_in = os.path.join(run_dir, "hello.txt")
            hello_out = os.path.join(run_dir, "hello.out")
            payload = make_1kib_payload(hello_in)
            cli_env = dict(
                os.environ,
                AWS_ACCESS_KEY_ID="mykey",
                AWS_SECRET_ACCESS_KEY="mysecret",
                AWS_DEFAULT_REGION="us-east-1",
            )
            results: List[CommandResult] = []
            t0 = time.monotonic()
            proc = spawn_logged(
                [
                    docker_bin,
                    "run",
                    "--read-only",
                    "--cap-drop=ALL",
                    "--security-opt",
                    "no-new-privileges",
                    "--pids-limit",
                    "256",
                    "-p",
                    "9000:9000",
                    "-v",
                    "awanfs-data:/data",
                    "-e",
                    "AWANFS_ACCESS_KEY=mykey",
                    "-e",
                    "AWANFS_SECRET_KEY=mysecret",
                    "awanfs",
                ],
                log_path,
            )
            tcp_err = wait_for_tcp("127.0.0.1", 9000, proc=proc, timeout=30.0)
            if tcp_err:
                return _unmeasured(plat, "AwanFS", "container", f"container failed: {tcp_err} ({tail_file(log_path)})")
            ok_ready, status_ready, err_ready = wait_for_http_ready("http://127.0.0.1:9000/_awanfs/health/ready", timeout=20.0)
            results.append(CommandResult("health", 0 if ok_ready else 1, "", err_ready, status_ready))
            results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "mb", "s3://quickstart-bkt"], env=cli_env, cwd=run_dir))
            results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "cp", "hello.txt", "s3://quickstart-bkt/hello.txt"], env=cli_env, cwd=run_dir))
            results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "cp", "s3://quickstart-bkt/hello.txt", "hello.out"], env=cli_env, cwd=run_dir))
            elapsed = time.monotonic() - t0
            total_errors += count_errors_before_success(results)
            if any(r.returncode != 0 for r in results):
                return _unmeasured(plat, "AwanFS", "container", f"command failed: {[r.stderr for r in results if r.returncode != 0]}")
            with open(hello_out, "rb") as fh:
                ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
            if not ok_bytes:
                return _unmeasured(plat, "AwanFS", "container", byte_detail)
            samples.append(elapsed)
        finally:
            stop_process(proc)
            _docker_rm_container_and_volume("", "awanfs-data", ancestor="awanfs")
            shutil.rmtree(run_dir, ignore_errors=True)

    return _measured_cell(
        plat,
        "AwanFS",
        "container",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=image_size,
        copied_from_docs="yes",
        docs_diff="",
        notes="Local docker build -t awanfs . once; 5 clean container-run TTFO iterations",
    )


def powershell_subprocess_env(ps_bin: str, env: Dict[str, str]) -> Dict[str, str]:
    """Strip inherited PSModulePath when invoking Windows PowerShell 5.1 from pwsh."""
    base = os.path.basename(ps_bin).lower()
    if base.startswith("powershell"):
        return {k: v for k, v in env.items() if k.upper() != "PSMODULEPATH"}
    return dict(env)


def _run_awanfs_install_script(
    plat: str,
    work_dir: str,
    runs: int,
    musl_bin: Optional[str],
    win_bin: Optional[str],
) -> CellResult:
    if plat == "linux":
        src_bin = musl_bin or os.path.join(REPO_ROOT, "server", "target", "x86_64-unknown-linux-musl", "release", "awanfs")
        if not os.path.isfile(src_bin):
            src_bin = _find_awanfs_bin(None) or ""
        asset_name = "awanfs-x86_64-unknown-linux-musl"
        docs_cmds = [
            "curl -fsSL https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.sh | sh",
            "AWANFS_ACCESS_KEY=mykey AWANFS_SECRET_KEY=change-me-to-a-long-secret awanfs --port 9000 --data-dir ./awanfs-data",
            "aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt",
            "aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
            "aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out",
        ]
        exec_cmds = [
            "AWANFS_INSTALL_BASE_URL=http://127.0.0.1:<port> sh install.sh --prefix <tmp>",
            *docs_cmds[1:],
        ]
    else:
        src_bin = _find_awanfs_bin(win_bin) or ""
        asset_name = "awanfs-x86_64-pc-windows-msvc.exe"
        docs_cmds = [
            "irm https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.ps1 | iex",
            "$env:AWANFS_ACCESS_KEY='mykey'; $env:AWANFS_SECRET_KEY='change-me-to-a-long-secret'; awanfs --port 9000 --data-dir .\\awanfs-data",
            "aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt",
            "aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
            "aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out",
        ]
        exec_cmds = [
            "AWANFS_INSTALL_BASE_URL=http://127.0.0.1:<port> powershell -NoProfile -ExecutionPolicy Bypass -File install.ps1",
            *docs_cmds[1:],
        ]

    if not src_bin or not os.path.isfile(src_bin):
        return _unmeasured(plat, "AwanFS", "install-script", "awanfs release binary not available to stage local fake release")

    copied, diff = compare_docs_commands(docs_cmds, exec_cmds)
    fake_root = tempfile.mkdtemp(prefix="awanfs_fake_rel_", dir=work_dir)
    try:
        dl_dir = os.path.join(fake_root, "latest", "download")
        os.makedirs(dl_dir, exist_ok=True)
        asset_path = os.path.join(dl_dir, asset_name)
        shutil.copy2(src_bin, asset_path)
        h = hashlib.sha256()
        with open(asset_path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        with open(os.path.join(dl_dir, f"{asset_name}.sha256"), "w", encoding="utf-8") as fh:
            fh.write(f"{h.hexdigest()}  {asset_name}\n")

        samples: List[float] = []
        total_errors = 0
        dl_bytes = 0

        with FakeReleaseServer(fake_root) as srv:
            for idx in range(runs):
                wait_for_port_free("127.0.0.1", 9000)
                run_dir = tempfile.mkdtemp(prefix=f"awanfs_inst_r{idx}_", dir=work_dir)
                log_path = os.path.join(run_dir, "server.log")
                proc: Optional[subprocess.Popen] = None
                before_bytes = srv.bytes_served
                try:
                    hello_in = os.path.join(run_dir, "hello.txt")
                    hello_out = os.path.join(run_dir, "hello.out")
                    payload = make_1kib_payload(hello_in)
                    inst_env = dict(os.environ, AWANFS_INSTALL_BASE_URL=srv.base_url)
                    results: List[CommandResult] = []
                    t0 = time.monotonic()
                    if plat == "linux":
                        prefix = os.path.join(run_dir, "prefix")
                        inst_env["HOME"] = run_dir
                        res_inst = run_cmd(["sh", os.path.join(REPO_ROOT, "install.sh"), "--prefix", prefix], env=inst_env, cwd=run_dir)
                        results.append(res_inst)
                        installed_bin = os.path.join(prefix, "bin", "awanfs")
                    else:
                        inst_dir = os.path.join(run_dir, "prog")
                        inst_env["AWANFS_INSTALL_DIR"] = inst_dir
                        ps_bin = shutil.which("pwsh") or shutil.which("powershell") or "powershell"
                        res_inst = run_cmd(
                            [ps_bin, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", os.path.join(REPO_ROOT, "install.ps1")],
                            env=powershell_subprocess_env(ps_bin, inst_env),
                            cwd=run_dir,
                        )
                        results.append(res_inst)
                        installed_bin = os.path.join(inst_dir, "awanfs.exe")

                    if res_inst.returncode != 0 or not os.path.isfile(installed_bin):
                        return _unmeasured(plat, "AwanFS", "install-script", f"install failed: {res_inst.stderr or res_inst.stdout}")

                    srv_env = dict(os.environ, AWANFS_ACCESS_KEY="mykey", AWANFS_SECRET_KEY="change-me-to-a-long-secret")
                    cli_env = dict(
                        os.environ,
                        AWS_ACCESS_KEY_ID="mykey",
                        AWS_SECRET_ACCESS_KEY="change-me-to-a-long-secret",
                        AWS_DEFAULT_REGION="us-east-1",
                    )
                    proc = spawn_logged(
                        [installed_bin, "--port", "9000", "--data-dir", os.path.join(run_dir, "awanfs-data")],
                        log_path,
                        env=srv_env,
                        cwd=run_dir,
                    )
                    tcp_err = wait_for_tcp("127.0.0.1", 9000, proc=proc, timeout=30.0)
                    if tcp_err:
                        return _unmeasured(plat, "AwanFS", "install-script", f"server failed: {tcp_err} ({tail_file(log_path)})")
                    ok_ready, status_ready, err_ready = wait_for_http_ready("http://127.0.0.1:9000/_awanfs/health/ready", timeout=20.0)
                    if not ok_ready:
                        results.append(CommandResult("health", 1, "", err_ready, status_ready))
                    results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "mb", "s3://quickstart-bkt"], env=cli_env, cwd=run_dir))
                    results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "cp", "hello.txt", "s3://quickstart-bkt/hello.txt"], env=cli_env, cwd=run_dir))
                    results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "cp", "s3://quickstart-bkt/hello.txt", "hello.out"], env=cli_env, cwd=run_dir))
                    elapsed = time.monotonic() - t0
                    dl_bytes = srv.bytes_served - before_bytes
                    total_errors += count_errors_before_success(results)
                    if any(r.returncode != 0 for r in results):
                        return _unmeasured(plat, "AwanFS", "install-script", f"command failed: {[r.stderr for r in results if r.returncode != 0]}")
                    with open(hello_out, "rb") as fh:
                        ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
                    if not ok_bytes:
                        return _unmeasured(plat, "AwanFS", "install-script", byte_detail)
                    samples.append(elapsed)
                finally:
                    stop_process(proc)
                    shutil.rmtree(run_dir, ignore_errors=True)
    finally:
        shutil.rmtree(fake_root, ignore_errors=True)

    return _measured_cell(
        plat,
        "AwanFS",
        "install-script",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=dl_bytes,
        copied_from_docs=copied,
        docs_diff=diff,
        notes="Served via local FakeReleaseServer + AWANFS_INSTALL_BASE_URL (#668) because no GitHub release is published yet",
    )


def _fetch_garage_bin(work_dir: str) -> Tuple[str, int]:
    dest_dir = os.path.join(work_dir, "downloads", "garage")
    os.makedirs(dest_dir, exist_ok=True)
    bin_path = os.path.join(dest_dir, "garage")
    meta_path = os.path.join(dest_dir, "size.txt")
    if os.path.isfile(bin_path) and os.path.isfile(meta_path):
        return bin_path, int(open(meta_path, encoding="utf-8").read().strip())
    idx = json.loads(_http_get_bytes("https://garagehq.deuxfleurs.fr/_releases.json", timeout=60).decode("utf-8"))
    url = None
    for ch in idx:
        for rel in ch.get("builds", []):
            if str(rel.get("version", "")).lstrip("v") == GARAGE_TAG.lstrip("v"):
                for item in rel.get("builds", []):
                    if item.get("platform") == "x86_64-unknown-linux-musl":
                        url = item.get("url")
    if not url:
        raise RuntimeError(f"Garage {GARAGE_TAG} x86_64-unknown-linux-musl URL not found")
    data = _http_get_bytes(url, timeout=600)
    with open(bin_path, "wb") as fh:
        fh.write(data)
    os.chmod(bin_path, 0o755)
    with open(meta_path, "w", encoding="utf-8") as fh:
        fh.write(str(len(data)))
    return bin_path, len(data)


def _garage_toml_text(meta_dir: str, data_dir: str, rpc_secret: str) -> str:
    return (
        f'metadata_dir = "{meta_dir}"\n'
        f'data_dir = "{data_dir}"\n'
        'db_engine = "sqlite"\n'
        "replication_factor = 1\n\n"
        'rpc_bind_addr = "[::]:3901"\n'
        'rpc_public_addr = "127.0.0.1:3901"\n'
        f'rpc_secret = "{rpc_secret}"\n\n'
        "[s3_api]\n"
        's3_region = "garage"\n'
        'api_bind_addr = "[::]:3900"\n'
        'root_domain = ".s3.garage"\n'
    )


def _parse_garage_keys(output: str) -> Tuple[str, str]:
    key_id = ""
    secret = ""
    for line in output.splitlines():
        m_id = re.search(r"Key ID:\s*(\S+)", line)
        if m_id:
            key_id = m_id.group(1)
        m_sec = re.search(r"Secret key:\s*(\S+)", line)
        if m_sec:
            secret = m_sec.group(1)
    return key_id, secret


def _parse_garage_node_id(status_out: str) -> str:
    for line in status_out.splitlines():
        m = re.match(r"^\s*([0-9a-f]{16,})\s+", line)
        if m:
            return m.group(1)
    return ""


def wait_for_garage_container_ready(
    docker_bin: str,
    container: str,
    timeout: float = 30.0,
    poll_interval: float = 0.2,
    runner: Optional[Callable[..., CommandResult]] = None,
) -> Tuple[CommandResult, str, str]:
    """Poll `docker exec <container> /garage status` until a node id is returned or the container exits."""
    exec_fn = runner or run_cmd
    deadline = time.monotonic() + timeout
    last_res = CommandResult(f"{docker_bin} exec {container} /garage status", 1, "", "")
    while True:
        last_res = exec_fn([docker_bin, "exec", container, "/garage", "status"], timeout=15.0)
        node_id = _parse_garage_node_id(last_res.stdout)
        if last_res.returncode == 0 and node_id:
            return last_res, node_id, ""
        insp = exec_fn([docker_bin, "inspect", "-f", "{{.State.Running}}", container], timeout=10.0)
        if insp.returncode == 0 and insp.stdout.strip().lower() == "false":
            logs_res = exec_fn([docker_bin, "logs", "--tail", "20", container], timeout=10.0)
            logs_text = (logs_res.stdout or logs_res.stderr).strip()
            detail = last_res.stderr.strip() or last_res.stdout.strip() or f"rc={last_res.returncode}"
            return last_res, "", f"garage container exited ({detail}; logs: {logs_text})"
        if time.monotonic() >= deadline:
            logs_res = exec_fn([docker_bin, "logs", "--tail", "20", container], timeout=10.0)
            logs_text = (logs_res.stdout or logs_res.stderr).strip()
            detail = last_res.stderr.strip() or last_res.stdout.strip() or f"rc={last_res.returncode}"
            return last_res, "", f"could not parse node id within {timeout}s ({detail}; logs: {logs_text})"
        if poll_interval > 0:
            time.sleep(poll_interval)


def _run_garage_release_binary(plat: str, work_dir: str, runs: int) -> CellResult:
    if plat != "linux":
        return _unmeasured(plat, "Garage", "release-binary", "Garage upstream publishes Linux static binaries only (no Windows release binary)")
    try:
        bin_path, dl_bytes = _fetch_garage_bin(work_dir)
    except Exception as e:  # noqa: BLE001
        return _unmeasured(plat, "Garage", "release-binary", f"download failed: {e}")

    docs_cmds = [
        "cat > /etc/garage.toml <<EOF ...",
        "garage server",
        "garage status",
        "garage layout assign -z dc1 -c 1G <node_id>",
        "garage layout apply --version 1",
        "garage bucket create my-first-bucket",
        "garage key create my-app-key",
        "garage bucket allow my-first-bucket --read --write --key my-app-key",
        "aws --endpoint-url http://localhost:3900 s3 cp hello.txt s3://my-first-bucket/hello.txt",
        "aws --endpoint-url http://localhost:3900 s3 cp s3://my-first-bucket/hello.txt hello.out",
    ]
    exec_cmds = [
        "cat > garage.toml <<EOF ...",
        "garage -c garage.toml server",
        "garage -c garage.toml status",
        "garage -c garage.toml layout assign -z dc1 -c 1G <node_id>",
        "garage -c garage.toml layout apply --version 1",
        "garage -c garage.toml bucket create my-first-bucket",
        "garage -c garage.toml key create my-app-key",
        "garage -c garage.toml bucket allow my-first-bucket --read --write --key my-app-key",
        "aws --endpoint-url http://localhost:3900 s3 cp hello.txt s3://my-first-bucket/hello.txt",
        "aws --endpoint-url http://localhost:3900 s3 cp s3://my-first-bucket/hello.txt hello.out",
    ]
    copied, diff = compare_docs_commands(docs_cmds, exec_cmds)

    samples: List[float] = []
    total_errors = 0
    for idx in range(runs):
        wait_for_port_free("127.0.0.1", 3900)
        wait_for_port_free("127.0.0.1", 3901)
        run_dir = tempfile.mkdtemp(prefix=f"garage_bin_r{idx}_", dir=work_dir)
        log_path = os.path.join(run_dir, "garage.log")
        proc: Optional[subprocess.Popen] = None
        try:
            cfg_path = os.path.join(run_dir, "garage.toml")
            meta_dir = os.path.join(run_dir, "meta")
            data_dir = os.path.join(run_dir, "data")
            os.makedirs(meta_dir, exist_ok=True)
            os.makedirs(data_dir, exist_ok=True)
            hello_in = os.path.join(run_dir, "hello.txt")
            hello_out = os.path.join(run_dir, "hello.out")
            payload = make_1kib_payload(hello_in)

            results: List[CommandResult] = []
            t0 = time.monotonic()
            rpc_secret = hashlib.sha256(f"garage-{idx}-{time.time()}".encode()).hexdigest()
            with open(cfg_path, "w", encoding="utf-8") as fh:
                fh.write(_garage_toml_text(meta_dir, data_dir, rpc_secret))
            proc = spawn_logged([bin_path, "-c", cfg_path, "server"], log_path, cwd=run_dir)
            tcp_err = wait_for_tcp("127.0.0.1", 3901, proc=proc, timeout=30.0)
            if tcp_err:
                return _unmeasured(plat, "Garage", "release-binary", f"server failed: {tcp_err} ({tail_file(log_path)})")

            st_res = run_cmd([bin_path, "-c", cfg_path, "status"], cwd=run_dir)
            results.append(st_res)
            node_id = _parse_garage_node_id(st_res.stdout)
            if not node_id:
                return _unmeasured(plat, "Garage", "release-binary", f"could not parse node id: {st_res.stdout}")
            results.append(run_cmd([bin_path, "-c", cfg_path, "layout", "assign", "-z", "dc1", "-c", "1G", node_id], cwd=run_dir))
            results.append(run_cmd([bin_path, "-c", cfg_path, "layout", "apply", "--version", "1"], cwd=run_dir))
            results.append(run_cmd([bin_path, "-c", cfg_path, "bucket", "create", "my-first-bucket"], cwd=run_dir))
            key_res = run_cmd([bin_path, "-c", cfg_path, "key", "create", "my-app-key"], cwd=run_dir)
            results.append(key_res)
            ak, sk = _parse_garage_keys(key_res.stdout)
            if not ak or not sk:
                return _unmeasured(plat, "Garage", "release-binary", f"could not parse keys: {key_res.stdout}")
            results.append(run_cmd([bin_path, "-c", cfg_path, "bucket", "allow", "my-first-bucket", "--read", "--write", "--key", "my-app-key"], cwd=run_dir))
            wait_for_tcp("127.0.0.1", 3900, proc=proc, timeout=15.0)
            cli_env = dict(os.environ, AWS_ACCESS_KEY_ID=ak, AWS_SECRET_ACCESS_KEY=sk, AWS_DEFAULT_REGION="garage")
            results.append(aws_cmd("http://localhost:3900", ["s3", "cp", "hello.txt", "s3://my-first-bucket/hello.txt"], env=cli_env, cwd=run_dir))
            results.append(aws_cmd("http://localhost:3900", ["s3", "cp", "s3://my-first-bucket/hello.txt", "hello.out"], env=cli_env, cwd=run_dir))
            elapsed = time.monotonic() - t0
            total_errors += count_errors_before_success(results)
            if any(r.returncode != 0 for r in results):
                return _unmeasured(plat, "Garage", "release-binary", f"command failed: {[r.stderr or r.stdout for r in results if r.returncode != 0]}")
            with open(hello_out, "rb") as fh:
                ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
            if not ok_bytes:
                return _unmeasured(plat, "Garage", "release-binary", byte_detail)
            samples.append(elapsed)
        finally:
            stop_process(proc)
            shutil.rmtree(run_dir, ignore_errors=True)

    return _measured_cell(
        plat,
        "Garage",
        "release-binary",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=dl_bytes,
        copied_from_docs=copied,
        docs_diff=diff,
        notes=f"Garage {GARAGE_TAG}",
    )


def _run_garage_container(plat: str, work_dir: str, runs: int) -> CellResult:
    ok_docker, reason = _docker_os_type()
    if not ok_docker:
        return _unmeasured(plat, "Garage", "container", reason)
    docker_bin = shutil.which("docker") or "docker"
    image = f"dxflrs/garage:{GARAGE_TAG}"
    pull_res = run_cmd([docker_bin, "pull", image], timeout=600.0)
    if pull_res.returncode != 0:
        return _unmeasured(plat, "Garage", "container", f"docker pull failed: {pull_res.stderr}")
    image_size = _docker_image_size_bytes(image)

    docs_cmds = [
        "cat > garage.toml <<EOF ...",
        f"docker run -d --name garage-container -p 3900:3900 -p 3901:3901 -p 3902:3902 -p 3903:3903 -v $(pwd)/garage.toml:/etc/garage.toml {image}",
        "docker exec garage-container /garage status",
        "docker exec garage-container /garage layout assign -z dc1 -c 1G <node_id>",
        "docker exec garage-container /garage layout apply --version 1",
        "docker exec garage-container /garage bucket create my-first-bucket",
        "docker exec garage-container /garage key create my-app-key",
        "docker exec garage-container /garage bucket allow my-first-bucket --read --write --key my-app-key",
        "aws --endpoint-url http://localhost:3900 s3 cp hello.txt s3://my-first-bucket/hello.txt",
        "aws --endpoint-url http://localhost:3900 s3 cp s3://my-first-bucket/hello.txt hello.out",
    ]

    samples: List[float] = []
    total_errors = 0
    for idx in range(runs):
        wait_for_port_free("127.0.0.1", 3900)
        wait_for_port_free("127.0.0.1", 3901)
        _docker_rm_container_and_volume("garage-container")
        run_dir = tempfile.mkdtemp(prefix=f"garage_ctr_r{idx}_", dir=work_dir)
        try:
            cfg_path = os.path.join(run_dir, "garage.toml")
            hello_in = os.path.join(run_dir, "hello.txt")
            hello_out = os.path.join(run_dir, "hello.out")
            payload = make_1kib_payload(hello_in)
            rpc_secret = hashlib.sha256(f"garage-ctr-{idx}-{time.time()}".encode()).hexdigest()

            results: List[CommandResult] = []
            t0 = time.monotonic()
            with open(cfg_path, "w", encoding="utf-8") as fh:
                fh.write(_garage_toml_text("/tmp/meta", "/tmp/data", rpc_secret))
            run_res = run_cmd(
                [
                    docker_bin,
                    "run",
                    "-d",
                    "--name",
                    "garage-container",
                    "-p",
                    "3900:3900",
                    "-p",
                    "3901:3901",
                    "-p",
                    "3902:3902",
                    "-p",
                    "3903:3903",
                    "-v",
                    f"{cfg_path}:/etc/garage.toml",
                    image,
                ],
                cwd=run_dir,
            )
            results.append(run_res)
            if run_res.returncode != 0:
                return _unmeasured(plat, "Garage", "container", f"docker run failed: {run_res.stderr}")
            tcp_err = wait_for_tcp("127.0.0.1", 3901, timeout=30.0)
            if tcp_err:
                return _unmeasured(plat, "Garage", "container", tcp_err)
            st_res, node_id, st_err = wait_for_garage_container_ready(docker_bin, "garage-container", timeout=30.0)
            results.append(st_res)
            if st_err or not node_id:
                return _unmeasured(plat, "Garage", "container", st_err or f"could not parse node id: {st_res.stdout}")
            results.append(run_cmd([docker_bin, "exec", "garage-container", "/garage", "layout", "assign", "-z", "dc1", "-c", "1G", node_id]))
            results.append(run_cmd([docker_bin, "exec", "garage-container", "/garage", "layout", "apply", "--version", "1"]))
            results.append(run_cmd([docker_bin, "exec", "garage-container", "/garage", "bucket", "create", "my-first-bucket"]))
            key_res = run_cmd([docker_bin, "exec", "garage-container", "/garage", "key", "create", "my-app-key"])
            results.append(key_res)
            ak, sk = _parse_garage_keys(key_res.stdout)
            if not ak or not sk:
                return _unmeasured(plat, "Garage", "container", f"could not parse keys: {key_res.stdout}")
            results.append(run_cmd([docker_bin, "exec", "garage-container", "/garage", "bucket", "allow", "my-first-bucket", "--read", "--write", "--key", "my-app-key"]))
            wait_for_tcp("127.0.0.1", 3900, timeout=15.0)
            cli_env = dict(os.environ, AWS_ACCESS_KEY_ID=ak, AWS_SECRET_ACCESS_KEY=sk, AWS_DEFAULT_REGION="garage")
            results.append(aws_cmd("http://localhost:3900", ["s3", "cp", "hello.txt", "s3://my-first-bucket/hello.txt"], env=cli_env, cwd=run_dir))
            results.append(aws_cmd("http://localhost:3900", ["s3", "cp", "s3://my-first-bucket/hello.txt", "hello.out"], env=cli_env, cwd=run_dir))
            elapsed = time.monotonic() - t0
            total_errors += count_errors_before_success(results)
            if any(r.returncode != 0 for r in results):
                return _unmeasured(plat, "Garage", "container", f"command failed: {[r.stderr or r.stdout for r in results if r.returncode != 0]}")
            with open(hello_out, "rb") as fh:
                ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
            if not ok_bytes:
                return _unmeasured(plat, "Garage", "container", byte_detail)
            samples.append(elapsed)
        finally:
            _docker_rm_container_and_volume("garage-container")
            shutil.rmtree(run_dir, ignore_errors=True)

    return _measured_cell(
        plat,
        "Garage",
        "container",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=image_size,
        copied_from_docs="yes",
        docs_diff="",
        notes=f"Image {image}",
    )


def _fetch_rustfs_bin(plat: str, work_dir: str) -> Tuple[str, int]:
    dest_dir = os.path.join(work_dir, "downloads", "rustfs")
    os.makedirs(dest_dir, exist_ok=True)
    exe = "rustfs.exe" if plat == "windows" else "rustfs"
    bin_path = os.path.join(dest_dir, exe)
    meta_path = os.path.join(dest_dir, "size.txt")
    if os.path.isfile(bin_path) and os.path.isfile(meta_path):
        return bin_path, int(open(meta_path, encoding="utf-8").read().strip())
    rel = _github_release("rustfs/rustfs", RUSTFS_TAG)
    assets = {a["name"]: a["browser_download_url"] for a in rel.get("assets", [])}
    pat = re.compile(r"windows.*(x86_64|amd64).*\.zip$", re.I) if plat == "windows" else re.compile(r"linux.*(x86_64|amd64).*\.zip$", re.I)
    matches = [n for n in assets if pat.search(n) and "latest" not in n.lower()]
    plain = [n for n in matches if "musl" not in n.lower()]
    name = (plain or matches or [None])[0]
    if not name:
        raise RuntimeError(f"RustFS {RUSTFS_TAG} zip not found for {plat}")
    data = _http_get_bytes(assets[name], timeout=600)
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        inner = [n for n in z.namelist() if os.path.basename(n) == exe]
        if not inner:
            raise RuntimeError(f"{name} holds no {exe}")
        with z.open(inner[0]) as src, open(bin_path, "wb") as dst:
            dst.write(src.read())
    if plat != "windows":
        os.chmod(bin_path, 0o755)
    with open(meta_path, "w", encoding="utf-8") as fh:
        fh.write(str(len(data)))
    return bin_path, len(data)


def _run_rustfs_release_binary(plat: str, work_dir: str, runs: int) -> CellResult:
    try:
        bin_path, dl_bytes = _fetch_rustfs_bin(plat, work_dir)
    except Exception as e:  # noqa: BLE001
        return _unmeasured(plat, "RustFS", "release-binary", f"download failed: {e}")

    if plat == "linux":
        docs_cmds = [
            "RUSTFS_ACCESS_KEY=my-access-key RUSTFS_SECRET_KEY=my-secret-key ./rustfs server ./data",
            "aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt",
            "aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
            "aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out",
        ]
    else:
        docs_cmds = [
            '$env:RUSTFS_ACCESS_KEY="my-access-key"; $env:RUSTFS_SECRET_KEY="my-secret-key"; .\\rustfs.exe server .\\data',
            "aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt",
            "aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
            "aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out",
        ]

    samples: List[float] = []
    total_errors = 0
    for idx in range(runs):
        wait_for_port_free("127.0.0.1", 9000)
        run_dir = tempfile.mkdtemp(prefix=f"rustfs_bin_r{idx}_", dir=work_dir)
        log_path = os.path.join(run_dir, "rustfs.log")
        proc: Optional[subprocess.Popen] = None
        try:
            data_dir = os.path.join(run_dir, "data")
            os.makedirs(data_dir, exist_ok=True)
            hello_in = os.path.join(run_dir, "hello.txt")
            hello_out = os.path.join(run_dir, "hello.out")
            payload = make_1kib_payload(hello_in)

            srv_env = dict(os.environ, RUSTFS_ACCESS_KEY="my-access-key", RUSTFS_SECRET_KEY="my-secret-key")
            cli_env = dict(os.environ, AWS_ACCESS_KEY_ID="my-access-key", AWS_SECRET_ACCESS_KEY="my-secret-key", AWS_DEFAULT_REGION="us-east-1")
            results: List[CommandResult] = []
            t0 = time.monotonic()
            proc = spawn_logged([bin_path, "server", data_dir], log_path, env=srv_env, cwd=run_dir)
            tcp_err = wait_for_tcp("127.0.0.1", 9000, proc=proc, timeout=30.0)
            if tcp_err:
                return _unmeasured(plat, "RustFS", "release-binary", f"server failed: {tcp_err} ({tail_file(log_path)})")
            http_err = wait_for_http_accepting("http://127.0.0.1:9000/", timeout=20.0)
            if http_err:
                return _unmeasured(plat, "RustFS", "release-binary", f"http not accepting: {http_err} ({tail_file(log_path)})")
            results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "mb", "s3://quickstart-bkt"], env=cli_env, cwd=run_dir))
            results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "cp", "hello.txt", "s3://quickstart-bkt/hello.txt"], env=cli_env, cwd=run_dir))
            results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "cp", "s3://quickstart-bkt/hello.txt", "hello.out"], env=cli_env, cwd=run_dir))
            elapsed = time.monotonic() - t0
            total_errors += count_errors_before_success(results)
            if any(r.returncode != 0 for r in results):
                return _unmeasured(plat, "RustFS", "release-binary", f"command failed: {[r.stderr for r in results if r.returncode != 0]}")
            with open(hello_out, "rb") as fh:
                ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
            if not ok_bytes:
                return _unmeasured(plat, "RustFS", "release-binary", byte_detail)
            samples.append(elapsed)
        finally:
            stop_process(proc)
            shutil.rmtree(run_dir, ignore_errors=True)

    note = f"RustFS {RUSTFS_TAG}"
    if plat == "windows":
        note += " (RustFS docs: Windows is for development/evaluation only, not production)"
    return _measured_cell(
        plat,
        "RustFS",
        "release-binary",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=dl_bytes,
        copied_from_docs="yes",
        docs_diff="",
        notes=note,
    )


def _run_rustfs_container(plat: str, work_dir: str, runs: int) -> CellResult:
    ok_docker, reason = _docker_os_type()
    if not ok_docker:
        return _unmeasured(plat, "RustFS", "container", reason)
    docker_bin = shutil.which("docker") or "docker"
    image = f"rustfs/rustfs:{RUSTFS_TAG}"
    pull_res = run_cmd([docker_bin, "pull", image], timeout=600.0)
    if pull_res.returncode != 0:
        image = "rustfs/rustfs:latest"
        pull_res = run_cmd([docker_bin, "pull", image], timeout=600.0)
        if pull_res.returncode != 0:
            return _unmeasured(plat, "RustFS", "container", f"docker pull failed: {pull_res.stderr}")
    image_size = _docker_image_size_bytes(image)

    docs_cmds = [
        f"docker run -d --name rustfs -p 9000:9000 -p 9001:9001 -v rustfs-data:/data -e RUSTFS_ACCESS_KEY=my-access-key -e RUSTFS_SECRET_KEY=my-secret-key {image} /data",
        "aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://quickstart-bkt",
        "aws --endpoint-url http://127.0.0.1:9000 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
        "aws --endpoint-url http://127.0.0.1:9000 s3 cp s3://quickstart-bkt/hello.txt hello.out",
    ]

    samples: List[float] = []
    total_errors = 0
    for idx in range(runs):
        wait_for_port_free("127.0.0.1", 9000)
        _docker_rm_container_and_volume("rustfs", "rustfs-data")
        run_dir = tempfile.mkdtemp(prefix=f"rustfs_ctr_r{idx}_", dir=work_dir)
        try:
            hello_in = os.path.join(run_dir, "hello.txt")
            hello_out = os.path.join(run_dir, "hello.out")
            payload = make_1kib_payload(hello_in)
            cli_env = dict(os.environ, AWS_ACCESS_KEY_ID="my-access-key", AWS_SECRET_ACCESS_KEY="my-secret-key", AWS_DEFAULT_REGION="us-east-1")
            results: List[CommandResult] = []
            t0 = time.monotonic()
            run_res = run_cmd(
                [
                    docker_bin,
                    "run",
                    "-d",
                    "--name",
                    "rustfs",
                    "-p",
                    "9000:9000",
                    "-p",
                    "9001:9001",
                    "-v",
                    "rustfs-data:/data",
                    "-e",
                    "RUSTFS_ACCESS_KEY=my-access-key",
                    "-e",
                    "RUSTFS_SECRET_KEY=my-secret-key",
                    image,
                    "/data",
                ],
                cwd=run_dir,
            )
            results.append(run_res)
            if run_res.returncode != 0:
                return _unmeasured(plat, "RustFS", "container", f"docker run failed: {run_res.stderr}")
            tcp_err = wait_for_tcp("127.0.0.1", 9000, timeout=30.0)
            if tcp_err:
                return _unmeasured(plat, "RustFS", "container", tcp_err)
            http_err = wait_for_http_accepting("http://127.0.0.1:9000/", timeout=20.0)
            if http_err:
                return _unmeasured(plat, "RustFS", "container", f"http not accepting: {http_err}")
            results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "mb", "s3://quickstart-bkt"], env=cli_env, cwd=run_dir))
            results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "cp", "hello.txt", "s3://quickstart-bkt/hello.txt"], env=cli_env, cwd=run_dir))
            results.append(aws_cmd("http://127.0.0.1:9000", ["s3", "cp", "s3://quickstart-bkt/hello.txt", "hello.out"], env=cli_env, cwd=run_dir))
            elapsed = time.monotonic() - t0
            total_errors += count_errors_before_success(results)
            if any(r.returncode != 0 for r in results):
                return _unmeasured(plat, "RustFS", "container", f"command failed: {[r.stderr for r in results if r.returncode != 0]}")
            with open(hello_out, "rb") as fh:
                ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
            if not ok_bytes:
                return _unmeasured(plat, "RustFS", "container", byte_detail)
            samples.append(elapsed)
        finally:
            _docker_rm_container_and_volume("rustfs", "rustfs-data")
            shutil.rmtree(run_dir, ignore_errors=True)

    return _measured_cell(
        plat,
        "RustFS",
        "container",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=image_size,
        copied_from_docs="yes",
        docs_diff="",
        notes=f"Image {image}",
    )


def _fetch_seaweedfs_bin(plat: str, work_dir: str) -> Tuple[str, int]:
    dest_dir = os.path.join(work_dir, "downloads", "seaweedfs")
    os.makedirs(dest_dir, exist_ok=True)
    exe = "weed.exe" if plat == "windows" else "weed"
    bin_path = os.path.join(dest_dir, exe)
    meta_path = os.path.join(dest_dir, "size.txt")
    if os.path.isfile(bin_path) and os.path.isfile(meta_path):
        return bin_path, int(open(meta_path, encoding="utf-8").read().strip())
    rel = _github_release("seaweedfs/seaweedfs", SEAWEEDFS_TAG)
    assets = {a["name"]: a["browser_download_url"] for a in rel.get("assets", [])}
    want = "windows_amd64.zip" if plat == "windows" else "linux_amd64.tar.gz"
    if want not in assets:
        raise RuntimeError(f"SeaweedFS {SEAWEEDFS_TAG} {want} not found")
    data = _http_get_bytes(assets[want], timeout=600)
    if want.endswith(".zip"):
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            inner = [n for n in z.namelist() if os.path.basename(n) == exe]
            if not inner:
                raise RuntimeError(f"{want} holds no {exe}")
            with z.open(inner[0]) as src, open(bin_path, "wb") as dst:
                dst.write(src.read())
    else:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tf:
            extracted = None
            for m in tf.getmembers():
                if m.isfile() and os.path.basename(m.name) == exe:
                    fobj = tf.extractfile(m)
                    if fobj is not None:
                        extracted = fobj.read()
                    break
            if extracted is None:
                raise RuntimeError(f"{want} holds no {exe}")
            with open(bin_path, "wb") as dst:
                dst.write(extracted)
    if plat != "windows":
        os.chmod(bin_path, 0o755)
    with open(meta_path, "w", encoding="utf-8") as fh:
        fh.write(str(len(data)))
    return bin_path, len(data)


def _run_seaweedfs_release_binary(plat: str, work_dir: str, runs: int) -> CellResult:
    try:
        bin_path, dl_bytes = _fetch_seaweedfs_bin(plat, work_dir)
    except Exception as e:  # noqa: BLE001
        return _unmeasured(plat, "SeaweedFS", "release-binary", f"download failed: {e}")

    if plat == "linux":
        docs_cmds = [
            "AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=secret S3_BUCKET=quickstart-bkt ./weed mini -dir=./data",
            "aws --endpoint-url http://localhost:8333 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
            "aws --endpoint-url http://localhost:8333 s3 cp s3://quickstart-bkt/hello.txt hello.out",
        ]
    else:
        docs_cmds = [
            '$env:AWS_ACCESS_KEY_ID="admin"; $env:AWS_SECRET_ACCESS_KEY="secret"; $env:S3_BUCKET="quickstart-bkt"; .\\weed.exe mini -dir=.\\data',
            "aws --endpoint-url http://localhost:8333 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
            "aws --endpoint-url http://localhost:8333 s3 cp s3://quickstart-bkt/hello.txt hello.out",
        ]

    samples: List[float] = []
    total_errors = 0
    for idx in range(runs):
        wait_for_port_free("127.0.0.1", 8333)
        wait_for_port_free("127.0.0.1", 9333)
        run_dir = tempfile.mkdtemp(prefix=f"seaweed_bin_r{idx}_", dir=work_dir)
        log_path = os.path.join(run_dir, "weed.log")
        proc: Optional[subprocess.Popen] = None
        try:
            data_dir = os.path.join(run_dir, "data")
            os.makedirs(data_dir, exist_ok=True)
            hello_in = os.path.join(run_dir, "hello.txt")
            hello_out = os.path.join(run_dir, "hello.out")
            payload = make_1kib_payload(hello_in)

            env = dict(
                os.environ,
                AWS_ACCESS_KEY_ID="admin",
                AWS_SECRET_ACCESS_KEY="secret",
                AWS_DEFAULT_REGION="us-east-1",
                S3_BUCKET="quickstart-bkt",
            )
            results: List[CommandResult] = []
            t0 = time.monotonic()
            proc = spawn_logged([bin_path, "mini", f"-dir={data_dir}"], log_path, env=env, cwd=run_dir)
            tcp_err = wait_for_tcp("127.0.0.1", 8333, proc=proc, timeout=30.0)
            if tcp_err:
                return _unmeasured(plat, "SeaweedFS", "release-binary", f"server failed: {tcp_err} ({tail_file(log_path)})")
            http_err = wait_for_http_accepting("http://127.0.0.1:8333/", timeout=20.0)
            if http_err:
                return _unmeasured(plat, "SeaweedFS", "release-binary", f"http not accepting: {http_err} ({tail_file(log_path)})")
            results.append(aws_cmd("http://localhost:8333", ["s3", "cp", "hello.txt", "s3://quickstart-bkt/hello.txt"], env=env, cwd=run_dir))
            results.append(aws_cmd("http://localhost:8333", ["s3", "cp", "s3://quickstart-bkt/hello.txt", "hello.out"], env=env, cwd=run_dir))
            elapsed = time.monotonic() - t0
            total_errors += count_errors_before_success(results)
            if any(r.returncode != 0 for r in results):
                return _unmeasured(plat, "SeaweedFS", "release-binary", f"command failed: {[r.stderr for r in results if r.returncode != 0]}")
            with open(hello_out, "rb") as fh:
                ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
            if not ok_bytes:
                return _unmeasured(plat, "SeaweedFS", "release-binary", byte_detail)
            samples.append(elapsed)
        finally:
            stop_process(proc)
            shutil.rmtree(run_dir, ignore_errors=True)

    return _measured_cell(
        plat,
        "SeaweedFS",
        "release-binary",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=dl_bytes,
        copied_from_docs="yes",
        docs_diff="",
        notes=f"SeaweedFS {SEAWEEDFS_TAG} (`weed mini` pre-creates S3_BUCKET)",
    )


def _run_seaweedfs_container(plat: str, work_dir: str, runs: int) -> CellResult:
    ok_docker, reason = _docker_os_type()
    if not ok_docker:
        return _unmeasured(plat, "SeaweedFS", "container", reason)
    docker_bin = shutil.which("docker") or "docker"
    image = f"chrislusf/seaweedfs:{SEAWEEDFS_TAG}"
    pull_res = run_cmd([docker_bin, "pull", image], timeout=600.0)
    if pull_res.returncode != 0:
        image = "chrislusf/seaweedfs:latest"
        pull_res = run_cmd([docker_bin, "pull", image], timeout=600.0)
        if pull_res.returncode != 0:
            return _unmeasured(plat, "SeaweedFS", "container", f"docker pull failed: {pull_res.stderr}")
    image_size = _docker_image_size_bytes(image)

    docs_cmds = [
        f"docker run -d --name seaweedfs-mini -p 8333:8333 -v weed-data:/data -e AWS_ACCESS_KEY_ID=admin -e AWS_SECRET_ACCESS_KEY=secret -e S3_BUCKET=quickstart-bkt {image} mini -dir=/data",
        "aws --endpoint-url http://localhost:8333 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
        "aws --endpoint-url http://localhost:8333 s3 cp s3://quickstart-bkt/hello.txt hello.out",
    ]

    samples: List[float] = []
    total_errors = 0
    for idx in range(runs):
        wait_for_port_free("127.0.0.1", 8333)
        _docker_rm_container_and_volume("seaweedfs-mini", "weed-data")
        run_dir = tempfile.mkdtemp(prefix=f"seaweed_ctr_r{idx}_", dir=work_dir)
        try:
            hello_in = os.path.join(run_dir, "hello.txt")
            hello_out = os.path.join(run_dir, "hello.out")
            payload = make_1kib_payload(hello_in)
            cli_env = dict(os.environ, AWS_ACCESS_KEY_ID="admin", AWS_SECRET_ACCESS_KEY="secret", AWS_DEFAULT_REGION="us-east-1")
            results: List[CommandResult] = []
            t0 = time.monotonic()
            run_res = run_cmd(
                [
                    docker_bin,
                    "run",
                    "-d",
                    "--name",
                    "seaweedfs-mini",
                    "-p",
                    "8333:8333",
                    "-v",
                    "weed-data:/data",
                    "-e",
                    "AWS_ACCESS_KEY_ID=admin",
                    "-e",
                    "AWS_SECRET_ACCESS_KEY=secret",
                    "-e",
                    "S3_BUCKET=quickstart-bkt",
                    image,
                    "mini",
                    "-dir=/data",
                ],
                cwd=run_dir,
            )
            results.append(run_res)
            if run_res.returncode != 0:
                return _unmeasured(plat, "SeaweedFS", "container", f"docker run failed: {run_res.stderr}")
            tcp_err = wait_for_tcp("127.0.0.1", 8333, timeout=30.0)
            if tcp_err:
                return _unmeasured(plat, "SeaweedFS", "container", tcp_err)
            http_err = wait_for_http_accepting("http://127.0.0.1:8333/", timeout=20.0)
            if http_err:
                return _unmeasured(plat, "SeaweedFS", "container", f"http not accepting: {http_err}")
            results.append(aws_cmd("http://localhost:8333", ["s3", "cp", "hello.txt", "s3://quickstart-bkt/hello.txt"], env=cli_env, cwd=run_dir))
            results.append(aws_cmd("http://localhost:8333", ["s3", "cp", "s3://quickstart-bkt/hello.txt", "hello.out"], env=cli_env, cwd=run_dir))
            elapsed = time.monotonic() - t0
            total_errors += count_errors_before_success(results)
            if any(r.returncode != 0 for r in results):
                return _unmeasured(plat, "SeaweedFS", "container", f"command failed: {[r.stderr for r in results if r.returncode != 0]}")
            with open(hello_out, "rb") as fh:
                ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
            if not ok_bytes:
                return _unmeasured(plat, "SeaweedFS", "container", byte_detail)
            samples.append(elapsed)
        finally:
            _docker_rm_container_and_volume("seaweedfs-mini", "weed-data")
            shutil.rmtree(run_dir, ignore_errors=True)

    return _measured_cell(
        plat,
        "SeaweedFS",
        "container",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=image_size,
        copied_from_docs="yes",
        docs_diff="",
        notes=f"Image {image}",
    )


def _run_seaweedfs_install_script(plat: str, work_dir: str, runs: int) -> CellResult:
    if plat != "linux":
        return _unmeasured(plat, "SeaweedFS", "install-script", "SeaweedFS install.sh is Linux/macOS bash-only (no Windows install script)")

    docs_cmds = [
        "curl -fsSL https://raw.githubusercontent.com/seaweedfs/seaweedfs/master/install.sh | bash",
        "AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=secret S3_BUCKET=quickstart-bkt weed mini -dir=./data",
        "aws --endpoint-url http://localhost:8333 s3 cp hello.txt s3://quickstart-bkt/hello.txt",
        "aws --endpoint-url http://localhost:8333 s3 cp s3://quickstart-bkt/hello.txt hello.out",
    ]
    exec_cmds = [
        f"curl -fsSL https://raw.githubusercontent.com/seaweedfs/seaweedfs/master/install.sh | bash -s -- --dir <tmp> --version {SEAWEEDFS_TAG}",
        *docs_cmds[1:],
    ]
    copied, diff = compare_docs_commands(docs_cmds, exec_cmds)

    samples: List[float] = []
    total_errors = 0
    dl_bytes: Optional[int] = None
    for idx in range(runs):
        wait_for_port_free("127.0.0.1", 8333)
        wait_for_port_free("127.0.0.1", 9333)
        run_dir = tempfile.mkdtemp(prefix=f"seaweed_inst_r{idx}_", dir=work_dir)
        log_path = os.path.join(run_dir, "weed.log")
        proc: Optional[subprocess.Popen] = None
        try:
            inst_dir = os.path.join(run_dir, "bin")
            data_dir = os.path.join(run_dir, "data")
            os.makedirs(inst_dir, exist_ok=True)
            os.makedirs(data_dir, exist_ok=True)
            hello_in = os.path.join(run_dir, "hello.txt")
            hello_out = os.path.join(run_dir, "hello.out")
            payload = make_1kib_payload(hello_in)

            env = dict(
                os.environ,
                AWS_ACCESS_KEY_ID="admin",
                AWS_SECRET_ACCESS_KEY="secret",
                AWS_DEFAULT_REGION="us-east-1",
                S3_BUCKET="quickstart-bkt",
            )
            results: List[CommandResult] = []
            t0 = time.monotonic()
            script_cmd = (
                "curl -fsSL https://raw.githubusercontent.com/seaweedfs/seaweedfs/master/install.sh "
                f"| bash -s -- --dir '{inst_dir}' --version '{SEAWEEDFS_TAG}'"
            )
            res_inst = run_cmd(["bash", "-c", script_cmd], env=env, cwd=run_dir, timeout=300.0)
            results.append(res_inst)
            weed_bin = os.path.join(inst_dir, "weed")
            if res_inst.returncode != 0 or not os.path.isfile(weed_bin):
                return _unmeasured(plat, "SeaweedFS", "install-script", f"install.sh failed: {res_inst.stderr or res_inst.stdout}")
            dl_bytes = os.path.getsize(weed_bin)

            proc = spawn_logged([weed_bin, "mini", f"-dir={data_dir}"], log_path, env=env, cwd=run_dir)
            tcp_err = wait_for_tcp("127.0.0.1", 8333, proc=proc, timeout=30.0)
            if tcp_err:
                return _unmeasured(plat, "SeaweedFS", "install-script", f"server failed: {tcp_err} ({tail_file(log_path)})")
            http_err = wait_for_http_accepting("http://127.0.0.1:8333/", timeout=20.0)
            if http_err:
                return _unmeasured(plat, "SeaweedFS", "install-script", f"http not accepting: {http_err} ({tail_file(log_path)})")
            results.append(aws_cmd("http://localhost:8333", ["s3", "cp", "hello.txt", "s3://quickstart-bkt/hello.txt"], env=env, cwd=run_dir))
            results.append(aws_cmd("http://localhost:8333", ["s3", "cp", "s3://quickstart-bkt/hello.txt", "hello.out"], env=env, cwd=run_dir))
            elapsed = time.monotonic() - t0
            total_errors += count_errors_before_success(results)
            if any(r.returncode != 0 for r in results):
                return _unmeasured(plat, "SeaweedFS", "install-script", f"command failed: {[r.stderr for r in results if r.returncode != 0]}")
            with open(hello_out, "rb") as fh:
                ok_bytes, byte_detail = verify_object_bytes(payload, fh.read())
            if not ok_bytes:
                return _unmeasured(plat, "SeaweedFS", "install-script", byte_detail)
            samples.append(elapsed)
        finally:
            stop_process(proc)
            shutil.rmtree(run_dir, ignore_errors=True)

    return _measured_cell(
        plat,
        "SeaweedFS",
        "install-script",
        samples,
        command_count=len(docs_cmds),
        errors_before_success=total_errors,
        download_bytes=dl_bytes,
        copied_from_docs=copied,
        docs_diff=diff,
        notes=f"SeaweedFS {SEAWEEDFS_TAG} install.sh with --dir isolation (installed binary bytes reported)",
    )


def evaluate_hypotheses(cells: Sequence[CellResult]) -> List[HypothesisVerdict]:
    """Accept or reject H1, H2, H3 directly from the measured/unmeasured cell rows."""
    by_key = {(c.platform, c.store, c.install_path): c for c in cells}

    # H1: AwanFS's release binary path reaches the first object in fewer commands than any baseline's binary path.
    h1_platforms = sorted({c.platform for c in cells if c.install_path == "release-binary"})
    h1_failures: List[str] = []
    h1_notes: List[str] = []
    for plat in h1_platforms:
        aw = by_key.get((plat, "AwanFS", "release-binary"))
        if not aw or aw.status != "measured" or aw.command_count is None:
            h1_failures.append(f"{plat}: AwanFS release-binary {aw.status if aw else 'missing'}")
            continue
        for base_store in ("Garage", "RustFS", "SeaweedFS"):
            bc = by_key.get((plat, base_store, "release-binary"))
            if not bc or bc.status != "measured" or bc.command_count is None:
                continue
            h1_notes.append(f"{plat} {base_store}={bc.command_count}")
            if bc.command_count <= aw.command_count:
                h1_failures.append(f"{plat}: {base_store} took {bc.command_count} commands vs AwanFS {aw.command_count}")
    if h1_failures:
        h1 = HypothesisVerdict(
            "H1",
            "AwanFS's release binary path reaches the first object in fewer commands than any baseline's binary path (one binary, no config file).",
            "REJECTED",
            "; ".join(h1_failures),
        )
    elif h1_notes:
        h1 = HypothesisVerdict(
            "H1",
            "AwanFS's release binary path reaches the first object in fewer commands than any baseline's binary path (one binary, no config file).",
            "ACCEPTED",
            f"AwanFS strictly fewer on all measured platforms ({', '.join(h1_notes)})",
        )
    else:
        h1 = HypothesisVerdict(
            "H1",
            "AwanFS's release binary path reaches the first object in fewer commands than any baseline's binary path (one binary, no config file).",
            "REJECTED",
            "No measured baseline release-binary rows to compare against",
        )

    # H2: AwanFS's container path has zero errors before success on both platforms.
    h2_parts: List[str] = []
    h2_ok = True
    for plat in ("linux", "windows"):
        c = by_key.get((plat, "AwanFS", "container"))
        if not c:
            h2_ok = False
            h2_parts.append(f"{plat}: missing")
        elif c.status != "measured":
            h2_ok = False
            h2_parts.append(f"{plat}: {c.status}")
        elif (c.errors_before_success or 0) != 0:
            h2_ok = False
            h2_parts.append(f"{plat}: errors_before_success={c.errors_before_success}")
        else:
            h2_parts.append(f"{plat}: errors_before_success=0")
    h2 = HypothesisVerdict(
        "H2",
        "AwanFS's container path has zero errors before success on both platforms.",
        "ACCEPTED" if h2_ok else "REJECTED",
        "; ".join(h2_parts),
    )

    # H3: AwanFS's Windows binary path works with the docs' commands unchanged.
    win_aw = by_key.get(("windows", "AwanFS", "release-binary"))
    if (
        win_aw
        and win_aw.status == "measured"
        and (win_aw.errors_before_success or 0) == 0
        and win_aw.copied_from_docs == "yes"
    ):
        h3 = HypothesisVerdict(
            "H3",
            "AwanFS's Windows binary path works with the docs' commands unchanged (no baseline documents Windows for production).",
            "ACCEPTED",
            f"windows AwanFS release-binary measured with copied_from_docs=yes, errors_before_success=0 (median {win_aw.median_s:.3f}s)",
        )
    else:
        reason = (
            f"windows AwanFS release-binary status={win_aw.status}, copied_from_docs={win_aw.copied_from_docs}, errors_before_success={win_aw.errors_before_success}"
            if win_aw
            else "windows AwanFS release-binary missing"
        )
        h3 = HypothesisVerdict(
            "H3",
            "AwanFS's Windows binary path works with the docs' commands unchanged (no baseline documents Windows for production).",
            "REJECTED",
            reason,
        )

    return [h1, h2, h3]


def _fmt_num(val: Optional[float], fmt: str = "{:.3f}") -> str:
    return fmt.format(val) if val is not None else "-"


def _fmt_int(val: Optional[int]) -> str:
    return str(val) if val is not None else "-"


def render_markdown(
    command_line: str,
    cells: Sequence[CellResult],
    hypotheses: Sequence[HypothesisVerdict],
    machine_info: Sequence[str],
) -> str:
    lines: List[str] = [
        f"Command: `{command_line}`",
        "",
        "# DX Measurement: Time to First Object and Errors Before Success (#673)",
        "",
        "## Environment",
    ]
    for info in machine_info:
        lines.append(f"- {info}")
    lines.extend([
        "",
        "## Results",
        "",
        "| Platform | Store | Install Path | Runs | Median TTFO (s) | P95 TTFO (s) | Commands | Errors Before Success | Download Bytes | Copied From Docs | Status / Notes |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---|---|",
    ])
    for c in cells:
        status_note = c.status if c.status != "measured" else (c.notes or "measured")
        clean_note = re.sub(r"\s+", " ", status_note).strip().replace("|", "\\|")
        lines.append(
            f"| {c.platform} | {c.store} | {c.install_path} | {c.runs} | "
            f"{_fmt_num(c.median_s)} | {_fmt_num(c.p95_s)} | {_fmt_int(c.command_count)} | "
            f"{_fmt_int(c.errors_before_success)} | {_fmt_int(c.download_bytes)} | "
            f"{c.copied_from_docs} | {clean_note} |"
        )

    lines.extend(["", "## Hypothesis Verdicts", ""])
    for h in hypotheses:
        lines.append(f"- **{h.hypothesis}: {h.verdict}** — {h.statement}")
        lines.append(f"  - Evidence: {h.evidence}")

    diffs = [c for c in cells if c.copied_from_docs == "no" and c.docs_diff]
    if diffs:
        lines.extend(["", "## Docs Diffs (`copied_from_docs=no`)", ""])
        for c in diffs:
            lines.append(f"### {c.platform} / {c.store} / {c.install_path}")
            lines.append("```diff")
            lines.append(c.docs_diff)
            lines.append("```")

    lines.extend(["", "## Documented Quick-Start Sources", ""])
    seen_urls = set()
    for c in cells:
        key = (c.store, c.install_path, c.docs_url)
        if c.docs_url and key not in seen_urls:
            seen_urls.add(key)
            lines.append(f"- **{c.store} ({c.install_path})**: {c.docs_url} (accessed {c.access_date})")

    lines.append("")
    return "\n".join(lines)


def serialize_report(command_line: str, cells: Sequence[CellResult], machine_info: Sequence[str]) -> dict:
    return {
        "command": command_line,
        "machine_info": list(machine_info),
        "cells": [dataclasses.asdict(c) for c in cells],
    }


def deserialize_cells(raw_cells: Sequence[dict]) -> List[CellResult]:
    return [CellResult(**c) for c in raw_cells]


def run_platform_suite(
    work_dir: str,
    runs: int,
    awanfs_bin: Optional[str],
    awanfs_musl_bin: Optional[str],
) -> List[CellResult]:
    plat = current_platform()
    os.makedirs(work_dir, exist_ok=True)
    cells: List[CellResult] = []

    # AwanFS
    cells.append(_run_awanfs_release_binary(plat, work_dir, runs, awanfs_bin))
    cells.append(_run_awanfs_container(plat, work_dir, runs))
    cells.append(_run_awanfs_install_script(plat, work_dir, runs, awanfs_musl_bin, awanfs_bin))
    if plat == "linux":
        cells.append(_unmeasured(plat, "AwanFS", "package", "no GitHub release published yet (and README.md package quickstart uses interactive sudoedit + systemd)"))
    else:
        cells.append(_unmeasured(plat, "AwanFS", "package", "AwanFS .deb/.rpm packages are Linux-only"))

    # Garage
    cells.append(_run_garage_release_binary(plat, work_dir, runs))
    cells.append(_run_garage_container(plat, work_dir, runs))
    cells.append(_unmeasured(plat, "Garage", "install-script", "Garage docs provide no install script (manual binary download only)"))
    cells.append(_unmeasured(plat, "Garage", "package", "Garage official quick start has no .deb/.rpm package"))

    # RustFS
    cells.append(_run_rustfs_release_binary(plat, work_dir, runs))
    cells.append(_run_rustfs_container(plat, work_dir, runs))
    if plat == "linux":
        cells.append(_unmeasured(plat, "RustFS", "install-script", "RustFS install_rustfs.sh quick start configures systemd and requires manual sudo nano /etc/default/rustfs edit"))
        cells.append(_unmeasured(plat, "RustFS", "package", "RustFS .deb quick start requires systemd and manual sudo nano /etc/default/rustfs edit"))
    else:
        cells.append(_unmeasured(plat, "RustFS", "install-script", "RustFS has no Windows install script (GUI launcher or manual zip download)"))
        cells.append(_unmeasured(plat, "RustFS", "package", "RustFS .deb/.rpm packages are Linux-only"))

    # SeaweedFS
    cells.append(_run_seaweedfs_release_binary(plat, work_dir, runs))
    cells.append(_run_seaweedfs_container(plat, work_dir, runs))
    cells.append(_run_seaweedfs_install_script(plat, work_dir, runs))
    cells.append(_unmeasured(plat, "SeaweedFS", "package", "SeaweedFS provides no official .deb/.rpm package"))

    return cells


def _ensure_parent(path: str) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--runs", type=int, default=DEFAULT_RUNS, help="Runs per measurable cell (default: 5)")
    ap.add_argument("--work-dir", default=default_work_dir(), help="Isolated work directory (default: under RUNNER_TEMP)")
    ap.add_argument("--awanfs-bin", default=None, help="Path to built AwanFS release binary")
    ap.add_argument("--awanfs-musl-bin", default=None, help="Path to built AwanFS x86_64-unknown-linux-musl binary")
    ap.add_argument("--output", default=None, help="Markdown output path")
    ap.add_argument("--json-out", default=None, help="JSON output path")
    ap.add_argument("--combine", action="store_true", help="Combine multiple --input-json files into one Markdown report")
    ap.add_argument("--input-json", nargs="*", default=[], help="Input JSON files for --combine")
    ap.add_argument("--command-note", default=None, help="Command line string to place at top of combined Markdown")
    args = ap.parse_args(argv)

    if args.combine:
        all_cells: List[CellResult] = []
        machine_info: List[str] = []
        cmds: List[str] = []
        for jpath in args.input_json:
            with open(jpath, encoding="utf-8") as fh:
                data = json.load(fh)
            if data.get("command"):
                cmds.append(data["command"])
            machine_info.extend(data.get("machine_info") or [])
            all_cells.extend(deserialize_cells(data.get("cells") or []))
        cmd_str = args.command_note or (" ; ".join(cmds) if cmds else "python3 benchmarks/dx_first_object.py --combine")
        verdicts = evaluate_hypotheses(all_cells)
        md = render_markdown(cmd_str, all_cells, verdicts, machine_info)
        if args.output:
            _ensure_parent(args.output)
            with open(args.output, "w", encoding="utf-8") as fh:
                fh.write(md)
        else:
            print(md)
        return 0

    plat = current_platform()
    machine_info = [f"{plat}: {platform.platform()} ({platform.machine()})"]
    cmd_str = args.command_note or f"python3 benchmarks/dx_first_object.py --runs {args.runs}"
    cells = run_platform_suite(args.work_dir, args.runs, args.awanfs_bin, args.awanfs_musl_bin)
    verdicts = evaluate_hypotheses(cells)

    if args.json_out:
        _ensure_parent(args.json_out)
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(serialize_report(cmd_str, cells, machine_info), fh, indent=2)

    md = render_markdown(cmd_str, cells, verdicts, machine_info)
    if args.output:
        _ensure_parent(args.output)
        with open(args.output, "w", encoding="utf-8") as fh:
            fh.write(md)
    else:
        print(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())

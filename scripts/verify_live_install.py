"""End-to-end live install DX smoke test across distribution channels (#730).

Verifies AwanFS installation DX from:
- crates-io (`cargo install awanfs`)
- install-script (`install.sh` / `install.ps1` from GitHub Releases, or FakeReleaseServer with --allow-mock-release)
- package (`.deb` / `.rpm` from GitHub Releases on Linux)
- ghcr (`docker pull ghcr.io/iskandarnorazli/awanfs:latest` on Linux Docker runtimes)

For every runnable channel, checks `awanfs --version`, starts the server against a temp
`--data-dir`, verifies `awanfs status --url ... --json`, PUTs and GETs a 1 KiB object with
byte-for-byte comparison, and records install duration, download size, command count, and
errors before success.

Usage:
    python3 scripts/verify_live_install.py --output "$RUNNER_TEMP/live-install-dx.md"
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import hashlib
import hmac
import http.server
import json
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from typing import Dict, List, Optional, Sequence, Tuple

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHANNELS: Tuple[str, ...] = ("crates-io", "install-script", "package", "ghcr")
DEFAULT_REPO = "iskandarnorazli/Awanfs"
DEFAULT_CRATE = "awanfs"
DEFAULT_IMAGE = "ghcr.io/iskandarnorazli/awanfs:latest"
OBJECT_SIZE_BYTES = 1024
USER_AGENT = "Awanfs-live-install-dx-smoke"

ACCESS_KEY = "livedxsmokeaccess"
SECRET_KEY = "livedxsmokesecret0123456789abcdef"
REGION = "us-east-1"


class VerificationError(Exception):
    """Raised when parsing, checksum verification, or smoke validation fails."""


@dataclasses.dataclass
class CommandResult:
    command: str
    returncode: int
    stdout: str
    stderr: str
    http_status: Optional[int] = None


@dataclasses.dataclass
class ChannelResult:
    channel: str
    platform: str
    arch: str
    status: str
    version: Optional[str] = None
    install_duration_s: Optional[float] = None
    total_duration_s: Optional[float] = None
    download_bytes: Optional[int] = None
    command_count: Optional[int] = None
    errors_before_success: Optional[int] = None
    notes: str = ""


def current_platform() -> str:
    if sys.platform == "win32":
        return "windows"
    if sys.platform == "darwin":
        return "macos"
    return "linux"


def current_arch() -> str:
    raw = platform.machine().lower()
    if raw in ("x86_64", "amd64"):
        return "x86_64"
    if raw in ("aarch64", "arm64"):
        return "aarch64"
    return raw


def default_work_dir() -> str:
    base = os.environ.get("RUNNER_TEMP") or tempfile.gettempdir()
    return os.path.join(base, "awanfs_live_install_dx")


def _parse_channels(raw: str) -> List[str]:
    items = [part.strip() for part in raw.split(",") if part.strip()]
    if not items:
        raise argparse.ArgumentTypeError("at least one channel must be specified")
    out: List[str] = []
    for item in items:
        if item not in CHANNELS:
            raise argparse.ArgumentTypeError(
                f"unknown channel {item!r}; expected one of {', '.join(CHANNELS)}"
            )
        if item not in out:
            out.append(item)
    return out


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "--channels",
        type=_parse_channels,
        default=list(CHANNELS),
        help="Comma-separated channels to verify (default: all)",
    )
    ap.add_argument("--repo", default=DEFAULT_REPO, help="GitHub repository owner/name")
    ap.add_argument("--crate-name", default=DEFAULT_CRATE, help="crates.io crate name")
    ap.add_argument("--image", default=DEFAULT_IMAGE, help="Container image reference")
    ap.add_argument("--release-tag", default=None, help="Specific GitHub release tag (default: latest)")
    ap.add_argument("--work-dir", default=default_work_dir(), help="Temp working directory")
    ap.add_argument("--awanfs-bin", default=None, help="Local awanfs binary for --allow-mock-release")
    ap.add_argument(
        "--mock",
        action="store_true",
        help="Offline/mock mode: skip live GitHub/registry network probes and use FakeReleaseServer for install-script",
    )
    ap.add_argument(
        "--allow-mock-release",
        action="store_true",
        help="Allow FakeReleaseServer fallback for install-script when no GitHub release exists yet",
    )
    ap.add_argument(
        "--require-published",
        action="store_true",
        help="Fail instead of recording 'not measured' when a channel has no published release yet",
    )
    ap.add_argument(
        "--tamper-checksum",
        action="store_true",
        help="Negative control: tamper with downloaded binary bytes to verify checksum rejection fails non-zero",
    )
    ap.add_argument(
        "--broken-url",
        default=None,
        help="Negative control: override release base URL with a broken URL to verify non-zero failure",
    )
    ap.add_argument("--output", default=None, help="Markdown report output path")
    ap.add_argument("--json-out", default=None, help="JSON report output path")
    ap.add_argument("--command-note", default=None, help="Command line string shown at top of report")
    return ap.parse_args(argv)


def parse_crates_io_response(payload: dict) -> dict:
    crate = payload.get("crate") or {}
    version = crate.get("max_stable_version") or crate.get("max_version")
    versions = payload.get("versions") or []
    if not version and versions:
        version = versions[0].get("num")
    if not version:
        raise VerificationError("crates.io response missing crate version")
    matched = next((v for v in versions if v.get("num") == version), versions[0] if versions else {})
    return {
        "version": str(version),
        "crate_size": matched.get("crate_size"),
        "dl_path": matched.get("dl_path") or f"/api/v1/crates/{crate.get('id', DEFAULT_CRATE)}/{version}/download",
    }


def parse_github_release_response(payload: dict) -> dict:
    tag = payload.get("tag_name")
    if not tag:
        raise VerificationError("GitHub release response missing tag_name")
    assets: Dict[str, dict] = {}
    for asset in payload.get("assets") or []:
        name = asset.get("name")
        if name:
            assets[name] = asset
    return {
        "tag_name": str(tag),
        "version": str(tag).lstrip("v"),
        "assets": assets,
    }


def parse_sha256_text(text: str) -> str:
    tokens = text.strip().split()
    if not tokens:
        raise VerificationError("empty .sha256 content")
    digest = tokens[0].lower()
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise VerificationError(f"invalid sha256 digest {tokens[0]!r}")
    return digest


def parse_awanfs_version_line(line: str) -> str:
    m = re.match(r"^awanfs (\S+) \(", line.strip())
    if not m:
        raise VerificationError(f"--version printed {line.strip()!r}, expected 'awanfs <version> (...)'")
    return m.group(1)


def parse_status_json(raw: str) -> dict:
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise VerificationError(f"awanfs status --json returned invalid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise VerificationError("awanfs status --json did not return a JSON object")
    if not data.get("live") or not data.get("ready"):
        raise VerificationError(
            f"awanfs status reported not ready (live={data.get('live')}, ready={data.get('ready')}, reason={data.get('reason')})"
        )
    return data


def verify_sha256_bytes(data: bytes, expected_hex: str, label: str) -> str:
    want = expected_hex.strip().lower()
    got = hashlib.sha256(data).hexdigest().lower()
    if got != want:
        raise VerificationError(f"checksum mismatch for {label}: got sha256 {got}, expected {want}")
    return got


def verify_object_bytes(expected: bytes, actual: bytes) -> Tuple[bool, str]:
    if len(expected) != OBJECT_SIZE_BYTES or len(actual) != OBJECT_SIZE_BYTES:
        return (
            False,
            f"byte length mismatch: expected {OBJECT_SIZE_BYTES} (got expected={len(expected)}, actual={len(actual)})",
        )
    if expected != actual:
        return False, "payload byte mismatch between uploaded and downloaded 1 KiB object"
    return True, "1024 bytes matched"


def count_errors_before_success(
    results: Sequence[CommandResult],
    success_index: Optional[int] = None,
) -> int:
    limit = len(results) if success_index is None else min(len(results), success_index + 1)
    errors = 0
    for res in results[:limit]:
        bad_rc = res.returncode != 0
        bad_http = res.http_status is not None and not (200 <= res.http_status < 300)
        if bad_rc or bad_http:
            errors += 1
    return errors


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


def http_get_bytes(url: str, headers: Optional[Dict[str, str]] = None, timeout: int = 120) -> bytes:
    req_headers = {"User-Agent": USER_AGENT}
    if headers:
        req_headers.update(headers)
    req = urllib.request.Request(url, headers=req_headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def http_get_json(url: str, headers: Optional[Dict[str, str]] = None, timeout: int = 30) -> dict:
    raw = http_get_bytes(url, headers=headers, timeout=timeout)
    return json.loads(raw.decode("utf-8"))


def _github_headers() -> Dict[str, str]:
    headers = {"User-Agent": USER_AGENT, "Accept": "application/vnd.github+json"}
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def fetch_github_release(repo: str, release_tag: Optional[str] = None) -> dict:
    if release_tag:
        url = f"https://api.github.com/repos/{repo}/releases/tags/{release_tag}"
    else:
        url = f"https://api.github.com/repos/{repo}/releases/latest"
    return parse_github_release_response(http_get_json(url, headers=_github_headers(), timeout=30))


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def spawn_logged(
    argv: Sequence[str],
    log_path: str,
    env: Optional[Dict[str, str]] = None,
    cwd: Optional[str] = None,
) -> subprocess.Popen:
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


def run_cmd(
    argv: Sequence[str],
    *,
    env: Optional[Dict[str, str]] = None,
    cwd: Optional[str] = None,
    timeout: float = 300.0,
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
        return CommandResult(cmd_str, proc.returncode, proc.stdout, proc.stderr)
    except subprocess.TimeoutExpired as exc:
        return CommandResult(cmd_str, 124, exc.stdout or "", f"timeout after {timeout}s")
    except OSError as exc:
        return CommandResult(cmd_str, 127, "", str(exc))


def powershell_subprocess_env(ps_bin: str, env: Dict[str, str]) -> Dict[str, str]:
    """Strip inherited PSModulePath when invoking Windows PowerShell 5.1 from pwsh."""
    base = os.path.basename(ps_bin).lower()
    if base.startswith("powershell"):
        return {k: v for k, v in env.items() if k.upper() != "PSMODULEPATH"}
    return dict(env)


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def sigv4_authorization(
    method: str,
    path: str,
    query: str,
    headers: Dict[str, str],
    payload_hash: str,
    access_key: str,
    secret_key: str,
    region: str = REGION,
    service: str = "s3",
) -> str:
    lowered = {k.lower(): " ".join(str(v).split()) for k, v in headers.items()}
    names = sorted(lowered)
    amz_date = lowered["x-amz-date"]
    date = amz_date[:8]
    canonical = "\n".join(
        [method, path, query, "".join(f"{n}:{lowered[n]}\n" for n in names), ";".join(names), payload_hash]
    )
    scope = f"{date}/{region}/{service}/aws4_request"
    to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode("utf-8")).hexdigest()]
    )
    key = _hmac(_hmac(_hmac(_hmac(("AWS4" + secret_key).encode("utf-8"), date), region), service), "aws4_request")
    sig = hmac.new(key, to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={';'.join(names)}, Signature={sig}"


def s3_request(method: str, port: int, path: str, body: bytes = b"") -> Tuple[int, bytes]:
    host = f"127.0.0.1:{port}"
    payload_hash = hashlib.sha256(body).hexdigest()
    amz_date = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    headers = {"host": host, "x-amz-date": amz_date, "x-amz-content-sha256": payload_hash}
    auth = sigv4_authorization(method, path, "", headers, payload_hash, ACCESS_KEY, SECRET_KEY)
    req = urllib.request.Request(f"http://{host}{path}", data=body if method == "PUT" else None, method=method)
    for k, v in headers.items():
        if k != "host":
            req.add_header(k, v)
    req.add_header("Authorization", auth)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def wait_for_http_ready(
    url: str,
    proc: Optional[subprocess.Popen] = None,
    timeout: float = 30.0,
) -> Tuple[bool, Optional[int], str]:
    deadline = time.monotonic() + timeout
    last_status: Optional[int] = None
    last_err = ""
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            return False, last_status, f"process exited early with code {proc.returncode}"
        try:
            with urllib.request.urlopen(url, timeout=2.0) as resp:
                last_status = resp.status
                if 200 <= resp.status < 300:
                    return True, resp.status, ""
        except urllib.error.HTTPError as exc:
            last_status = exc.code
            last_err = str(exc)
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)
        time.sleep(0.15)
    return False, last_status, last_err or f"timed out waiting for {url}"


def make_1kib_payload() -> bytes:
    data = (b"awanfs-live-install-dx-1kib-" * 40)[:OBJECT_SIZE_BYTES]
    assert len(data) == OBJECT_SIZE_BYTES
    return data


def _verify_s3_roundtrip(port: int, results: List[CommandResult]) -> None:
    payload = make_1kib_payload()
    st_bkt, body_bkt = s3_request("PUT", port, "/live-dx-smoke")
    results.append(CommandResult("s3 PUT /live-dx-smoke", 0 if st_bkt == 200 else 1, "", body_bkt.decode("utf-8", "replace"), st_bkt))
    if st_bkt != 200:
        raise VerificationError(f"CreateBucket failed with HTTP {st_bkt}: {body_bkt[:200]!r}")

    st_put, body_put = s3_request("PUT", port, "/live-dx-smoke/probe-1kib.bin", payload)
    results.append(CommandResult("s3 PUT /live-dx-smoke/probe-1kib.bin", 0 if st_put == 200 else 1, "", body_put.decode("utf-8", "replace"), st_put))
    if st_put != 200:
        raise VerificationError(f"PutObject failed with HTTP {st_put}: {body_put[:200]!r}")

    st_get, body_get = s3_request("GET", port, "/live-dx-smoke/probe-1kib.bin")
    results.append(CommandResult("s3 GET /live-dx-smoke/probe-1kib.bin", 0 if st_get == 200 else 1, "", "" if st_get == 200 else body_get.decode("utf-8", "replace"), st_get))
    if st_get != 200:
        raise VerificationError(f"GetObject failed with HTTP {st_get}: {body_get[:200]!r}")

    ok_bytes, detail = verify_object_bytes(payload, body_get)
    if not ok_bytes:
        raise VerificationError(detail)


def verify_installed_binary(
    binary_path: str,
    run_dir: str,
    results: List[CommandResult],
    expected_version: Optional[str] = None,
) -> str:
    ver_res = run_cmd([binary_path, "--version"], cwd=run_dir, timeout=30.0)
    results.append(ver_res)
    if ver_res.returncode != 0:
        raise VerificationError(f"--version exited {ver_res.returncode}: {(ver_res.stderr or ver_res.stdout).strip()}")
    first_line = (ver_res.stdout or "").splitlines()[0] if ver_res.stdout else ""
    actual_version = parse_awanfs_version_line(first_line)
    if expected_version and actual_version != expected_version:
        raise VerificationError(f"version mismatch: expected {expected_version}, got {actual_version}")

    port = free_port()
    data_dir = os.path.join(run_dir, "data")
    log_path = os.path.join(run_dir, "server.log")
    os.makedirs(data_dir, exist_ok=True)
    srv_env = dict(os.environ, AWANFS_ACCESS_KEY=ACCESS_KEY, AWANFS_SECRET_KEY=SECRET_KEY)
    for k in ("AWANFS_ALLOW_ANONYMOUS", "AWANFS_CONFIG", "AWANFS_PROFILE"):
        srv_env.pop(k, None)

    proc: Optional[subprocess.Popen] = None
    try:
        proc = spawn_logged(
            [binary_path, "--port", str(port), "--data-dir", data_dir],
            log_path,
            env=srv_env,
            cwd=run_dir,
        )
        ok_ready, status_ready, err_ready = wait_for_http_ready(
            f"http://127.0.0.1:{port}/_awanfs/health/ready",
            proc=proc,
            timeout=30.0,
        )
        results.append(CommandResult("health/ready", 0 if ok_ready else 1, "", err_ready, status_ready))
        if not ok_ready:
            raise VerificationError(f"server not ready: {err_ready}")

        st_res = run_cmd(
            [binary_path, "status", "--url", f"http://127.0.0.1:{port}", "--json"],
            cwd=run_dir,
            timeout=30.0,
        )
        results.append(st_res)
        if st_res.returncode != 0:
            raise VerificationError(
                f"awanfs status exited {st_res.returncode}: {(st_res.stderr or st_res.stdout).strip()}"
            )
        parse_status_json(st_res.stdout)

        _verify_s3_roundtrip(port, results)
    except Exception as exc:
        stop_process(proc)
        proc = None
        log_tail = tail_file(log_path)
        if log_tail:
            raise VerificationError(f"{exc} | server log tail: {log_tail.strip()}") from exc
        raise
    finally:
        stop_process(proc)

    return actual_version


def verify_crates_io(
    plat: str,
    crate_name: str,
    work_dir: str,
    require_published: bool = False,
    arch: str = "x86_64",
) -> ChannelResult:
    t_total = time.monotonic()
    api_url = f"https://crates.io/api/v1/crates/{crate_name}"
    try:
        payload = http_get_json(api_url, timeout=30)
        info = parse_crates_io_response(payload)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            if require_published:
                return ChannelResult(
                    channel="crates-io",
                    platform=plat,
                    arch=arch,
                    status="failed",
                    notes=f"HTTP 404 from {api_url} (crate not published)",
                )
            return ChannelResult(
                channel="crates-io",
                platform=plat,
                arch=arch,
                status=f"not measured: {crate_name} crate not published on crates.io yet (HTTP 404)",
                notes=f"HTTP 404 from {api_url}",
            )
        return ChannelResult(
            channel="crates-io",
            platform=plat,
            arch=arch,
            status="failed",
            notes=f"HTTP {exc.code} from {api_url}: {exc.reason}",
        )
    except Exception as exc:  # noqa: BLE001
        return ChannelResult(
            channel="crates-io",
            platform=plat,
            arch=arch,
            status="failed",
            notes=f"failed to query {api_url}: {exc}",
        )

    cargo_bin = shutil.which("cargo")
    if not cargo_bin:
        return ChannelResult(
            channel="crates-io",
            platform=plat,
            arch=arch,
            status="failed",
            version=info["version"],
            notes="cargo CLI not found on PATH",
        )

    run_dir = tempfile.mkdtemp(prefix="awanfs_crates_", dir=work_dir)
    inst_root = os.path.join(run_dir, "root")
    results: List[CommandResult] = []
    try:
        t_inst = time.monotonic()
        inst_res = run_cmd(
            [cargo_bin, "install", crate_name, "--version", info["version"], "--locked", "--root", inst_root],
            cwd=run_dir,
            timeout=1200.0,
        )
        install_s = time.monotonic() - t_inst
        results.append(inst_res)
        if inst_res.returncode != 0:
            return ChannelResult(
                channel="crates-io",
                platform=plat,
                arch=arch,
                status="failed",
                version=info["version"],
                install_duration_s=install_s,
                total_duration_s=time.monotonic() - t_total,
                download_bytes=info.get("crate_size"),
                command_count=len(results),
                errors_before_success=count_errors_before_success(results),
                notes=f"cargo install failed: {(inst_res.stderr or inst_res.stdout)[-400:]}",
            )

        exe = ".exe" if plat == "windows" else ""
        bin_path = os.path.join(inst_root, "bin", f"awanfs{exe}")
        if not os.path.isfile(bin_path):
            return ChannelResult(
                channel="crates-io",
                platform=plat,
                arch=arch,
                status="failed",
                version=info["version"],
                install_duration_s=install_s,
                total_duration_s=time.monotonic() - t_total,
                notes=f"cargo install succeeded but binary missing at {bin_path}",
            )

        actual_ver = verify_installed_binary(bin_path, run_dir, results, expected_version=info["version"])
        return ChannelResult(
            channel="crates-io",
            platform=plat,
            arch=arch,
            status="measured",
            version=actual_ver,
            install_duration_s=install_s,
            total_duration_s=time.monotonic() - t_total,
            download_bytes=info.get("crate_size"),
            command_count=len(results),
            errors_before_success=count_errors_before_success(results),
            notes=f"live crates.io {crate_name} {actual_ver}",
        )
    except Exception as exc:  # noqa: BLE001
        return ChannelResult(
            channel="crates-io",
            platform=plat,
            arch=arch,
            status="failed",
            version=info["version"],
            total_duration_s=time.monotonic() - t_total,
            download_bytes=info.get("crate_size"),
            command_count=len(results),
            errors_before_success=count_errors_before_success(results),
            notes=str(exc),
        )
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)


def _install_script_asset_name(plat: str, arch: str, gnu: bool = False) -> Tuple[str, str]:
    if plat == "windows":
        if arch != "x86_64":
            raise VerificationError(f"no Windows release binary for {arch}")
        return "install.ps1", "awanfs-x86_64-pc-windows-msvc.exe"
    if plat == "macos":
        if arch != "aarch64":
            raise VerificationError(f"macOS release binary is aarch64 only, got {arch}")
        return "install.sh", "awanfs-aarch64-apple-darwin"
    libc = "gnu" if gnu else "musl"
    if arch not in ("x86_64", "aarch64"):
        raise VerificationError(f"unsupported Linux arch {arch}")
    return "install.sh", f"awanfs-{arch}-unknown-linux-{libc}"


def _find_local_awanfs_bin(explicit: Optional[str], plat: str) -> Optional[str]:
    exe = ".exe" if plat == "windows" else ""
    candidates = [
        explicit,
        os.path.join(REPO_ROOT, "server", "target", "release", f"awanfs{exe}"),
        os.path.join(REPO_ROOT, "server", "target", "debug", f"awanfs{exe}"),
        shutil.which(f"awanfs{exe}"),
    ]
    return next((p for p in candidates if p and os.path.isfile(p)), None)


def _run_installer_script(
    plat: str,
    script_path: str,
    run_dir: str,
    base_url: Optional[str],
    extra_sh_flags: Sequence[str] = (),
) -> Tuple[CommandResult, str]:
    env = dict(os.environ)
    if base_url:
        env["AWANFS_INSTALL_BASE_URL"] = base_url
    else:
        env.pop("AWANFS_INSTALL_BASE_URL", None)

    if plat == "windows":
        inst_dir = os.path.join(run_dir, "installed")
        env["AWANFS_INSTALL_DIR"] = inst_dir
        ps_bin = shutil.which("pwsh") or shutil.which("powershell") or "powershell"
        res = run_cmd(
            [ps_bin, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", script_path],
            env=powershell_subprocess_env(ps_bin, env),
            cwd=run_dir,
            timeout=180.0,
        )
        return res, os.path.join(inst_dir, "awanfs.exe")

    prefix = os.path.join(run_dir, "prefix")
    env["HOME"] = run_dir
    cmd = ["sh", script_path, "--prefix", prefix, *extra_sh_flags]
    res = run_cmd(cmd, env=env, cwd=run_dir, timeout=180.0)
    return res, os.path.join(prefix, "bin", "awanfs")


def _stage_fake_release_dir(
    fake_root: str,
    asset_name: str,
    src_bytes: bytes,
    tamper_binary: bool = False,
    tag_name: Optional[str] = None,
) -> int:
    if tag_name:
        dl_dir = os.path.join(fake_root, "download", tag_name)
    else:
        dl_dir = os.path.join(fake_root, "latest", "download")
    os.makedirs(dl_dir, exist_ok=True)
    digest = hashlib.sha256(src_bytes).hexdigest()
    served_bytes = (src_bytes[:-1] + (b"\x00" if src_bytes[-1:] != b"\x00" else b"\x01")) if (tamper_binary and src_bytes) else (b"tampered" if tamper_binary else src_bytes)
    with open(os.path.join(dl_dir, asset_name), "wb") as fh:
        fh.write(served_bytes)
    sha_content = f"{digest}  {asset_name}\n"
    with open(os.path.join(dl_dir, f"{asset_name}.sha256"), "w", encoding="utf-8") as fh:
        fh.write(sha_content)
    return len(served_bytes) + len(sha_content.encode("utf-8"))


def verify_install_script_channel(
    plat: str,
    arch: str,
    repo: str,
    release_tag: Optional[str],
    work_dir: str,
    allow_mock_release: bool = False,
    awanfs_bin: Optional[str] = None,
    require_published: bool = False,
    tamper_checksum: bool = False,
    broken_url: Optional[str] = None,
    mock_mode: bool = False,
) -> ChannelResult:
    t_total = time.monotonic()
    try:
        script_name, default_asset = _install_script_asset_name(plat, arch, gnu=False)
    except VerificationError as exc:
        return ChannelResult(
            channel="install-script",
            platform=plat,
            arch=arch,
            status=f"not measured: {exc}",
        )

    local_script = os.path.join(REPO_ROOT, script_name)

    if broken_url:
        run_dir = tempfile.mkdtemp(prefix="awanfs_inst_broken_", dir=work_dir)
        try:
            t_inst = time.monotonic()
            res, installed_bin = _run_installer_script(plat, local_script, run_dir, broken_url)
            install_s = time.monotonic() - t_inst
            detail = (res.stderr or res.stdout).strip()
            if res.returncode == 0 or os.path.isfile(installed_bin):
                return ChannelResult(
                    channel="install-script",
                    platform=plat,
                    arch=arch,
                    status="failed",
                    install_duration_s=install_s,
                    total_duration_s=time.monotonic() - t_total,
                    notes=f"NEGATIVE CONTROL FAILED: broken URL {broken_url} unexpectedly succeeded",
                )
            return ChannelResult(
                channel="install-script",
                platform=plat,
                arch=arch,
                status="failed",
                install_duration_s=install_s,
                total_duration_s=time.monotonic() - t_total,
                command_count=1,
                errors_before_success=1,
                notes=f"NEGATIVE CONTROL: broken release URL rejected ({broken_url}): {detail}",
            )
        finally:
            shutil.rmtree(run_dir, ignore_errors=True)

    release_info: Optional[dict] = None
    release_404 = False
    if mock_mode:
        release_404 = True
    else:
        try:
            release_info = fetch_github_release(repo, release_tag)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                release_404 = True
            else:
                return ChannelResult(
                    channel="install-script",
                    platform=plat,
                    arch=arch,
                    status="failed",
                    notes=f"HTTP {exc.code} from GitHub Releases API: {exc.reason}",
                )
        except Exception as exc:  # noqa: BLE001
            if not (allow_mock_release or tamper_checksum):
                return ChannelResult(
                    channel="install-script",
                    platform=plat,
                    arch=arch,
                    status="failed",
                    notes=f"GitHub Releases API error: {exc}",
                )
            release_404 = True

    if release_404:
        local_bin = _find_local_awanfs_bin(awanfs_bin, plat)
        if tamper_checksum:
            if local_bin:
                with open(local_bin, "rb") as fh:
                    src_bytes = fh.read()
            else:
                src_bytes = b"fake-awanfs-binary-for-tamper-check"
            run_dir = tempfile.mkdtemp(prefix="awanfs_inst_tamper_", dir=work_dir)
            fake_root = os.path.join(run_dir, "fake_release")
            try:
                _stage_fake_release_dir(fake_root, default_asset, src_bytes, tamper_binary=True)
                with FakeReleaseServer(fake_root) as srv:
                    t_inst = time.monotonic()
                    res, installed_bin = _run_installer_script(plat, local_script, run_dir, srv.base_url)
                    install_s = time.monotonic() - t_inst
                detail = (res.stderr or res.stdout).strip()
                if res.returncode == 0 or os.path.isfile(installed_bin):
                    return ChannelResult(
                        channel="install-script",
                        platform=plat,
                        arch=arch,
                        status="failed",
                        install_duration_s=install_s,
                        total_duration_s=time.monotonic() - t_total,
                        notes="NEGATIVE CONTROL FAILED: tampered binary was not rejected by installer",
                    )
                return ChannelResult(
                    channel="install-script",
                    platform=plat,
                    arch=arch,
                    status="failed",
                    install_duration_s=install_s,
                    total_duration_s=time.monotonic() - t_total,
                    command_count=1,
                    errors_before_success=1,
                    notes=f"NEGATIVE CONTROL: checksum mismatch rejected tampered binary: {detail}",
                )
            finally:
                shutil.rmtree(run_dir, ignore_errors=True)

        if (allow_mock_release or mock_mode) and local_bin:
            run_dir = tempfile.mkdtemp(prefix="awanfs_inst_mock_", dir=work_dir)
            fake_root = os.path.join(run_dir, "fake_release")
            results: List[CommandResult] = []
            try:
                with open(local_bin, "rb") as fh:
                    src_bytes = fh.read()
                # Stage both musl and gnu names on Linux so default `install.sh` works with local build.
                _stage_fake_release_dir(fake_root, default_asset, src_bytes, tamper_binary=False)
                if plat == "linux":
                    _, gnu_asset = _install_script_asset_name(plat, arch, gnu=True)
                    _stage_fake_release_dir(fake_root, gnu_asset, src_bytes, tamper_binary=False)

                with FakeReleaseServer(fake_root) as srv:
                    t_inst = time.monotonic()
                    res_inst, installed_bin = _run_installer_script(plat, local_script, run_dir, srv.base_url)
                    install_s = time.monotonic() - t_inst
                    dl_bytes = srv.bytes_served
                results.append(res_inst)
                if res_inst.returncode != 0 or not os.path.isfile(installed_bin):
                    return ChannelResult(
                        channel="install-script",
                        platform=plat,
                        arch=arch,
                        status="failed",
                        install_duration_s=install_s,
                        total_duration_s=time.monotonic() - t_total,
                        download_bytes=dl_bytes,
                        command_count=len(results),
                        errors_before_success=count_errors_before_success(results),
                        notes=f"mock-release install failed: {(res_inst.stderr or res_inst.stdout).strip()}",
                    )
                actual_ver = verify_installed_binary(installed_bin, run_dir, results)
                return ChannelResult(
                    channel="install-script",
                    platform=plat,
                    arch=arch,
                    status="measured",
                    version=actual_ver,
                    install_duration_s=install_s,
                    total_duration_s=time.monotonic() - t_total,
                    download_bytes=dl_bytes,
                    command_count=len(results),
                    errors_before_success=count_errors_before_success(results),
                    notes="FakeReleaseServer + AWANFS_INSTALL_BASE_URL fallback (no published GitHub release yet; HTTP 404)",
                )
            except Exception as exc:  # noqa: BLE001
                return ChannelResult(
                    channel="install-script",
                    platform=plat,
                    arch=arch,
                    status="failed",
                    total_duration_s=time.monotonic() - t_total,
                    command_count=len(results),
                    errors_before_success=count_errors_before_success(results),
                    notes=str(exc),
                )
            finally:
                shutil.rmtree(run_dir, ignore_errors=True)

        if require_published:
            return ChannelResult(
                channel="install-script",
                platform=plat,
                arch=arch,
                status="failed",
                notes="HTTP 404 from GitHub Releases API (no published release)",
            )
        return ChannelResult(
            channel="install-script",
            platform=plat,
            arch=arch,
            status="not measured: no published GitHub release yet (HTTP 404)",
            notes="GitHub Releases API returned HTTP 404",
        )

    assert release_info is not None
    assets = release_info["assets"]
    if default_asset not in assets or f"{default_asset}.sha256" not in assets:
        return ChannelResult(
            channel="install-script",
            platform=plat,
            arch=arch,
            status="failed",
            version=release_info["version"],
            notes=f"release {release_info['tag_name']} missing {default_asset} or {default_asset}.sha256",
        )

    run_dir = tempfile.mkdtemp(prefix="awanfs_inst_live_", dir=work_dir)
    results = []
    try:
        raw_url = f"https://raw.githubusercontent.com/{repo}/{release_info['tag_name']}/{script_name}"
        try:
            script_bytes = http_get_bytes(raw_url, timeout=30)
        except urllib.error.HTTPError:
            raw_url = f"https://raw.githubusercontent.com/{repo}/main/{script_name}"
            script_bytes = http_get_bytes(raw_url, timeout=30)
        live_script = os.path.join(run_dir, script_name)
        with open(live_script, "wb") as fh:
            fh.write(script_bytes)

        if tamper_checksum:
            bin_bytes = http_get_bytes(assets[default_asset]["browser_download_url"], timeout=300)
            fake_root = os.path.join(run_dir, "fake_release")
            _stage_fake_release_dir(fake_root, default_asset, bin_bytes, tamper_binary=True)
            with FakeReleaseServer(fake_root) as srv:
                t_inst = time.monotonic()
                res, installed_bin = _run_installer_script(plat, live_script, run_dir, srv.base_url)
                install_s = time.monotonic() - t_inst
            detail = (res.stderr or res.stdout).strip()
            if res.returncode == 0 or os.path.isfile(installed_bin):
                return ChannelResult(
                    channel="install-script",
                    platform=plat,
                    arch=arch,
                    status="failed",
                    version=release_info["version"],
                    notes="NEGATIVE CONTROL FAILED: tampered live release binary was not rejected",
                )
            return ChannelResult(
                channel="install-script",
                platform=plat,
                arch=arch,
                status="failed",
                version=release_info["version"],
                install_duration_s=install_s,
                total_duration_s=time.monotonic() - t_total,
                command_count=1,
                errors_before_success=1,
                notes=f"NEGATIVE CONTROL: checksum mismatch rejected tampered binary: {detail}",
            )

        t_inst = time.monotonic()
        res_inst, installed_bin = _run_installer_script(plat, live_script, run_dir, base_url=None)
        install_s = time.monotonic() - t_inst
        results.append(res_inst)
        dl_bytes = (
            len(script_bytes)
            + int(assets[default_asset].get("size") or 0)
            + int(assets[f"{default_asset}.sha256"].get("size") or 0)
        )
        if res_inst.returncode != 0 or not os.path.isfile(installed_bin):
            return ChannelResult(
                channel="install-script",
                platform=plat,
                arch=arch,
                status="failed",
                version=release_info["version"],
                install_duration_s=install_s,
                total_duration_s=time.monotonic() - t_total,
                download_bytes=dl_bytes,
                command_count=len(results),
                errors_before_success=count_errors_before_success(results),
                notes=f"live {script_name} failed: {(res_inst.stderr or res_inst.stdout).strip()}",
            )

        actual_ver = verify_installed_binary(installed_bin, run_dir, results, expected_version=release_info["version"])
        return ChannelResult(
            channel="install-script",
            platform=plat,
            arch=arch,
            status="measured",
            version=actual_ver,
            install_duration_s=install_s,
            total_duration_s=time.monotonic() - t_total,
            download_bytes=dl_bytes,
            command_count=len(results),
            errors_before_success=count_errors_before_success(results),
            notes=f"live GitHub Release {release_info['tag_name']} ({default_asset})",
        )
    except Exception as exc:  # noqa: BLE001
        return ChannelResult(
            channel="install-script",
            platform=plat,
            arch=arch,
            status="failed",
            version=release_info["version"],
            total_duration_s=time.monotonic() - t_total,
            command_count=len(results),
            errors_before_success=count_errors_before_success(results),
            notes=str(exc),
        )
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)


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


def _verify_deb_in_container(
    docker_bin: str,
    pkg_dir: str,
    deb_name: str,
    expected_version: str,
    results: List[CommandResult],
) -> None:
    cname = f"awanfs-live-deb-{os.getpid()}"
    port = free_port()
    try:
        up = run_cmd(
            [docker_bin, "run", "-d", "--init", "--name", cname, "--network", "host", "-v", f"{pkg_dir}:/pkgs:ro", "debian:12", "sleep", "600"],
            timeout=180.0,
        )
        results.append(up)
        if up.returncode != 0:
            raise VerificationError(f"failed to start debian:12 container: {up.stderr.strip()}")

        inst = run_cmd(
            [docker_bin, "exec", cname, "sh", "-c", f"apt-get update -q >/dev/null && DEBIAN_FRONTEND=noninteractive apt-get install -y -q /pkgs/{deb_name}"],
            timeout=300.0,
        )
        results.append(inst)
        if inst.returncode != 0:
            raise VerificationError(f"apt-get install {deb_name} failed: {(inst.stderr or inst.stdout)[-400:]}")

        ver = run_cmd([docker_bin, "exec", cname, "/usr/bin/awanfs", "--version"], timeout=30.0)
        results.append(ver)
        if ver.returncode != 0:
            raise VerificationError(f"/usr/bin/awanfs --version failed: {ver.stderr}")
        got_ver = parse_awanfs_version_line(ver.stdout.splitlines()[0] if ver.stdout else "")
        if got_ver != expected_version:
            raise VerificationError(f"package version mismatch: expected {expected_version}, got {got_ver}")

        start_cmd = (
            f"AWANFS_ACCESS_KEY={ACCESS_KEY} AWANFS_SECRET_KEY={SECRET_KEY} "
            f"/usr/bin/awanfs --port {port} --data-dir /var/lib/awanfs >/tmp/awanfs.log 2>&1 &"
        )
        srv = run_cmd([docker_bin, "exec", cname, "sh", "-c", start_cmd], timeout=30.0)
        results.append(srv)
        if srv.returncode != 0:
            raise VerificationError(f"failed to start packaged awanfs: {srv.stderr}")

        ok_ready, st_ready, err_ready = wait_for_http_ready(f"http://127.0.0.1:{port}/_awanfs/health/ready", timeout=30.0)
        results.append(CommandResult("health/ready", 0 if ok_ready else 1, "", err_ready, st_ready))
        if not ok_ready:
            log_out = run_cmd([docker_bin, "exec", cname, "cat", "/tmp/awanfs.log"], timeout=10.0)
            raise VerificationError(f"packaged server not ready: {err_ready} | {log_out.stdout[-400:]}")

        st_cli = run_cmd(
            [docker_bin, "exec", cname, "/usr/bin/awanfs", "status", "--url", f"http://127.0.0.1:{port}", "--json"],
            timeout=30.0,
        )
        results.append(st_cli)
        if st_cli.returncode != 0:
            raise VerificationError(f"awanfs status failed: {st_cli.stderr or st_cli.stdout}")
        parse_status_json(st_cli.stdout)

        _verify_s3_roundtrip(port, results)
    finally:
        run_cmd([docker_bin, "rm", "-f", cname], timeout=30.0)


def verify_package_channel(
    plat: str,
    arch: str,
    repo: str,
    release_tag: Optional[str],
    work_dir: str,
    require_published: bool = False,
    tamper_checksum: bool = False,
) -> ChannelResult:
    if plat != "linux":
        return ChannelResult(
            channel="package",
            platform=plat,
            arch=arch,
            status="not measured: .deb/.rpm packages are Linux-only",
        )

    t_total = time.monotonic()
    try:
        release_info = fetch_github_release(repo, release_tag)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            if require_published:
                return ChannelResult(
                    channel="package",
                    platform=plat,
                    arch=arch,
                    status="failed",
                    notes="HTTP 404 from GitHub Releases API (no published release)",
                )
            return ChannelResult(
                channel="package",
                platform=plat,
                arch=arch,
                status="not measured: no published GitHub release yet (HTTP 404)",
                notes="GitHub Releases API returned HTTP 404",
            )
        return ChannelResult(
            channel="package",
            platform=plat,
            arch=arch,
            status="failed",
            notes=f"HTTP {exc.code} from GitHub Releases API: {exc.reason}",
        )
    except Exception as exc:  # noqa: BLE001
        return ChannelResult(
            channel="package",
            platform=plat,
            arch=arch,
            status="failed",
            notes=f"GitHub Releases API error: {exc}",
        )

    ver = release_info["version"]
    deb_arch = "amd64" if arch == "x86_64" else "arm64"
    rpm_arch = "x86_64" if arch == "x86_64" else "aarch64"
    deb_name = f"awanfs_{ver}_{deb_arch}.deb"
    rpm_name = f"awanfs-{ver}.{rpm_arch}.rpm"
    assets = release_info["assets"]

    missing = [n for n in (deb_name, f"{deb_name}.sha256", rpm_name, f"{rpm_name}.sha256") if n not in assets]
    if missing:
        return ChannelResult(
            channel="package",
            platform=plat,
            arch=arch,
            status="failed",
            version=ver,
            notes=f"release {release_info['tag_name']} missing package assets: {', '.join(missing)}",
        )

    run_dir = tempfile.mkdtemp(prefix="awanfs_pkg_", dir=work_dir)
    results: List[CommandResult] = []
    dl_bytes = 0
    try:
        t_inst = time.monotonic()
        for pkg_name in (deb_name, rpm_name):
            pkg_bytes = http_get_bytes(assets[pkg_name]["browser_download_url"], timeout=300)
            sha_bytes = http_get_bytes(assets[f"{pkg_name}.sha256"]["browser_download_url"], timeout=60)
            dl_bytes += len(pkg_bytes) + len(sha_bytes)
            if tamper_checksum:
                pkg_bytes = pkg_bytes[:-1] + b"\x00"
            want = parse_sha256_text(sha_bytes.decode("utf-8", "replace"))
            verify_sha256_bytes(pkg_bytes, want, pkg_name)
            with open(os.path.join(run_dir, pkg_name), "wb") as fh:
                fh.write(pkg_bytes)

        ok_docker, reason = _docker_os_type()
        if ok_docker:
            docker_bin = shutil.which("docker") or "docker"
            _verify_deb_in_container(docker_bin, run_dir, deb_name, ver, results)
        elif shutil.which("dpkg-deb"):
            extract_dir = os.path.join(run_dir, "extracted")
            ext_res = run_cmd(["dpkg-deb", "-x", os.path.join(run_dir, deb_name), extract_dir], timeout=60.0)
            results.append(ext_res)
            if ext_res.returncode != 0:
                raise VerificationError(f"dpkg-deb -x failed: {ext_res.stderr}")
            bin_path = os.path.join(extract_dir, "usr", "bin", "awanfs")
            verify_installed_binary(bin_path, run_dir, results, expected_version=ver)
        else:
            return ChannelResult(
                channel="package",
                platform=plat,
                arch=arch,
                status=f"not measured: package checksums verified, but neither docker ({reason}) nor dpkg-deb available",
                version=ver,
                download_bytes=dl_bytes,
            )

        install_s = time.monotonic() - t_inst
        return ChannelResult(
            channel="package",
            platform=plat,
            arch=arch,
            status="measured",
            version=ver,
            install_duration_s=install_s,
            total_duration_s=time.monotonic() - t_total,
            download_bytes=dl_bytes,
            command_count=len(results),
            errors_before_success=count_errors_before_success(results),
            notes=f"live GitHub Release {release_info['tag_name']} ({deb_name} + {rpm_name} sha256 OK)",
        )
    except Exception as exc:  # noqa: BLE001
        return ChannelResult(
            channel="package",
            platform=plat,
            arch=arch,
            status="failed",
            version=ver,
            total_duration_s=time.monotonic() - t_total,
            download_bytes=dl_bytes or None,
            command_count=len(results),
            errors_before_success=count_errors_before_success(results),
            notes=str(exc),
        )
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)


def is_ghcr_unpublished_error(text: str) -> bool:
    lower = text.lower()
    markers = (
        "manifest unknown",
        "not found",
        "name unknown",
        "404 not found",
        "requested access to the resource is denied",
        "error from registry: denied",
    )
    if any(m in lower for m in markers):
        return True
    return bool(re.search(r":\s*denied\b", lower))


def verify_ghcr_channel(
    plat: str,
    arch: str,
    image: str,
    work_dir: str,
    require_published: bool = False,
    repo: str = DEFAULT_REPO,
    release_tag: Optional[str] = None,
) -> ChannelResult:
    ok_docker, reason = _docker_os_type()
    if not ok_docker:
        return ChannelResult(
            channel="ghcr",
            platform=plat,
            arch=arch,
            status="not measured: docker Linux runtime unavailable",
            notes=reason,
        )

    docker_bin = shutil.which("docker") or "docker"
    t_total = time.monotonic()
    results: List[CommandResult] = []
    cname = f"awanfs-ghcr-smoke-{os.getpid()}"
    vol = f"awanfs-ghcr-vol-{os.getpid()}"
    port = free_port()

    t_pull = time.monotonic()
    pull_res = run_cmd([docker_bin, "pull", image], timeout=600.0)
    install_s = time.monotonic() - t_pull
    results.append(pull_res)
    if pull_res.returncode != 0:
        err_text = (pull_res.stderr or pull_res.stdout).strip()
        if is_ghcr_unpublished_error(err_text) and not require_published:
            if "denied" in err_text.lower() and "manifest unknown" not in err_text.lower() and "404" not in err_text.lower():
                try:
                    rel = fetch_github_release(repo, release_tag)
                    return ChannelResult(
                        channel="ghcr",
                        platform=plat,
                        arch=arch,
                        status="failed",
                        install_duration_s=install_s,
                        total_duration_s=time.monotonic() - t_total,
                        command_count=len(results),
                        errors_before_success=count_errors_before_success(results),
                        notes=f"GitHub release {rel['tag_name']} exists, but docker pull {image} returned denied: {err_text}",
                    )
                except urllib.error.HTTPError as exc:
                    if exc.code == 404:
                        return ChannelResult(
                            channel="ghcr",
                            platform=plat,
                            arch=arch,
                            status="not measured: GHCR image not published yet (registry denied; no GitHub release yet)",
                            notes=err_text,
                        )
                    return ChannelResult(
                        channel="ghcr",
                        platform=plat,
                        arch=arch,
                        status="failed",
                        install_duration_s=install_s,
                        total_duration_s=time.monotonic() - t_total,
                        command_count=len(results),
                        errors_before_success=count_errors_before_success(results),
                        notes=f"docker pull {image} returned denied and GitHub API returned HTTP {exc.code}: {err_text}",
                    )
                except Exception as exc:  # noqa: BLE001
                    return ChannelResult(
                        channel="ghcr",
                        platform=plat,
                        arch=arch,
                        status="failed",
                        install_duration_s=install_s,
                        total_duration_s=time.monotonic() - t_total,
                        command_count=len(results),
                        errors_before_success=count_errors_before_success(results),
                        notes=f"docker pull {image} returned denied and GitHub release check failed ({exc}): {err_text}",
                    )
            return ChannelResult(
                channel="ghcr",
                platform=plat,
                arch=arch,
                status="not measured: GHCR image not published yet (manifest unknown / 404)",
                notes=err_text,
            )
        return ChannelResult(
            channel="ghcr",
            platform=plat,
            arch=arch,
            status="failed",
            install_duration_s=install_s,
            total_duration_s=time.monotonic() - t_total,
            command_count=len(results),
            errors_before_success=count_errors_before_success(results),
            notes=f"docker pull {image} failed: {err_text}",
        )

    insp_size = run_cmd([docker_bin, "image", "inspect", "--format", "{{.Size}}", image], timeout=20.0)
    dl_bytes = int(insp_size.stdout.strip()) if (insp_size.returncode == 0 and insp_size.stdout.strip().isdigit()) else None

    try:
        ver_res = run_cmd([docker_bin, "run", "--rm", "--entrypoint", "/usr/local/bin/awanfs", image, "--version"], timeout=30.0)
        results.append(ver_res)
        if ver_res.returncode != 0:
            raise VerificationError(f"container --version failed: {ver_res.stderr}")
        actual_ver = parse_awanfs_version_line(ver_res.stdout.splitlines()[0] if ver_res.stdout else "")

        run_cmd([docker_bin, "rm", "-f", cname], timeout=20.0)
        run_cmd([docker_bin, "volume", "rm", "-f", vol], timeout=20.0)
        up = run_cmd(
            [
                docker_bin,
                "run",
                "-d",
                "--read-only",
                "--cap-drop=ALL",
                "--security-opt",
                "no-new-privileges",
                "--pids-limit",
                "256",
                "--name",
                cname,
                "-p",
                f"{port}:9000",
                "-v",
                f"{vol}:/data",
                "-e",
                f"AWANFS_ACCESS_KEY={ACCESS_KEY}",
                "-e",
                f"AWANFS_SECRET_KEY={SECRET_KEY}",
                image,
            ],
            timeout=60.0,
        )
        results.append(up)
        if up.returncode != 0:
            raise VerificationError(f"docker run failed: {up.stderr}")

        ok_ready, st_ready, err_ready = wait_for_http_ready(f"http://127.0.0.1:{port}/_awanfs/health/ready", timeout=30.0)
        results.append(CommandResult("health/ready", 0 if ok_ready else 1, "", err_ready, st_ready))
        if not ok_ready:
            logs = run_cmd([docker_bin, "logs", "--tail", "30", cname], timeout=15.0)
            raise VerificationError(f"container not ready: {err_ready} | {(logs.stdout or logs.stderr).strip()}")

        st_res = run_cmd(
            [
                docker_bin,
                "run",
                "--rm",
                "--network",
                f"container:{cname}",
                "--entrypoint",
                "/usr/local/bin/awanfs",
                image,
                "status",
                "--url",
                "http://127.0.0.1:9000",
                "--json",
            ],
            timeout=30.0,
        )
        results.append(st_res)
        if st_res.returncode != 0:
            raise VerificationError(f"container awanfs status failed: {st_res.stderr or st_res.stdout}")
        parse_status_json(st_res.stdout)

        _verify_s3_roundtrip(port, results)

        return ChannelResult(
            channel="ghcr",
            platform=plat,
            arch=arch,
            status="measured",
            version=actual_ver,
            install_duration_s=install_s,
            total_duration_s=time.monotonic() - t_total,
            download_bytes=dl_bytes,
            command_count=len(results),
            errors_before_success=count_errors_before_success(results),
            notes=f"pulled {image} ({arch})",
        )
    except Exception as exc:  # noqa: BLE001
        return ChannelResult(
            channel="ghcr",
            platform=plat,
            arch=arch,
            status="failed",
            install_duration_s=install_s,
            total_duration_s=time.monotonic() - t_total,
            download_bytes=dl_bytes,
            command_count=len(results),
            errors_before_success=count_errors_before_success(results),
            notes=str(exc),
        )
    finally:
        run_cmd([docker_bin, "rm", "-f", cname], timeout=30.0)
        run_cmd([docker_bin, "volume", "rm", "-f", vol], timeout=30.0)


def _fmt_float(val: Optional[float]) -> str:
    return f"{val:.3f}" if val is not None else "-"


def _fmt_int(val: Optional[int]) -> str:
    return str(val) if val is not None else "-"


def render_markdown(
    command_line: str,
    results: Sequence[ChannelResult],
    machine_info: Sequence[str],
) -> str:
    lines: List[str] = [
        f"Command: `{command_line}`",
        "",
        "# Live Install DX Smoke Verification (#730)",
        "",
        "## Environment",
    ]
    for info in machine_info:
        lines.append(f"- {info}")
    lines.extend([
        "",
        "## Channel Results",
        "",
        "| Channel | Platform | Arch | Status | Version | Install Duration (s) | Total Duration (s) | Download Bytes | Commands | Errors Before Success | Details / Notes |",
        "|---|---|---|---|---|---:|---:|---:|---:|---:|---|",
    ])
    for r in results:
        note = re.sub(r"\s+", " ", r.notes or "").strip().replace("|", "\\|") or "-"
        status = re.sub(r"\s+", " ", r.status).strip().replace("|", "\\|")
        lines.append(
            f"| {r.channel} | {r.platform} | {r.arch} | {status} | {r.version or '-'} | "
            f"{_fmt_float(r.install_duration_s)} | {_fmt_float(r.total_duration_s)} | "
            f"{_fmt_int(r.download_bytes)} | {_fmt_int(r.command_count)} | "
            f"{_fmt_int(r.errors_before_success)} | {note} |"
        )
    failures = [r for r in results if r.status == "failed"]
    if failures:
        lines.extend(["", "## Failures", ""])
        for f in failures:
            lines.append(f"- **{f.channel} ({f.platform}/{f.arch})**: {f.notes}")
    lines.append("")
    return "\n".join(lines)


def serialize_report(command_line: str, results: Sequence[ChannelResult], machine_info: Sequence[str]) -> dict:
    return {
        "command": command_line,
        "machine_info": list(machine_info),
        "results": [dataclasses.asdict(r) for r in results],
    }


def deserialize_results(raw: Sequence[dict]) -> List[ChannelResult]:
    return [ChannelResult(**item) for item in raw]


def overall_exit_code(results: Sequence[ChannelResult]) -> int:
    return 1 if any(r.status == "failed" for r in results) else 0


def _ensure_parent(path: str) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    os.makedirs(args.work_dir, exist_ok=True)
    plat = current_platform()
    arch = current_arch()
    machine_info = [f"{plat}/{arch}: {platform.platform()}"]
    cmd_str = args.command_note or f"python3 scripts/verify_live_install.py {' '.join(argv or sys.argv[1:])}".strip()

    results: List[ChannelResult] = []
    for ch in args.channels:
        if ch == "crates-io":
            results.append(
                verify_crates_io(
                    plat=plat,
                    crate_name=args.crate_name,
                    work_dir=args.work_dir,
                    require_published=args.require_published,
                    arch=arch,
                )
            )
        elif ch == "install-script":
            results.append(
                verify_install_script_channel(
                    plat=plat,
                    arch=arch,
                    repo=args.repo,
                    release_tag=args.release_tag,
                    work_dir=args.work_dir,
                    allow_mock_release=args.allow_mock_release,
                    awanfs_bin=args.awanfs_bin,
                    require_published=args.require_published,
                    tamper_checksum=args.tamper_checksum,
                    broken_url=args.broken_url,
                    mock_mode=args.mock,
                )
            )
        elif ch == "package":
            results.append(
                verify_package_channel(
                    plat=plat,
                    arch=arch,
                    repo=args.repo,
                    release_tag=args.release_tag,
                    work_dir=args.work_dir,
                    require_published=args.require_published,
                    tamper_checksum=args.tamper_checksum,
                )
            )
        elif ch == "ghcr":
            results.append(
                verify_ghcr_channel(
                    plat=plat,
                    arch=arch,
                    image=args.image,
                    work_dir=args.work_dir,
                    require_published=args.require_published,
                    repo=args.repo,
                    release_tag=args.release_tag,
                )
            )

    md = render_markdown(cmd_str, results, machine_info)
    if args.output:
        _ensure_parent(args.output)
        with open(args.output, "w", encoding="utf-8") as fh:
            fh.write(md)
    else:
        print(md)

    if args.json_out:
        _ensure_parent(args.json_out)
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(serialize_report(cmd_str, results, machine_info), fh, indent=2)

    rc = overall_exit_code(results)
    if rc != 0:
        for r in results:
            if r.status == "failed":
                print(f"ERROR [{r.channel}]: {r.notes}", file=sys.stderr)
    return rc


if __name__ == "__main__":
    sys.exit(main())

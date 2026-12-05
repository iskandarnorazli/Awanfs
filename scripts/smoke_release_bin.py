"""Smoke-test one release binary before it is published (#652). Standard library only; runs on
Linux, macOS and Windows.

    python3 scripts/smoke_release_bin.py <binary> [--version X.Y.Z]

1. The binary matches its `<binary>.sha256`.
2. `--version` names the expected version: `--version`, else the tag (`GITHUB_REF_NAME`
   `vX.Y.Z`), else `server/Cargo.toml`.
3. The binary starts on a free port with a temporary `--data-dir` (stderr to a file, never an
   unread pipe), a bucket is created and a 1 MiB object PUT with a SigV4 signature computed
   here; the server is stopped, started again on the same directory, and the object read back
   and compared byte for byte.

Exits 0 when every step passes; otherwise 1, with the server's stderr tail.
"""

import argparse
import datetime
import hashlib
import hmac
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ACCESS_KEY = "smoke-release-access"
SECRET_KEY = "smoke-release-secret-0123456789abcdef"
REGION = "us-east-1"


class SmokeError(Exception):
    pass


# --- SigV4 -------------------------------------------------------------------------------------


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def authorization(method, path, query, headers, payload_hash, access_key, secret_key, region, service):
    """The `Authorization` header for a request whose headers (all of them signed) are `headers`
    and whose `x-amz-date` is among them."""
    h = {k.lower(): " ".join(str(v).split()) for k, v in headers.items()}
    names = sorted(h)
    amz_date = h["x-amz-date"]
    date = amz_date[:8]
    canonical = "\n".join(
        [method, path, query, "".join(f"{n}:{h[n]}\n" for n in names), ";".join(names), payload_hash]
    )
    scope = f"{date}/{region}/{service}/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode("utf-8")).hexdigest()])
    key = _hmac(_hmac(_hmac(_hmac(("AWS4" + secret_key).encode("utf-8"), date), region), service), "aws4_request")
    sig = hmac.new(key, to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={';'.join(names)}, Signature={sig}"


def s3(method, port, path, body=b""):
    """One signed request to the server on 127.0.0.1:`port`: (status, body)."""
    host = f"127.0.0.1:{port}"
    payload_hash = hashlib.sha256(body).hexdigest()
    amz_date = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    headers = {"host": host, "x-amz-date": amz_date, "x-amz-content-sha256": payload_hash}
    auth = authorization(method, path, "", headers, payload_hash, ACCESS_KEY, SECRET_KEY, REGION, "s3")
    req = urllib.request.Request(f"http://{host}{path}", data=body if method == "PUT" else None, method=method)
    for k, v in headers.items():
        if k != "host":
            req.add_header(k, v)
    req.add_header("Authorization", auth)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


# --- checks --------------------------------------------------------------------------------------


def check_sha256(binary):
    sum_path = binary + ".sha256"
    if not os.path.isfile(sum_path):
        raise SmokeError(f"{sum_path} is missing")
    with open(sum_path, encoding="utf-8") as f:
        want = f.read().split()[0].lower() if os.path.getsize(sum_path) else ""
    h = hashlib.sha256()
    with open(binary, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    if h.hexdigest() != want:
        raise SmokeError(f"{binary}: sha256 {h.hexdigest()}, {sum_path} says {want}")
    print(f"checksum: {want} OK")


def expected_version(ref_name, cargo_toml):
    """The version the binary must print: the tag's when `ref_name` is `vX.Y.Z`, otherwise the
    `[package]` version in `cargo_toml` (the file's text)."""
    m = re.fullmatch(r"v(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?)", ref_name or "")
    if m:
        return m.group(1)
    m = re.search(r'^\[package\][^\[]*?^version\s*=\s*"([^"]+)"', cargo_toml or "", re.M | re.S)
    if not m:
        raise SmokeError("no tag and no [package] version in server/Cargo.toml")
    return m.group(1)


def check_version(line, want):
    m = re.match(r"^awanfs (\S+) \(", line.strip())
    if not m:
        raise SmokeError(f"--version printed {line.strip()!r}, not `awanfs <version> (...)`")
    if m.group(1) != want:
        raise SmokeError(f"--version names {m.group(1)}, expected {want}")
    print(f"version: {line.strip()} OK")


# --- the server -----------------------------------------------------------------------------------


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def tail(path, n=40):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return "".join(f.readlines()[-n:])
    except OSError:
        return ""


class Server:
    def __init__(self, binary, data_dir, port, log, extra_args=()):
        self.binary, self.data_dir, self.port, self.log = binary, data_dir, port, log
        self.extra_args = list(extra_args)
        self.proc = None

    def start(self):
        env = dict(os.environ, AWANFS_ACCESS_KEY=ACCESS_KEY, AWANFS_SECRET_KEY=SECRET_KEY)
        for k in ("AWANFS_ALLOW_ANONYMOUS", "AWANFS_CONFIG", "AWANFS_PROFILE"):
            env.pop(k, None)
        err = open(self.log, "ab")
        self.proc = subprocess.Popen(
            [self.binary, "--port", str(self.port), "--data-dir", self.data_dir, *self.extra_args],
            stdin=subprocess.DEVNULL,
            stdout=err,
            stderr=err,
            env=env,
        )
        err.close()
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise SmokeError(f"the server exited with {self.proc.returncode}")
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/_awanfs/health/ready", timeout=2) as r:
                    if r.status == 200:
                        print(f"ready on port {self.port}")
                        return
            except (urllib.error.URLError, OSError):
                pass
            time.sleep(0.2)
        raise SmokeError("the server was not ready within 60 s")

    def stop(self):
        if self.proc is None or self.proc.poll() is not None:
            return
        # SIGTERM on Unix (a clean stop); TerminateProcess on Windows. Acknowledged PUTs are on
        # disk with the default durability, so either way the restart must find the object.
        self.proc.terminate()
        try:
            self.proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
            raise SmokeError("the server did not stop within 60 s of being told to")
        print(f"stopped (exit {self.proc.returncode})")


def corrupt(data):
    """The bytes the GET is compared with. Unchanged; a negative control flips one byte here."""
    return data


def smoke(binary, version):
    check_sha256(binary)
    out = subprocess.run([binary, "--version"], capture_output=True, text=True, timeout=60)
    if out.returncode != 0:
        raise SmokeError(f"--version exited {out.returncode}: {out.stderr}")
    check_version(out.stdout.splitlines()[0] if out.stdout else "", version)

    work = tempfile.mkdtemp(prefix="awanfs_smoke_")
    data_dir, log = os.path.join(work, "data"), os.path.join(work, "server.log")
    server = Server(os.path.abspath(binary), data_dir, free_port(), log)
    payload = os.urandom(1 << 20)
    try:
        server.start()
        status, body = s3("PUT", server.port, "/smoke-release")
        if status != 200:
            raise SmokeError(f"CreateBucket: {status} {body[:300]!r}")
        status, body = s3("PUT", server.port, "/smoke-release/one-mib", payload)
        if status != 200:
            raise SmokeError(f"PUT: {status} {body[:300]!r}")
        print("PUT 1 MiB OK")
        server.stop()
        server.start()
        status, body = s3("GET", server.port, "/smoke-release/one-mib")
        if status != 200:
            raise SmokeError(f"GET after restart: {status} {body[:300]!r}")
        if corrupt(body) != payload:
            raise SmokeError(f"GET after restart returned {len(body)} bytes that differ from the PUT")
        print("GET after restart: 1 MiB, same bytes OK")
    except SmokeError as e:
        raise SmokeError(f"{e}\n--- server log (tail) ---\n{tail(log)}") from None
    finally:
        server.stop()
        shutil.rmtree(work, ignore_errors=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("binary")
    ap.add_argument("--version", dest="version", help="the version --version must print")
    args = ap.parse_args(argv)
    try:
        version = args.version
        if not version:
            cargo = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "server", "Cargo.toml")
            text = open(cargo, encoding="utf-8").read() if os.path.isfile(cargo) else ""
            version = expected_version(os.environ.get("GITHUB_REF_NAME", ""), text)
        smoke(args.binary, version)
    except SmokeError as e:
        print(f"smoke test FAILED: {e}", file=sys.stderr)
        return 1
    print(f"smoke test passed: {args.binary}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""PROTOTYPE (#322, not merged): start awanfs with AWANFS_PROTO_PARTITIONS and check that
objects spread over the partitions and read back.

    python benchmarks/proto/partition_smoke.py <awanfs binary> <partitions> [root ...]
"""
import http.client
import os
import socket
import subprocess
import sys
import tempfile
import time


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def request(port, method, path, body=b"", headers=None):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    c.request(method, path, body=body, headers=headers or {})
    r = c.getresponse()
    data = r.read()
    c.close()
    return r.status, data


def volume_bytes(d: str) -> int:
    total = 0
    for root, _, files in os.walk(d):
        for f in files:
            if f.endswith(".dat"):
                total += os.path.getsize(os.path.join(root, f))
    return total


def main() -> int:
    binary, parts = sys.argv[1], int(sys.argv[2])
    roots = sys.argv[3:]
    data = tempfile.mkdtemp(prefix="proto_smoke_")
    port = free_port()
    env = dict(os.environ, AWANFS_PROTO_PARTITIONS=str(parts), AWANFS_LOG="off")
    if roots:
        env["AWANFS_PROTO_ROOTS"] = ",".join(roots)
    log = open(os.path.join(data, "server.log"), "wb")
    proc = subprocess.Popen([binary, "--port", str(port), "--data-dir", os.path.join(data, "p0"), "--allow-anonymous"], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        for _ in range(200):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.1)
        for p in range(parts):
            st, body = request(port, "PUT", "/smoke-bkt", headers={"x-proto-partition": str(p)})
            assert st == 200, (p, st, body)
        objects = {f"key-{i:04d}": os.urandom(5000 + i) for i in range(400)}
        for k, v in objects.items():
            st, body = request(port, "PUT", f"/smoke-bkt/{k}", body=v)
            assert st == 200, (k, st, body)
        for k, v in objects.items():
            st, body = request(port, "GET", f"/smoke-bkt/{k}")
            assert st == 200 and body == v, (k, st, len(body))
    finally:
        proc.terminate()
        proc.wait(timeout=30)
        log.close()
    out = open(os.path.join(data, "server.log"), encoding="utf-8", errors="replace").read()
    line = next((l for l in out.splitlines() if l.startswith("PROTOTYPE:")), "")
    print(line or "no PROTOTYPE line")
    dirs = [d.strip() for d in line.split(" in ", 1)[1].split(",")] if line else []
    sizes = [volume_bytes(d) for d in dirs]
    print("volume bytes per partition:", sizes)
    assert len(dirs) == parts, f"expected {parts} partitions, the server reported {dirs}"
    assert all(s > 4096 * 50 for s in sizes), f"every partition holds objects: {sizes}"
    print("partition smoke: ok, 400 objects written and read back")
    return 0


if __name__ == "__main__":
    sys.exit(main())

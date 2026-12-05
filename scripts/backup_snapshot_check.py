"""Backs up a running AwanFS server while clients write, restores the backup, and checks it
is consistent with one moment (#674, owner decision: filesystem snapshots).

    python3 scripts/backup_snapshot_check.py --binary server/target/debug/awanfs \\
        --data-dir /mnt/b/data \\
        --backup-cmd 'sudo btrfs subvolume snapshot -r /mnt/b/data /mnt/b/snap' \\
        --restore-cmd 'sudo cp -a /mnt/b/snap {restore} && sudo chown -R "$(id -u)" {restore}' \\
        --restore-dir /tmp/restored

Writers PUT objects (new keys and overwrites) the whole time, recording for each write when it
was sent and when it was acknowledged. The backup command starts at time T. After the run the
restore command copies the backup to `--restore-dir`, a server starts on it, and every key ever
written is read back:

- a key whose last write acknowledged before T must be present with those bytes, or with the
  bytes of a later write that was in flight;
- any other key may be absent, or present with the bytes of one of its writes (never anything
  else: nothing half-present).

Exits 0 when the restored server passes, 1 otherwise. Standard library only (with
`smoke_release_bin.py`'s SigV4 signer and server runner).
"""

import argparse
import hashlib
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Set

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import smoke_release_bin as smoke  # noqa: E402

BUCKET = "backup-check"


@dataclass
class Write:
    key: str
    sha: str
    sent: float
    acked: Optional[float]


def _acked_before(wr: Write, t: float) -> bool:
    return wr.acked is not None and wr.acked < t


def must_be_present(writes: List[Write], t: float) -> Set[str]:
    return {wr.key for wr in writes if _acked_before(wr, t)}


def verdict(writes: List[Write], t: float, restored: Dict[str, str]) -> List[str]:
    """The problems with `restored` ({key: sha256}) for a backup that started at `t`."""
    by_key: Dict[str, List[Write]] = {}
    for wr in writes:
        by_key.setdefault(wr.key, []).append(wr)
    problems = []
    for key, ws in sorted(by_key.items()):
        ws = sorted(ws, key=lambda x: x.sent)
        before = [x for x in ws if _acked_before(x, t)]
        last = max(before, key=lambda x: x.acked) if before else None
        allowed = {x.sha for x in ws if not _acked_before(x, t)}
        if last is not None:
            allowed.add(last.sha)
        got = restored.get(key)
        if got is None:
            if last is not None:
                problems.append(f"{key}: acknowledged before the backup, missing")
        elif got not in allowed:
            problems.append(f"{key}: restored bytes sha256 {got} are none of the writes allowed ({len(allowed)})")
    for key in sorted(set(restored) - set(by_key)):
        problems.append(f"{key}: restored, never written")
    return problems


def put(port: int, key: str, data: bytes) -> bool:
    try:
        status, _ = smoke.s3("PUT", port, f"/{BUCKET}/{key}", data)
    except OSError:
        return False
    return status == 200


def get_sha(port: int, key: str) -> Optional[str]:
    status, body = smoke.s3("GET", port, f"/{BUCKET}/{key}")
    if status == 404:
        return None
    if status != 200:
        raise smoke.SmokeError(f"GET {key}: {status} {body[:200]!r}")
    return hashlib.sha256(body).hexdigest()


def writer(port: int, tid: int, stop: threading.Event, out: List[Write], lock: threading.Lock, seed: int):
    rng = random.Random(seed * 1000 + tid)
    i = 0
    while not stop.is_set():
        # A few keys per writer are overwritten again and again; the rest are new.
        key = f"w{tid}-k{rng.randrange(8)}" if rng.random() < 0.4 else f"w{tid}-n{i}"
        data = os.urandom(rng.choice([1024, 4096, 65536, 200_000]))
        wr = Write(key, hashlib.sha256(data).hexdigest(), time.monotonic(), None)
        with lock:
            out.append(wr)
        if put(port, key, data):
            wr.acked = time.monotonic()
        i += 1


def run(args) -> int:
    work = tempfile.mkdtemp(prefix="awanfs_backup_")
    writes: List[Write] = []
    lock = threading.Lock()
    stop = threading.Event()
    server = smoke.Server(os.path.abspath(args.binary), args.data_dir, smoke.free_port(), os.path.join(work, "server.log"))
    restored_server = None
    try:
        server.start()
        status, body = smoke.s3("PUT", server.port, f"/{BUCKET}")
        if status != 200:
            raise smoke.SmokeError(f"CreateBucket: {status} {body[:200]!r}")
        threads = [
            threading.Thread(target=writer, args=(server.port, tid, stop, writes, lock, args.seed), daemon=True)
            for tid in range(args.writers)
        ]
        for th in threads:
            th.start()
        time.sleep(args.seconds / 2)
        t = time.monotonic()
        subprocess.run(args.backup_cmd, shell=True, check=True)
        took = time.monotonic() - t
        time.sleep(args.seconds / 2)
        stop.set()
        for th in threads:
            th.join(timeout=60)
        server.stop()

        if os.path.exists(args.restore_dir):
            shutil.rmtree(args.restore_dir)
        subprocess.run(args.restore_cmd.replace("{restore}", args.restore_dir), shell=True, check=True)
        restored_server = smoke.Server(
            os.path.abspath(args.binary), args.restore_dir, smoke.free_port(), os.path.join(work, "restored.log")
        )
        restored_server.start()
        restored = {}
        for key in sorted({wr.key for wr in writes}):
            sha = get_sha(restored_server.port, key)
            if sha is not None:
                restored[key] = sha
        problems = verdict(writes, t, restored)
        acked = sum(1 for wr in writes if wr.acked is not None)
        print(
            f"writes {len(writes)} ({acked} acknowledged), keys {len({wr.key for wr in writes})}; "
            f"backup took {took:.2f} s; acknowledged before it: {len(must_be_present(writes, t))} keys; "
            f"restored {len(restored)} keys"
        )
        for p in problems[:30]:
            print(f"INCONSISTENT: {p}")
        if problems:
            print(f"backup check FAILED: {len(problems)} problems")
            print(smoke.tail(os.path.join(work, "restored.log")))
            return 1
        print("backup check passed: the restored server is consistent with the moment the backup started")
        return 0
    finally:
        stop.set()
        server.stop()
        if restored_server is not None:
            restored_server.stop()
        shutil.rmtree(work, ignore_errors=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--binary", required=True)
    ap.add_argument("--data-dir", required=True, help="where the server keeps its data (it may exist, empty)")
    ap.add_argument("--backup-cmd", required=True, help="shell command that takes the backup while the server runs")
    ap.add_argument("--restore-cmd", required=True, help="shell command that restores the backup into {restore}")
    ap.add_argument("--restore-dir", required=True)
    ap.add_argument("--seconds", type=float, default=8.0, help="how long the writers run, around the backup")
    ap.add_argument("--writers", type=int, default=4)
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args(argv)
    try:
        return run(args)
    except (smoke.SmokeError, subprocess.CalledProcessError) as e:
        print(f"backup check FAILED: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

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
from typing import Dict, List, Optional, Set, Tuple

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import smoke_release_bin as smoke  # noqa: E402

BUCKET = "backup-check"


@dataclass
class Write:
    key: str
    sha: Optional[str]  # None: a DELETE
    sent: float
    acked: Optional[float]


def _acked_before(wr: Write, t: float) -> bool:
    return wr.acked is not None and wr.acked < t


def must_be_present(writes: List[Write], t: float) -> Set[str]:
    """Keys whose last write acknowledged before `t` put bytes (not a DELETE)."""
    last: Dict[str, Write] = {}
    for wr in writes:
        if _acked_before(wr, t) and (wr.key not in last or wr.acked > last[wr.key].acked):
            last[wr.key] = wr
    return {k for k, wr in last.items() if wr.sha is not None}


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
            if last is not None and last.sha is not None and None not in allowed:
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


def delete(port: int, key: str) -> bool:
    try:
        status, _ = smoke.s3("DELETE", port, f"/{BUCKET}/{key}")
    except OSError:
        return False
    return status == 204


def get_sha(port: int, key: str) -> Optional[str]:
    status, body = smoke.s3("GET", port, f"/{BUCKET}/{key}")
    if status == 404:
        return None
    if status != 200:
        raise smoke.SmokeError(f"GET {key}: {status} {body[:200]!r}")
    return hashlib.sha256(body).hexdigest()


def writer(port: int, tid: int, stop: threading.Event, out: List[Write], lock: threading.Lock, seed: int, deletes: bool):
    rng = random.Random(seed * 1000 + tid)
    i = 0
    while not stop.is_set():
        # A few keys per writer are overwritten again and again; the rest are new.
        key = f"w{tid}-k{rng.randrange(8)}" if rng.random() < 0.4 else f"w{tid}-n{i}"
        if deletes and rng.random() < 0.3 and i > 0:
            # Deletes leave dead bytes, so compaction (with --reclaim-within) rewrites volumes.
            key = f"w{tid}-n{rng.randrange(i)}" if rng.random() < 0.5 else f"w{tid}-k{rng.randrange(8)}"
            wr = Write(key, None, time.monotonic(), None)
            with lock:
                out.append(wr)
            if delete(port, key):
                wr.acked = time.monotonic()
            i += 1
            continue
        data = os.urandom(rng.choice([1024, 4096, 65536, 200_000]))
        wr = Write(key, hashlib.sha256(data).hexdigest(), time.monotonic(), None)
        with lock:
            out.append(wr)
        if put(port, key, data):
            wr.acked = time.monotonic()
        i += 1


def corrupt_restore(restore_dir: str) -> Tuple[str, int]:
    """Negative control (#674, option A): delete the largest volume_*.dat file in `restore_dir`."""
    candidates = []
    if os.path.isdir(restore_dir):
        for name in sorted(os.listdir(restore_dir)):
            if name.startswith("volume_") and name.endswith(".dat"):
                path = os.path.join(restore_dir, name)
                if os.path.isfile(path):
                    candidates.append((os.path.getsize(path), name, path))
    if not candidates:
        raise smoke.SmokeError(f"negative control found no volume_*.dat in {restore_dir}")
    size, name, path = max(candidates)
    os.remove(path)
    return name, size


def run(args) -> int:
    work = tempfile.mkdtemp(prefix="awanfs_backup_")
    writes: List[Write] = []
    lock = threading.Lock()
    stop = threading.Event()
    extra = ["--reclaim-within", args.reclaim_within] if args.reclaim_within else []
    server = smoke.Server(
        os.path.abspath(args.binary), args.data_dir, smoke.free_port(), os.path.join(work, "server.log"), extra
    )
    restored_server = None
    try:
        server.start()
        status, body = smoke.s3("PUT", server.port, f"/{BUCKET}")
        if status != 200:
            raise smoke.SmokeError(f"CreateBucket: {status} {body[:200]!r}")
        threads = [
            threading.Thread(target=writer, args=(server.port, tid, stop, writes, lock, args.seed, args.deletes), daemon=True)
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
        if args.corrupt_restore:
            removed_name, removed_size = corrupt_restore(args.restore_dir)
            print(f"negative control: removed {removed_name} ({removed_size} bytes) from {args.restore_dir}")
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
    ap.add_argument("--deletes", action="store_true", help="writers also DELETE keys (30%% of operations)")
    ap.add_argument("--reclaim-within", default="", help="pass --reclaim-within to the server, so compaction rewrites volumes during the run")
    ap.add_argument(
        "--corrupt-restore",
        action="store_true",
        help="negative control: delete the largest volume_*.dat file from the restored directory before verification",
    )
    args = ap.parse_args(argv)
    try:
        return run(args)
    except (smoke.SmokeError, subprocess.CalledProcessError) as e:
        print(f"backup check FAILED: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

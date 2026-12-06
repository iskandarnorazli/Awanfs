"""Litestream SQLite WAL replicate + restore harness (#731)."""

import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CONNECTOR = "litestream"
FLAGS = [
    "replica type: s3",
    "force-path-style: true",
    "endpoint: http://...",
]


def main() -> int:
    cfg = common.env_config()

    def version_fn() -> str:
        proc = common.run_cmd(["litestream", "version"])
        return proc.stdout.strip().splitlines()[0]

    def run_test() -> None:
        common.ensure_bucket(cfg)
        env = os.environ.copy()
        env["LITESTREAM_ACCESS_KEY_ID"] = cfg["access_key"]
        env["LITESTREAM_SECRET_ACCESS_KEY"] = cfg["secret_key"]

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "app.db"
            restored_db = tmp_path / "restored.db"
            cfg_path = tmp_path / "litestream.yml"
            log_path = tmp_path / "litestream.log"

            cfg_path.write_text(
                "dbs:\n"
                f"  - path: {db_path.as_posix()}\n"
                "    replicas:\n"
                "      - type: s3\n"
                f"        bucket: {cfg['bucket']}\n"
                "        path: litestream-db\n"
                f"        endpoint: {cfg['endpoint']}\n"
                f"        region: {cfg['region']}\n"
                "        force-path-style: true\n"
                "        sync-interval: 1s\n",
                encoding="utf-8",
            )

            conn = sqlite3.connect(str(db_path))
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT NOT NULL);")
            conn.executemany(
                "INSERT INTO items (id, val) VALUES (?, ?);",
                [(i, f"row-{i}") for i in range(1, 51)],
            )
            conn.commit()

            with open(log_path, "w", encoding="utf-8") as log_fh:
                proc = subprocess.Popen(
                    ["litestream", "replicate", "-config", str(cfg_path)],
                    env=env,
                    stdout=log_fh,
                    stderr=subprocess.STDOUT,
                )
                try:
                    # Wait for initial snapshot/generation in replica
                    deadline = time.monotonic() + 30.0
                    replicated = False
                    while time.monotonic() < deadline:
                        if proc.poll() is not None:
                            raise RuntimeError(
                                f"litestream exited early ({proc.returncode}): "
                                + log_path.read_text(encoding="utf-8", errors="replace")[-400:]
                            )
                        gen = subprocess.run(
                            ["litestream", "generations", "-config", str(cfg_path), str(db_path)],
                            env=env,
                            capture_output=True,
                            text=True,
                            timeout=15,
                        )
                        if gen.returncode == 0 and len(gen.stdout.strip().splitlines()) >= 2:
                            replicated = True
                            break
                        time.sleep(0.5)
                    if not replicated:
                        raise RuntimeError(
                            "timed out waiting for initial litestream generation: "
                            + log_path.read_text(encoding="utf-8", errors="replace")[-400:]
                        )

                    # Write second WAL batch while replicating, then allow sync-interval flush
                    conn.executemany(
                        "INSERT INTO items (id, val) VALUES (?, ?);",
                        [(i, f"row-{i}") for i in range(51, 101)],
                    )
                    conn.commit()
                    conn.close()
                    time.sleep(2.5)
                finally:
                    if proc.poll() is None:
                        proc.terminate()
                        try:
                            proc.wait(timeout=15)
                        except subprocess.TimeoutExpired:
                            proc.kill()
                            proc.wait(timeout=5)

            common.run_cmd(
                [
                    "litestream",
                    "restore",
                    "-config",
                    str(cfg_path),
                    "-o",
                    str(restored_db),
                    str(db_path),
                ],
                env=env,
            )
            rconn = sqlite3.connect(str(restored_db))
            rows = rconn.execute("SELECT id, val FROM items ORDER BY id;").fetchall()
            rconn.close()
            expected = [(i, f"row-{i}") for i in range(1, 101)]
            if rows != expected:
                raise RuntimeError(
                    f"litestream restored row mismatch: got {len(rows)} rows (last={rows[-1:]!r})"
                )

    return common.run_connector(CONNECTOR, version_fn, FLAGS, run_test)


if __name__ == "__main__":
    sys.exit(main())

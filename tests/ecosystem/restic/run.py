"""Restic S3 backup/restore/check harness (#731)."""

import os
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CONNECTOR = "restic"
FLAGS = [
    "s3:http://... repo URL",
    "-o s3.bucket-lookup=path",
    "RESTIC_PASSWORD",
]


def main() -> int:
    cfg = common.env_config()

    def version_fn() -> str:
        proc = common.run_cmd(["restic", "version"])
        return proc.stdout.strip().splitlines()[0]

    def run_test() -> None:
        common.ensure_bucket(cfg)
        repo = f"s3:{cfg['endpoint']}/{cfg['bucket']}/restic-repo"
        env = os.environ.copy()
        env["AWS_ACCESS_KEY_ID"] = cfg["access_key"]
        env["AWS_SECRET_ACCESS_KEY"] = cfg["secret_key"]
        env["AWS_DEFAULT_REGION"] = cfg["region"]
        env["RESTIC_PASSWORD"] = "awanfs-restic-compat-pass"

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            src = tmp_path / "src"
            (src / "nested").mkdir(parents=True)
            files = {
                "hello.txt": b"hello restic on awanfs\n",
                "nested/blob.bin": bytes(range(256)) * 2048,  # 512 KiB
            }
            for rel, data in files.items():
                (src / rel).write_bytes(data)

            def restic(*args: str, cwd: Path = tmp_path) -> subprocess.CompletedProcess:
                cmd = ["restic", "-r", repo, "-o", "s3.bucket-lookup=path", *args]
                proc = subprocess.run(
                    cmd,
                    cwd=str(cwd),
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=180,
                )
                if proc.returncode != 0:
                    detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
                    raise RuntimeError(f"restic {args[0]}: {detail[-400:]}")
                return proc

            restic("init")
            restic("backup", "src")
            restic("check")
            restored = tmp_path / "restored"
            restic("restore", "latest", "--target", str(restored))
            for rel, expected in files.items():
                got_path = restored / "src" / rel
                if not got_path.exists():
                    raise RuntimeError(f"restic restore missing {got_path}")
                if got_path.read_bytes() != expected:
                    raise RuntimeError(f"restic restored content mismatch for {rel}")

    return common.run_connector(CONNECTOR, version_fn, FLAGS, run_test)


if __name__ == "__main__":
    sys.exit(main())

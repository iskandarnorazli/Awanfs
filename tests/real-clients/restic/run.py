"""Real-world Restic backup, prune, check --read-data, and restore suite (#770)."""

import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

SUITE = "restic"


def main() -> int:
    cfg = common.env_config()
    repo = f"s3:{cfg['endpoint']}/{cfg['bucket']}/restic-real-repo"
    env = os.environ.copy()
    env["AWS_ACCESS_KEY_ID"] = cfg["access_key"]
    env["AWS_SECRET_ACCESS_KEY"] = cfg["secret_key"]
    env["AWS_DEFAULT_REGION"] = cfg["region"]
    env["RESTIC_PASSWORD"] = "awanfs-real-client-restic-pass"

    def version_fn() -> str:
        proc = common.run_cmd(["restic", "version"])
        return proc.stdout.strip().splitlines()[0]

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        src = tmp_path / "dataset"
        restored = tmp_path / "restored"

        def restic(*args: str):
            return common.run_cmd(
                ["restic", "-r", repo, "-o", "s3.bucket-lookup=path", *args],
                env=env,
                cwd=tmp_path,
                timeout=300,
            )

        def step_init() -> None:
            common.ensure_bucket(cfg)
            restic("init")

        def step_backup_snapshot_1() -> None:
            (src / "docs" / "nested").mkdir(parents=True)
            (src / "media").mkdir(parents=True)
            (src / "docs" / "readme.txt").write_text("snapshot 1 readme\n", encoding="utf-8")
            (src / "docs" / "nested" / "empty.txt").write_bytes(b"")
            (src / "media" / "chunk-a.bin").write_bytes(common.deterministic_bytes(101, 2 * 1024 * 1024))
            (src / "media" / "chunk-b.bin").write_bytes(common.deterministic_bytes(102, 6 * 1024 * 1024))
            (src / "media" / "chunk-c.bin").write_bytes(common.deterministic_bytes(103, 4 * 1024 * 1024))
            restic("backup", "dataset")

        def step_backup_snapshot_2_and_prune() -> None:
            (src / "docs" / "readme.txt").write_text("snapshot 2 updated readme\n", encoding="utf-8")
            (src / "media" / "chunk-a.bin").unlink()
            (src / "media" / "chunk-d.bin").write_bytes(common.deterministic_bytes(104, 5 * 1024 * 1024))
            restic("backup", "dataset")
            restic("forget", "--keep-last", "1", "--prune")

        def step_check_read_data() -> None:
            restic("check", "--read-data")

        def step_restore_and_verify() -> None:
            restic("restore", "latest", "--target", str(restored))
            common.verify_directory_hashes(src, restored / "dataset")

        return common.run_steps(
            SUITE,
            version_fn,
            [
                ("init", step_init),
                ("backup_snapshot_1", step_backup_snapshot_1),
                ("backup_snapshot_2_and_prune", step_backup_snapshot_2_and_prune),
                ("check_read_data", step_check_read_data),
                ("restore_and_verify", step_restore_and_verify),
            ],
        )


if __name__ == "__main__":
    sys.exit(main())

"""Real-world rclone copy, sync, check, and negative-control suite (#770)."""

import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

SUITE = "rclone"


def main() -> int:
    cfg = common.env_config()
    bucket = cfg["bucket"]

    def version_fn() -> str:
        proc = common.run_cmd(["rclone", "version"])
        return proc.stdout.strip().splitlines()[0]

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        conf_path = tmp_path / "rclone.conf"
        conf_path.write_text(
            "[awanfs]\n"
            "type = s3\n"
            "provider = Other\n"
            "env_auth = false\n"
            f"access_key_id = {cfg['access_key']}\n"
            f"secret_access_key = {cfg['secret_key']}\n"
            f"region = {cfg['region']}\n"
            f"endpoint = {cfg['endpoint']}\n"
            "force_path_style = true\n",
            encoding="utf-8",
        )

        src = tmp_path / "tree"
        restored = tmp_path / "restored"
        tampered = tmp_path / "tampered"

        def rc(*args: str, check: bool = True):
            return common.run_cmd(
                ["rclone", "--config", str(conf_path), *args],
                check=check,
                timeout=300,
            )

        def step_build_tree_and_copy() -> None:
            common.ensure_bucket(cfg)
            (src / "small" / "nested" / "deep").mkdir(parents=True)
            (src / "large").mkdir(parents=True)
            (src / "empty.txt").write_bytes(b"")
            (src / "small" / "a.txt").write_text("alpha\n", encoding="utf-8")
            (src / "small" / "nested" / "deep" / "b.txt").write_text("beta\n", encoding="utf-8")
            (src / "small" / "medium.bin").write_bytes(common.deterministic_bytes(201, 512 * 1024))
            (src / "large" / "big.bin").write_bytes(common.deterministic_bytes(202, 11 * 1024 * 1024))

            rc(
                "copy",
                "--s3-upload-cutoff", "5M",
                "--s3-chunk-size", "5M",
                str(src),
                f"awanfs:{bucket}/tree-copy",
            )
            rc("check", str(src), f"awanfs:{bucket}/tree-copy")

        def step_sync_mutate_and_check() -> None:
            rc(
                "sync",
                "--s3-upload-cutoff", "5M",
                "--s3-chunk-size", "5M",
                str(src),
                f"awanfs:{bucket}/tree-sync",
            )
            (src / "small" / "a.txt").write_text("alpha-updated\n", encoding="utf-8")
            (src / "small" / "nested" / "deep" / "b.txt").unlink()
            (src / "small" / "added.bin").write_bytes(common.deterministic_bytes(203, 256 * 1024))

            rc(
                "sync",
                "--s3-upload-cutoff", "5M",
                "--s3-chunk-size", "5M",
                str(src),
                f"awanfs:{bucket}/tree-sync",
            )
            rc("check", str(src), f"awanfs:{bucket}/tree-sync")

        def step_restore_and_verify_hashes() -> None:
            rc("copy", f"awanfs:{bucket}/tree-sync", str(restored))
            common.verify_directory_hashes(src, restored)

        def step_negative_control_tamper_detected() -> None:
            shutil.copytree(src, tampered)
            target = tampered / "small" / "medium.bin"
            raw = bytearray(target.read_bytes())
            raw[1024] ^= 0xFF
            target.write_bytes(bytes(raw))
            proc = rc("check", str(tampered), f"awanfs:{bucket}/tree-sync", check=False)
            if proc.returncode == 0:
                raise RuntimeError("negative control failed: rclone check accepted a tampered file")

        return common.run_steps(
            SUITE,
            version_fn,
            [
                ("copy_and_check_mixed_tree", step_build_tree_and_copy),
                ("sync_mutate_and_check", step_sync_mutate_and_check),
                ("restore_and_verify_hashes", step_restore_and_verify_hashes),
                ("negative_control_tamper_detected", step_negative_control_tamper_detected),
            ],
        )


if __name__ == "__main__":
    sys.exit(main())

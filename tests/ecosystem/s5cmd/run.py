"""s5cmd mb/cp/ls/sync/rm compatibility harness (#731)."""

import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CONNECTOR = "s5cmd"
FLAGS = [
    "--endpoint-url http://... (or S3_ENDPOINT_URL)",
]


def main() -> int:
    cfg = common.env_config()

    def version_fn() -> str:
        proc = common.run_cmd(["s5cmd", "version"])
        return proc.stdout.strip().splitlines()[0]

    def run_test() -> None:
        bucket = cfg["bucket"]
        env = os.environ.copy()
        env["AWS_ACCESS_KEY_ID"] = cfg["access_key"]
        env["AWS_SECRET_ACCESS_KEY"] = cfg["secret_key"]
        env["AWS_REGION"] = cfg["region"]

        def s5(*args: str):
            return common.run_cmd(
                ["s5cmd", "--endpoint-url", cfg["endpoint"], *args],
                env=env,
            )

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            single = tmp_path / "single.txt"
            single_bytes = b"hello-s5cmd-on-awanfs"
            single.write_bytes(single_bytes)

            large = tmp_path / "large.bin"
            large_bytes = b"S5" * (3 * 1024 * 1024)  # 6 MiB -> triggers multipart
            large.write_bytes(large_bytes)

            sync_src = tmp_path / "sync_src"
            (sync_src / "sub").mkdir(parents=True)
            (sync_src / "a.txt").write_bytes(b"alpha")
            (sync_src / "sub" / "b.txt").write_bytes(b"beta")

            s5("mb", f"s3://{bucket}")
            s5("cp", str(single), f"s3://{bucket}/single.txt")
            s5("cp", str(large), f"s3://{bucket}/large.bin")

            listing = s5("ls", f"s3://{bucket}/").stdout
            if "single.txt" not in listing or "large.bin" not in listing:
                raise RuntimeError(f"s5cmd ls unexpected output: {listing}")

            s5("sync", f"{sync_src}/", f"s3://{bucket}/synced/")
            sync_dst = tmp_path / "sync_dst"
            sync_dst.mkdir()
            s5("sync", f"s3://{bucket}/synced/*", f"{sync_dst}/")
            if (sync_dst / "a.txt").read_bytes() != b"alpha":
                raise RuntimeError("s5cmd sync a.txt mismatch")
            if (sync_dst / "sub" / "b.txt").read_bytes() != b"beta":
                raise RuntimeError("s5cmd sync sub/b.txt mismatch")

            large_out = tmp_path / "large.out"
            s5("cp", f"s3://{bucket}/large.bin", str(large_out))
            if large_out.read_bytes() != large_bytes:
                raise RuntimeError("s5cmd large.bin roundtrip mismatch")

            s5("rm", f"s3://{bucket}/single.txt")

    return common.run_connector(CONNECTOR, version_fn, FLAGS, run_test)


if __name__ == "__main__":
    sys.exit(main())

"""Apache OpenDAL Python S3 operator roundtrip harness (#731)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CONNECTOR = "opendal"
FLAGS = [
    "endpoint",
    "enable_virtual_host_style='false'",
]


def main() -> int:
    cfg = common.env_config()

    def version_fn() -> str:
        import importlib.metadata

        return f"opendal/{importlib.metadata.version('opendal')}"

    def run_test() -> None:
        import opendal

        common.ensure_bucket(cfg)
        op = opendal.Operator(
            "s3",
            bucket=cfg["bucket"],
            region=cfg["region"],
            endpoint=cfg["endpoint"],
            access_key_id=cfg["access_key"],
            secret_access_key=cfg["secret_key"],
            enable_virtual_host_style="false",
        )
        key = "opendal/hello.bin"
        payload = b"awanfs-opendal-payload-" * 64
        op.write(key, payload)
        got = op.read(key)
        if got != payload:
            raise RuntimeError(f"OpenDAL read mismatch: {len(got)} bytes")
        meta = op.stat(key)
        if meta.content_length != len(payload):
            raise RuntimeError(f"OpenDAL stat content_length mismatch: {meta.content_length}")
        listed = [entry.path for entry in op.list("opendal/")]
        if key not in listed:
            raise RuntimeError(f"OpenDAL list missing {key}: {listed}")
        op.delete(key)
        if op.exists(key):
            raise RuntimeError("OpenDAL object still exists after delete")

    return common.run_connector(CONNECTOR, version_fn, FLAGS, run_test)


if __name__ == "__main__":
    sys.exit(main())

"""PyArrow S3FileSystem and s3fs (fsspec) roundtrip harness (#731)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CONNECTOR = "pyarrow-s3fs"
FLAGS = [
    "pyarrow: endpoint_override + scheme='http' + force_virtual_addressing=False",
    "s3fs: endpoint_url + client_kwargs.region_name + addressing_style='path'",
]


def main() -> int:
    cfg = common.env_config()

    def version_fn() -> str:
        import pyarrow as pa
        import s3fs

        return f"pyarrow/{pa.__version__}, s3fs/{s3fs.__version__}"

    def run_test() -> None:
        import pyarrow as pa
        import pyarrow.fs as pafs
        import pyarrow.parquet as pq
        import s3fs

        common.ensure_bucket(cfg)

        # 1. PyArrow native S3FileSystem Parquet write/read roundtrip
        pa_fs = pafs.S3FileSystem(
            access_key=cfg["access_key"],
            secret_key=cfg["secret_key"],
            region=cfg["region"],
            endpoint_override=cfg["endpoint"],
            scheme="http",
            force_virtual_addressing=False,
        )
        table = pa.table(
            {
                "id": pa.array(range(500), type=pa.int64()),
                "name": pa.array([f"row-{i}" for i in range(500)]),
            }
        )
        pa_path = f"{cfg['bucket']}/pyarrow/data.parquet"
        pq.write_table(table, pa_path, filesystem=pa_fs)
        got_table = pq.read_table(pa_path, filesystem=pa_fs)
        if not got_table.equals(table):
            raise RuntimeError("PyArrow Parquet roundtrip mismatch")

        # 2. s3fs binary write, full read, and range seek read
        fs = s3fs.S3FileSystem(
            key=cfg["access_key"],
            secret=cfg["secret_key"],
            endpoint_url=cfg["endpoint"],
            use_ssl=False,
            client_kwargs={"region_name": cfg["region"]},
            config_kwargs={"s3": {"addressing_style": "path"}},
        )
        blob_path = f"{cfg['bucket']}/s3fs/blob.bin"
        payload = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ" * 100
        with fs.open(blob_path, "wb") as fh:
            fh.write(payload)
        with fs.open(blob_path, "rb") as fh:
            got_full = fh.read()
        if got_full != payload:
            raise RuntimeError(f"s3fs full read mismatch: {len(got_full)} bytes")
        with fs.open(blob_path, "rb") as fh:
            fh.seek(10)
            got_slice = fh.read(10)
        if got_slice != b"ABCDEFGHIJ":
            raise RuntimeError(f"s3fs range seek mismatch: {got_slice!r}")

    return common.run_connector(CONNECTOR, version_fn, FLAGS, run_test)


if __name__ == "__main__":
    sys.exit(main())

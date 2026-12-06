"""Polars S3 Parquet write_parquet / read_parquet roundtrip harness (#731)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

CONNECTOR = "polars"
FLAGS = [
    "storage_options: aws_endpoint_url",
    "aws_allow_http='true'",
    "aws_virtual_hosted_style_request='false'",
]


def main() -> int:
    cfg = common.env_config()

    def version_fn() -> str:
        import polars as pl

        return f"polars/{pl.__version__}"

    def run_test() -> None:
        import polars as pl

        common.ensure_bucket(cfg)
        storage_options = {
            "aws_access_key_id": cfg["access_key"],
            "aws_secret_access_key": cfg["secret_key"],
            "aws_region": cfg["region"],
            "aws_endpoint_url": cfg["endpoint"],
            "aws_allow_http": "true",
            "aws_virtual_hosted_style_request": "false",
        }
        uri = f"s3://{cfg['bucket']}/polars/roundtrip.parquet"
        df = pl.DataFrame(
            {
                "id": list(range(1000)),
                "label": [f"item-{i}" for i in range(1000)],
            }
        )
        df.write_parquet(uri, storage_options=storage_options)
        got = pl.read_parquet(uri, storage_options=storage_options)
        if not got.equals(df):
            raise RuntimeError(f"Polars read_parquet mismatch: shape={got.shape}")
        scanned = (
            pl.scan_parquet(uri, storage_options=storage_options)
            .filter(pl.col("id") >= 950)
            .collect()
        )
        if scanned.height != 50:
            raise RuntimeError(f"Polars scan_parquet mismatch: height={scanned.height}")

    return common.run_connector(CONNECTOR, version_fn, FLAGS, run_test)


if __name__ == "__main__":
    sys.exit(main())

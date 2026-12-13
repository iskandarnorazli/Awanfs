"""Real-world DuckDB httpfs multi-MB Parquet write, multipart, and range-read suite (#770)."""

import sys
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.client import Config

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402

SUITE = "duckdb"
ROW_COUNT = 200_000


def main() -> int:
    cfg = common.env_config()
    endpoint_host = urlparse(cfg["endpoint"]).netloc
    s3 = boto3.client(
        "s3",
        endpoint_url=cfg["endpoint"],
        aws_access_key_id=cfg["access_key"],
        aws_secret_access_key=cfg["secret_key"],
        region_name=cfg["region"],
        config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
    )

    def version_fn() -> str:
        import duckdb

        return f"duckdb/{duckdb.__version__}"

    import duckdb

    con = duckdb.connect(":memory:")
    large_key = "duckdb/large-dataset.parquet"
    large_uri = f"s3://{cfg['bucket']}/{large_key}"
    part_uri = f"s3://{cfg['bucket']}/duckdb/partitioned"

    def step_setup() -> None:
        common.ensure_bucket(cfg)
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(
            f"""
            CREATE SECRET awanfs_real (
                TYPE s3,
                KEY_ID '{cfg["access_key"]}',
                SECRET '{cfg["secret_key"]}',
                REGION '{cfg["region"]}',
                ENDPOINT '{endpoint_host}',
                URL_STYLE 'path',
                USE_SSL false
            );
            """
        )

    def step_write_large_parquet_multipart() -> None:
        con.execute(
            f"""
            COPY (
                SELECT
                    i AS id,
                    'grp-' || (i % 8) AS grp,
                    md5(i::VARCHAR) || '-' || md5((i * 7)::VARCHAR) AS payload,
                    (i * 1.25)::DOUBLE AS val
                FROM range({ROW_COUNT}) t(i)
            ) TO '{large_uri}' (FORMAT PARQUET, ROW_GROUP_SIZE 50000, COMPRESSION UNCOMPRESSED);
            """
        )
        head = s3.head_object(Bucket=cfg["bucket"], Key=large_key)
        size = head["ContentLength"]
        if size < 5 * 1024 * 1024:
            raise RuntimeError(f"expected Parquet file >= 5 MiB to exercise multipart upload, got {size} bytes")

    def step_range_query_and_projection() -> None:
        agg = con.execute(
            f"SELECT count(*), sum(id), min(id), max(id) FROM read_parquet('{large_uri}');"
        ).fetchone()
        expected_sum = ROW_COUNT * (ROW_COUNT - 1) // 2
        if agg != (ROW_COUNT, expected_sum, 0, ROW_COUNT - 1):
            raise RuntimeError(f"aggregate mismatch: {agg!r}")

        filtered = con.execute(
            f"""
            SELECT count(*), min(id), max(id), count(DISTINCT grp)
            FROM read_parquet('{large_uri}')
            WHERE id >= 150000 AND id < 151000;
            """
        ).fetchone()
        if filtered != (1000, 150000, 150999, 8):
            raise RuntimeError(f"filtered range-read mismatch: {filtered!r}")

    def step_partitioned_parquet_glob() -> None:
        con.execute(
            f"""
            COPY (
                SELECT i AS id, (i % 4) AS part, 'val-' || i AS label
                FROM range(4000) t(i)
            ) TO '{part_uri}' (FORMAT PARQUET, PARTITION_BY (part), OVERWRITE_OR_IGNORE true);
            """
        )
        row = con.execute(
            f"SELECT count(*), sum(id) FROM read_parquet('{part_uri}/*/*.parquet');"
        ).fetchone()
        if row != (4000, 4000 * 3999 // 2):
            raise RuntimeError(f"partitioned glob read mismatch: {row!r}")

    return common.run_steps(
        SUITE,
        version_fn,
        [
            ("setup_httpfs", step_setup),
            ("write_large_parquet_multipart", step_write_large_parquet_multipart),
            ("range_query_and_projection", step_range_query_and_projection),
            ("partitioned_parquet_glob", step_partitioned_parquet_glob),
        ],
    )


if __name__ == "__main__":
    sys.exit(main())
